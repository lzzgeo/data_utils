"""Transactional destination checkpoints bound to an Oracle SCN and endpoint IDs."""
from contextlib import contextmanager, closing
import copy
import datetime as dt
import decimal
import json
from pathlib import Path
import time
import uuid

from migration_core import (MigrationError, query, quoted, fingerprint, make_ddl,
                            Digest, value_token, write_json, read_json)
from schema_support import secondary_ddl, foreign_ddl


def now():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def safe_error(exc):
    if hasattr(exc, 'table_errors'):
        return {'error_type': type(exc).__name__, 'vendor_code': None,
                'hint': 'Falha na carga paralela; consulte table_errors em run.json e preserve o plano para retomar.'}
    code = getattr(exc, 'errno', None)
    code = code if isinstance(code, int) else None
    if exc.args:
        first = exc.args[0]
        value = getattr(first, 'code', first if isinstance(first, int) else None)
        code = value if isinstance(value, int) else code
    expired = code in (1555, 8180, 8181, 1466, 22924)
    return {'error_type': type(exc).__name__, 'vendor_code': code,
            'hint': ('Snapshot/estrutura Oracle indisponível no SCN original; conciliar o destino e planejar nova execução.'
                     if expired else 'Conferir conectividade, permissões e relatórios; valores de dados e mensagens brutas foram omitidos.')}


def environment_identity(source, target):
    oracle = query(source, "SELECT dbid,db_unique_name FROM v$database")[0]
    oracle.update(query(source, "SELECT sys_context('USERENV','CON_ID') con_id, "
        "sys_context('USERENV','CON_NAME') con_name, sys_context('USERENV','SERVER_HOST') server_host FROM dual")[0])
    with target.cursor() as cur:
        cur.execute('SELECT @@server_uuid, DATABASE()')
        server_uuid, schema = cur.fetchone()
    return {'oracle': oracle, 'mysql': {'server_uuid': server_uuid, 'schema': schema}}


def same_identity(left, right):
    if not left or not right:
        return False
    def stable(value):
        value = copy.deepcopy(value)
        # A RAC service may route workers to different nodes of the same database/PDB.
        if isinstance(value.get('oracle'), dict):
            value['oracle'].pop('server_host', None)
        return value
    return stable(left) == stable(right)


def structure(assessment):
    value = copy.deepcopy(assessment['source'])
    for table in value['tables']:
        for key in ('num_rows', 'avg_row_len', 'blocks', 'last_analyzed', 'profile'):
            table.pop(key, None)
    return value


def check_binding(assessment, fresh):
    if not same_identity(assessment.get('identity'), fresh.get('identity')):
        raise MigrationError('Identidade de origem/destino diferente. Refazer assessment; não retomar em outro banco.')
    if structure(assessment) != structure(fresh):
        raise MigrationError('Estrutura Oracle mudou desde o assessment.')
    for key in ('schema', 'version', 'page_size', 'file_per_table', 'lower_case_table_names',
                'character_set_server', 'collation_server'):
        if assessment['target'].get(key) != fresh['target'].get(key):
            raise MigrationError('Configuração MySQL mudou desde o assessment: ' + key)


@contextmanager
def destination_lock(target, schema):
    name = 'ora2mysql:' + fingerprint(schema)[:48]
    with target.cursor() as cur:
        cur.execute('SELECT GET_LOCK(%s,0)', (name,))
        if cur.fetchone()[0] != 1:
            raise MigrationError('Outra execução está usando este schema MySQL.')
    try:
        yield
    finally:
        # Connection closure also releases the advisory lock after a disconnect.
        try:
            with target.cursor() as cur:
                cur.execute('SELECT RELEASE_LOCK(%s)', (name,))
        except Exception:
            pass


class Journal:
    def __init__(self, target, schema, name):
        self.target, self.schema = target, schema
        self.ref = quoted(schema, 'mysql') + '.' + quoted(name, 'mysql')

    def create(self):
        with self.target.cursor() as cur:
            cur.execute(f'CREATE TABLE {self.ref} (entry_name VARCHAR(200) NOT NULL PRIMARY KEY, '
                        'payload LONGTEXT NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin')

    def get(self, name):
        with self.target.cursor() as cur:
            cur.execute(f'SELECT payload FROM {self.ref} WHERE entry_name=%s', (name,))
            row = cur.fetchone()
        return json.loads(row[0]) if row else None

    def put(self, name, value):
        with self.target.cursor() as cur:
            cur.execute(f'INSERT INTO {self.ref} (entry_name,payload) VALUES (%s,%s) '
                        'ON DUPLICATE KEY UPDATE payload=VALUES(payload)',
                        (name, json.dumps(value, ensure_ascii=False)))


def table_exists(target, schema, table):
    with target.cursor() as cur:
        cur.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s', (schema, table))
        return cur.fetchone()[0] == 1


def ddl_hash(target, schema, name):
    with target.cursor() as cur:
        cur.execute('SHOW CREATE TABLE ' + quoted(schema, 'mysql') + '.' + quoted(name, 'mysql'))
        return fingerprint(cur.fetchone()[1])


def restore_digest(report):
    digest = Digest()
    digest.count = int(report['count'])
    digest.total = int(report['sha256_multiset_sum'], 16)
    digest.squared = int(report['sha256_multiset_squares'], 16)
    return digest


def bounded_row(row, max_bytes):
    result, size = [], 0
    for value in row:
        if hasattr(value, 'read'):
            # Enforce a limit before allocating. CLOB size is characters; budget 4 bytes per character.
            length = value.size()
            if length * 8 + 1024 > max_bytes - size:
                raise MigrationError('LOB excede limite conservador por linha; exige transporte dedicado.')
            value = value.read()
        token = value_token(value)
        # Includes serialization overhead and conservative SQL escaping overhead.
        size += len(json.dumps(token, ensure_ascii=False).encode()) * 2 + 32
        if size > max_bytes:
            raise MigrationError('Linha excede o limite de bytes configurado.')
        result.append(value)
    return tuple(result), size


def limited_batches(cursor, batch_rows, max_bytes):
    batch, size = [], 0
    while True:
        raw = cursor.fetchone()
        if raw is None:
            break
        row, count = bounded_row(raw, max_bytes)
        if batch and (len(batch) >= batch_rows or size + count > max_bytes):
            yield batch, size
            batch, size = [], 0
        batch.append(row)
        size += count
    if batch:
        yield batch, size


def target_digest(target, table, schema, max_bytes):
    if table.get('lob_stream'):
        from lob_streaming import target_digest as lob_digest
        return lob_digest(target, table, schema, max_bytes)
    from pymysql.cursors import SSCursor
    columns = ','.join(quoted(c['column_name'], 'mysql') for c in table['columns'])
    conditions, params = [], []
    segment = table.get('_segment')
    if segment:
        for bound, operator in [('lower', '>='), ('upper', '<')]:
            if segment[bound] is not None:
                conditions.append(quoted(table['primary_key'][0], 'mysql') + ' ' + operator + ' %s')
                params.append(decimal.Decimal(segment[bound]))
    where = ' WHERE ' + ' AND '.join(conditions) if conditions else ''
    lob_columns = [c for c in table['columns'] if c['data_type'] in ('CLOB', 'NCLOB', 'BLOB')]
    if lob_columns:
        measures = ','.join('MAX(OCTET_LENGTH(' + quoted(c['column_name'], 'mysql') + '))' for c in lob_columns)
        with target.cursor() as cur:
            cur.execute(f'SELECT {measures} FROM {quoted(schema, "mysql")}.{quoted(table["table_name"], "mysql")}')
            if any((size or 0) * (4 if column['data_type'] == 'BLOB' else 2) + 1024 > max_bytes
                   for size, column in zip(cur.fetchone(), lob_columns)):
                raise MigrationError('LOB de destino excede orçamento de validação.')
    result = Digest()
    with closing(target.cursor(SSCursor)) as cur:
        cur.execute(f'SELECT {columns} FROM {quoted(schema, "mysql")}.{quoted(table["table_name"], "mysql")}' + where, tuple(params))
        for batch, _ in limited_batches(cur, 100, max_bytes):
            for row in batch:
                result.add(row)
    return result.report()


def resumable_key(table):
    keys = table.get('primary_key', [])
    if len(keys) != 1:
        return None
    column = next(c for c in table['columns'] if c['column_name'] == keys[0])
    return keys[0] if column['data_type'] == 'NUMBER' else None


def source_select(table, owner, scn, key=None, last_key=None):
    columns = ','.join(quoted(c['column_name'], 'oracle') for c in table['columns'])
    sql = f'SELECT {columns} FROM {quoted(owner, "oracle")}.{quoted(table["table_name"], "oracle")} AS OF SCN :snapshot'
    binds = {'snapshot': int(scn)}
    from migration_options import filter_sql
    conditions, filter_binds = filter_sql(table)
    binds.update(filter_binds)
    if table.get('_segment'):
        for bound, operator in [('lower', '>='), ('upper', '<')]:
            value = table['_segment'][bound]
            if value is not None:
                conditions.append(quoted(key or table['primary_key'][0], 'oracle') + ' ' + operator + ' :segment_' + bound)
                binds['segment_' + bound] = decimal.Decimal(value)
    if key:
        if last_key is not None:
            conditions.append(f'{quoted(key, "oracle")} > :last_key')
            binds['last_key'] = decimal.Decimal(last_key)
    if conditions:
        sql += ' WHERE ' + ' AND '.join('(' + condition + ')' for condition in conditions)
    if key:
        sql += ' ORDER BY ' + quoted(key, 'oracle')
    return sql, binds


def copy_table(source, target, journal, table, owner, schema, scn, batch_rows, max_bytes, event, control=None):
    def guard():
        if control:
            control()
    guard()
    name = table['table_name']
    key = resumable_key(table)
    segment = table.get('_segment')
    entry = ('segment:' + name + ':' + str(segment['id'])) if segment else 'table:' + name
    state = journal.get(entry)
    if state is None:
        if segment:
            parent = journal.get('table:' + name)
            if not parent or parent.get('mode') != 'segmented' or parent['phase'] != 'loading' or segment not in parent['segments']:
                raise MigrationError('Faixa sem plano/journal de tabela compativel.')
            state = {'phase': 'loading', 'started_at': now(), 'digest': Digest().report(),
                     'last_key': None, 'bytes': 0, 'chunks': 0, 'seconds': 0, 'ddl_hash': parent['ddl_hash']}
            journal.put(entry, state)
            guard()
            target.commit()
        else:
            if table_exists(target, schema, name):
                raise MigrationError('Tabela preexistente sem registro de propriedade: ' + name)
            state = {'phase': 'creating', 'started_at': now(), 'digest': Digest().report(),
                     'last_key': None, 'bytes': 0, 'chunks': 0, 'seconds': 0}
            journal.put(entry, state)
            guard()
            target.commit()
            guard()
            with target.cursor() as cur:
                cur.execute(make_ddl(table, schema))
            state.update(phase='loading', ddl_hash=ddl_hash(target, schema, name))
            journal.put(entry, state)
            guard()
            target.commit()
    elif not segment and state.get('mode') == 'segmented':
        raise MigrationError('Retome a carga segmentada com --segments-per-table original.')
    elif state['phase'] == 'creating':
        raise MigrationError('DDL com resultado incerto; conferir objeto e journal manualmente: ' + name)
    if state['ddl_hash'] != ddl_hash(target, schema, name):
        raise MigrationError('DDL de destino alterado desde o checkpoint: ' + name)
    observed = target_digest(target, table, schema, max_bytes)
    if observed != state['digest']:
        raise MigrationError('Conteúdo de destino difere do checkpoint: ' + name)
    # End the consistent-read transaction before any new writes or post-DDL checks.
    target.rollback()
    if state['phase'] == 'loaded':
        event('table_verified', name, rows=state['digest']['count'])
        return state
    if not key and state['digest']['count']:
        raise MigrationError('Tabela sem PK numérica simples só retoma entre tabelas: ' + name)
    expected = restore_digest(state['digest'])
    sql, binds = source_select(table, owner, scn, key, state['last_key'])
    columns = ','.join(quoted(c['column_name'], 'mysql') for c in table['columns'])
    placeholders = ','.join('CONVERT(%s USING utf8mb4)' if table.get('lob_stream') and c['data_type'] in ('CLOB', 'NCLOB') else '%s' for c in table['columns'])
    insert = f'INSERT INTO {quoted(schema, "mysql")}.{quoted(name, "mysql")} ({columns}) VALUES ({placeholders})'
    try:
        with closing(source.cursor()) as reader, target.cursor() as writer:
            reader.arraysize = 1  # Bound Oracle prefetch memory independently of the outgoing batch.
            reader.prefetchrows = 0
            reader.execute(sql, binds)
            if table.get('lob_stream'):
                from lob_streaming import stream_batches
                batches = stream_batches(reader, target, table, max_bytes, control)
            else:
                batches = limited_batches(reader, batch_rows, max_bytes)
            for batch, size in batches:
                guard()
                started = time.monotonic()
                from migration_options import transform_row
                batch = [transform_row(table, row) for row in batch]
                writer.executemany(insert, batch)
                if table.get('lob_stream'):
                    from lob_streaming import streamed_bytes, verify_row
                    size += streamed_bytes(batch)
                    verify_row(target, table, schema, batch[0], max_bytes)
                for row in batch:
                    expected.add(row)
                state.update(digest=expected.report(), bytes=state['bytes'] + size,
                             chunks=state['chunks'] + 1, seconds=state['seconds'] + time.monotonic() - started)
                if key:
                    position = [c['column_name'] for c in table['columns']].index(key)
                    state['last_key'] = format(decimal.Decimal(batch[-1][position]), 'f')
                    guard()
                    journal.put(entry, state)
                    # Rows and checkpoint are committed together. Uncertain COMMIT is reconciled on resume.
                    target.commit()
                    event('chunk_committed', name, rows=state['digest']['count'], chunks=state['chunks'], bytes=state['bytes'])
        guard()
        observed = target_digest(target, table, schema, max_bytes)
        if observed != expected.report():
            raise MigrationError('Validação de conteúdo falhou: ' + name)
        state.update(phase='loaded', finished_at=now())
        guard()
        journal.put(entry, state)
        target.commit()
        event('table_loaded', name, rows=state['digest']['count'], bytes=state['bytes'])
        return state
    except BaseException:
        target.rollback()
        raise


def apply_schema(target, journal, table, schema, sql, event):
    operation = 'ddl:' + fingerprint(sql)
    marker = journal.get(operation)
    if marker:
        if marker['phase'] != 'applied':
            raise MigrationError('DDL com resultado incerto; conciliar antes de retomar: ' + table['table_name'])
        return
    journal.put(operation, {'phase': 'applying', 'table': table['table_name']})
    target.commit()
    with target.cursor() as cur:
        cur.execute(sql)
    state = journal.get('table:' + table['table_name'])
    state['ddl_hash'] = ddl_hash(target, schema, table['table_name'])
    journal.put('table:' + table['table_name'], state)
    journal.put(operation, {'phase': 'applied', 'table': table['table_name']})
    target.commit()
    event('schema_applied', table['table_name'], operation=fingerprint(sql))


def execute(args, assessment, execution_plan, source, target, fresh):
    check_binding(assessment, fresh)
    segments = int(getattr(args, 'segments_per_table', 1))
    if segments > 1:
        from segmented_migration import require_segmentable
        for table in assessment['source']['tables']:
            require_segmentable(table)
    work, schema = args.work_dir, assessment['target']['schema']
    work.mkdir(parents=True, exist_ok=True)
    def event(kind, table=None, **fields):
        with (work / 'events.jsonl').open('a', encoding='utf-8') as stream:
            stream.write(json.dumps(dict(at=now(), event=kind, table=table, **fields)) + '\n')
        if kind == 'worker_started':
            report.setdefault('active_tables', {})[table] = fields['worker_id']
        elif kind in ('worker_finished', 'worker_failed'):
            report.setdefault('active_tables', {}).pop(table, None)
        if kind == 'chunk_committed':
            report.setdefault('progress', {})[table] = dict(at=now(), **fields)
            write_json(work / 'run.json', report)
    manifest_path = work / 'run.json'
    if args.resume:
        report = read_json(manifest_path)
        if report.get('format') != 2 or report['plan_hash'] != fingerprint(execution_plan):
            raise MigrationError('Checkpoint incompatível com plano/versão.')
    else:
        if manifest_path.exists():
            raise MigrationError('Execução anterior detectada; use --resume com o mesmo plano.')
        run_id = uuid.uuid4().hex
        report = {'format': 2, 'run_id': run_id, 'journal': 'MIGRATOR_J_' + run_id[:20],
                  'plan_hash': fingerprint(execution_plan), 'identity': assessment['identity'],
                  'snapshot_scn': query(source, 'SELECT current_scn FROM v$database')[0]['current_scn'],
                  'status': 'preparing', 'started_at': now(), 'tables': []}
        selected = {t['table_name'].casefold() for t in assessment['source']['tables']}
        existing = {x.casefold() for x in fresh['target']['existing_tables']}
        if selected & existing:
            raise MigrationError('Tabela de destino surgiu após o assessment; nenhuma carga iniciada.')
        # Durable intent precedes the first destination DDL.
        write_json(manifest_path, report)
    if not same_identity(report['identity'], fresh['identity']):
        raise MigrationError('Identidade do checkpoint difere do ambiente atual.')
    journal = Journal(target, schema, report['journal'])
    binding = {k: report[k] for k in ('run_id', 'plan_hash', 'identity', 'snapshot_scn')}
    with destination_lock(target, schema):
        if not args.resume:
            journal.create()
            journal.put('run', binding)
            target.commit()
        elif journal.get('run') != binding:
            raise MigrationError('Journal do destino não pertence a esta execução.')
        report.update(status='running', resumed_at=now() if args.resume else None)
        report['active_tables'] = {}
        for key in ('table_errors', 'pending_tables'):
            report.pop(key, None)
        event('run_started', run_id=report['run_id'], resume=args.resume)
        write_json(manifest_path, report)
        try:
            report['phase'] = 'data'
            with target.cursor() as cur:
                cur.execute('SELECT @@max_allowed_packet')
                packet_limit = int(cur.fetchone()[0])
            from parallel_migration import resources, load_tables
            limits = resources(args, segments if segments > 1 else len(assessment['source']['tables']), packet_limit)
            report['resources'] = limits
            report['resources']['segments_per_table'] = segments
            def completed(table, state):
                summary = {k: v for k, v in state.items() if k != 'last_key'}
                if table.get('lob_stream'):
                    summary['lob_stream'] = table['lob_stream']
                summary['table'] = table['table_name']
                rate_name = 'verified_rows_per_second' if table.get('lob_stream') else 'insert_rows_per_second'
                summary[rate_name] = state['digest']['count'] / max(state['seconds'], 0.001)
                report['tables'] = [x for x in report['tables'] if x['table'] != table['table_name']] + [summary]
                write_json(manifest_path, report)
            if segments > 1:
                from segmented_migration import copy_segmented
                for table in assessment['source']['tables']:
                    state = copy_segmented(args, assessment, report, source, target, journal, table, binding, event, limits)
                    completed(table, state)
            elif limits['workers'] > 1:
                load_tables(args, assessment, report, target, binding, event, completed, limits)
                target.rollback()  # Refresh the coordinator's MVCC view after worker commits.
            else:
                source.call_timeout = int(getattr(args, 'db_call_timeout_ms', 60000))
                for table in assessment['source']['tables']:
                    report['current_table'] = table['table_name']
                    write_json(manifest_path, report)
                    from migration_options import has_lob
                    effective_batch = min(args.batch_size, getattr(args, 'blob_batch_size', 50)) if has_lob(table) else args.batch_size
                    state = copy_table(source, target, journal, table, assessment['source']['owner'], schema,
                                       report['snapshot_scn'], effective_batch, limits['payload_bytes_per_worker'], event)
                    completed(table, state)
            report['phase'] = 'schema'
            for generator in (secondary_ddl, foreign_ddl):
                for table in assessment['source']['tables']:
                    report['current_table'] = table['table_name']
                    for sql in generator(table, schema):
                        apply_schema(target, journal, table, schema, sql, event)
            report['phase'] = 'postcheck'
            for table in assessment['source']['tables']:
                state = journal.get('table:' + table['table_name'])
                if ddl_hash(target, schema, table['table_name']) != state['ddl_hash']:
                    raise MigrationError('Estrutura final diverge do journal.')
                # A constraint/index DDL may legitimately change SHOW CREATE TABLE.
                for summary in report['tables']:
                    if summary['table'] == table['table_name']:
                        summary['ddl_hash'] = state['ddl_hash']
            for key in ('error_type', 'hint', 'vendor_code', 'failed_at'):
                report.pop(key, None)
            report.update(status='succeeded', phase='complete', finished_at=now(), current_table=None)
        except BaseException as exc:
            interrupted = isinstance(exc, (KeyboardInterrupt, SystemExit))
            report.update(status='interrupted' if interrupted else 'failed', **safe_error(exc), failed_at=now())
            if interrupted:
                report.update(hint='Operacao interrompida pelo operador; preserve checkpoint/plano para retomar.', vendor_code=None)
            if hasattr(exc, 'table_errors'):
                report.update(table_errors=exc.table_errors, pending_tables=exc.pending_tables,
                              hint='Falha na carga paralela. Cargas em voo foram aguardadas; indices/FKs nao foram aplicados.')
            event('run_interrupted' if interrupted else 'run_failed', report.get('current_table'), error_type=type(exc).__name__)
            raise
        finally:
            report['active_tables'] = {}
            write_json(manifest_path, report)
            lines = ['# Execução ' + report['run_id'], '', 'Estado: ' + report['status'], '',
                     '| Tabela | Linhas | Bytes estimados | Blocos |', '|---|---:|---:|---:|']
            for table in report['tables']:
                lines.append(f'| {table["table"]} | {table["digest"]["count"]} | {table["bytes"]} | {table["chunks"]} |')
            lines += ['', 'Fase: ' + report.get('phase', 'preparação'),
                      'Tabela atual: ' + str(report.get('current_table') or '—')]
            if report.get('hint'):
                lines += ['Falha: ' + report['hint'], 'Código do fornecedor: ' + str(report.get('vendor_code'))]
            for failure in report.get('table_errors', []):
                lines.append('Tabela com falha: ' + failure['table'] + '; ' + failure['hint'])
            if report.get('pending_tables'):
                lines.append('Tabelas ainda nao iniciadas: ' + ', '.join(report['pending_tables']))
            for table, progress in report.get('progress', {}).items():
                lines.append(f'Último bloco com resposta confirmada em {table}: {progress["rows"]} linhas; {progress["bytes"]} bytes estimados.')
            lines += ['', '## Recuperação', '',
                'Dados de blocos confirmados permanecem no destino. Não reaplicar INSERTs manualmente.',
                'Retomar com o mesmo diretório/plano e --resume --offline-confirmed; o SCN original é preservado.',
                'DDL com resultado incerto exige conciliação manual. Não há DROP/TRUNCATE automático.',
                'Journal transacional: ' + schema + '.' + report['journal'],
                'Se o UNDO/LOB antigo não estiver mais disponível, iniciar nova execução em destino vazio revisado.']
            (work / 'run_report.md').write_text('\n'.join(lines) + '\n', encoding='utf-8')
    return report


def validate(args, assessment, execution_plan, source, target):
    report = read_json(args.work_dir / 'run.json')
    if report.get('format') != 2 or report['status'] != 'succeeded' or report['plan_hash'] != fingerprint(execution_plan):
        raise MigrationError('Execução completa vinculada ao plano obrigatório.')
    if not same_identity(environment_identity(source, target), report['identity']):
        raise MigrationError('Validação apontada para outro ambiente.')
    journal = Journal(target, assessment['target']['schema'], report['journal'])
    expected_binding = {k: report[k] for k in ('run_id', 'plan_hash', 'identity', 'snapshot_scn')}
    if journal.get('run') != expected_binding:
        raise MigrationError('Journal de validação incompatível.')
    results = []
    with destination_lock(target, assessment['target']['schema']):
        for table in assessment['source']['tables']:
            state = journal.get('table:' + table['table_name'])
            observed = target_digest(target, table, assessment['target']['schema'], args.max_batch_bytes)
            same_ddl = ddl_hash(target, assessment['target']['schema'], table['table_name']) == state['ddl_hash']
            results.append({'table': table['table_name'], 'pass': observed == state['digest'] and same_ddl,
                            'content_matches': observed == state['digest'], 'schema_matches': same_ddl,
                            'observed': observed, 'expected': state['digest']})
            if getattr(args, 'diagnose_differences', False) and observed != state['digest']:
                if not same_ddl:
                    results[-1]['diagnostic'] = dict(status='unsupported', complete=False, reason='target_schema_changed')
                else:
                    try:
                        from validation_diagnostics import diagnose_table
                        results[-1]['diagnostic'] = diagnose_table(source, target, table, assessment['source']['owner'],
                            assessment['target']['schema'], report['snapshot_scn'], args)
                    except Exception as exc:
                        results[-1]['diagnostic'] = dict(status='error', complete=False, **safe_error(exc))
        target.rollback()
    write_json(args.work_dir / 'validation.json', {'at': now(), 'pass': all(x['pass'] for x in results), 'checks': results})
    from migration_reports import report_workspace
    report_workspace(args.work_dir, kinds=['validation'])
    if not all(x['pass'] for x in results):
        raise MigrationError('Validação encontrou divergências.')
