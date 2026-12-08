"""Opt-in, persisted integer-PK ranges; table-at-a-time, bounded parallel workers."""
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
import copy
import queue
import threading

import migration_core as core
import reliable_migration as engine
from parallel_migration import table_lock, connection_id, check_control, ParallelLoadError


def require_segmentable(table):
    key = engine.resumable_key(table)
    column = next((c for c in table['columns'] if c['column_name'] == key), {})
    from migration_options import has_lob
    if not key or column.get('data_scale') != 0 or has_lob(table):
        raise core.MigrationError('Faixas exigem PK NUMBER inteira simples e tabela sem LOB: ' + table['table_name'])


def integer_ranges(minimum, maximum, count):
    if not 2 <= count <= 32:
        raise core.MigrationError('Faixas exigem 2..32 segmentos solicitados.')
    if minimum is None and maximum is None:
        return [dict(id=0, lower=None, upper=None)]
    if minimum is None or maximum is None or int(minimum) != minimum or int(maximum) != maximum or minimum > maximum:
        raise core.MigrationError('Limites invalidos para faixas de PK inteira.')
    # Integer arithmetic keeps 38-digit Oracle NUMBER exact; no Decimal rounding or floats.
    lo, hi = int(minimum), int(maximum)
    width = (hi - lo + count) // count
    splits = list(range(lo + width, hi + 1, width))
    boundaries = [None] + [str(x) for x in splits] + [None]
    return [dict(id=i, lower=boundaries[i], upper=boundaries[i+1]) for i in range(len(boundaries)-1)]


def bounds(source, table, owner, scn):
    from migration_options import filter_sql
    conditions, binds = filter_sql(table)
    binds['snapshot'] = int(scn)
    key = core.quoted(table['primary_key'][0], 'oracle')
    sql = 'SELECT MIN(' + key + ') lo,MAX(' + key + ') hi FROM ' + core.quoted(owner, 'oracle') + '.' + core.quoted(table['table_name'], 'oracle') + ' AS OF SCN :snapshot'
    if conditions:
        sql += ' WHERE ' + ' AND '.join('(' + c + ')' for c in conditions)
    row = core.query(source, sql, binds)[0]
    return row['lo'], row['hi']


def copy_segmented(args, assessment, report, source, target, journal, table, binding, event, limits):
    require_segmentable(table)
    name, schema, owner = table['table_name'], assessment['target']['schema'], assessment['source']['owner']
    entry = 'table:' + name
    with table_lock(target, schema, name):
        state = journal.get(entry)
        if state is None:
            if engine.table_exists(target, schema, name):
                raise core.MigrationError('Tabela preexistente sem journal: ' + name)
            lo, hi = bounds(source, table, owner, report['snapshot_scn'])
            state = dict(phase='creating', mode='segmented', segments=integer_ranges(lo, hi, args.segments_per_table),
                         requested_segments=args.segments_per_table, started_at=engine.now(),
                         digest=core.Digest().report(), chunks=0, bytes=0, seconds=0, last_key=None)
            journal.put(entry, state)
            target.commit()
            with target.cursor() as cur:
                cur.execute(core.make_ddl(table, schema))
            state.update(phase='loading', ddl_hash=engine.ddl_hash(target, schema, name))
            journal.put(entry, state)
            target.commit()
        elif state.get('mode') != 'segmented' or state.get('requested_segments') != args.segments_per_table:
            raise core.MigrationError('Nao mude o modo/numero de segmentos na retomada: ' + name)
        elif state['phase'] == 'creating':
            raise core.MigrationError('DDL segmentado incerto; conciliar manualmente: ' + name)
        if engine.ddl_hash(target, schema, name) != state['ddl_hash']:
            raise core.MigrationError('DDL de destino alterado: ' + name)
        if state['phase'] == 'loaded':
            if engine.target_digest(target, table, schema, limits['payload_bytes_per_worker']) != state['digest']:
                raise core.MigrationError('Conteudo de destino difere do checkpoint: ' + name)
            target.rollback()
            return state
        target.rollback()
        owner_id = connection_id(target)
        cancel, messages = threading.Event(), queue.SimpleQueue()
        def emit(kind, _name, **fields):
            messages.put(('segment_' + kind, _name, fields))
        def drain():
            while True:
                try:
                    kind, table_name, fields = messages.get_nowait()
                except queue.Empty:
                    return
                event(kind, table_name, **fields)
        def perform(segment, src, dst):
            src.call_timeout = int(getattr(args, 'db_call_timeout_ms', 60000))
            if not engine.same_identity(engine.environment_identity(src, dst), report['identity']):
                raise core.MigrationError('Worker de faixa conectado a outro ambiente.')
            worker_journal = engine.Journal(dst, schema, report['journal'])
            if worker_journal.get('run') != binding:
                raise core.MigrationError('Journal de faixa pertence a outra execucao.')
            dst.rollback()
            with dst.cursor() as cur:
                cur.execute('SELECT @@max_allowed_packet')
                payload = min(limits['payload_bytes_per_worker'], int(cur.fetchone()[0]) // 4)
            if payload < 1024:
                raise core.MigrationError('Packet insuficiente no worker de faixa.')
            local_table = copy.deepcopy(table)
            local_table['_segment'] = segment
            def guard():
                check_control(dst, schema, owner_id, cancel)
            with table_lock(dst, schema, name + ':' + str(segment['id'])):
                return engine.copy_table(src, dst, worker_journal, local_table, owner, schema, report['snapshot_scn'],
                    args.batch_size, payload,
                    lambda kind, tab, **fields: emit(kind, tab, segment_id=segment['id'], **fields), control=guard)
        def worker(segment):
            from lob_streaming import backend_options
            with core.connections(**backend_options(assessment)) as (src, dst):
                return perform(segment, src, dst)
        if limits['workers'] == 1:
            for segment in state['segments']:
                try:
                    perform(segment, source, target)
                finally:
                    drain()
        else:
            pool = ThreadPoolExecutor(max_workers=limits['workers'], thread_name_prefix='migration-range')
            waiting = iter(state['segments'])
            active, errors = {}, []
            def dispatch():
                segment = next(waiting, None)
                if segment is not None:
                    active[pool.submit(worker, segment)] = segment
            try:
                for _ in range(limits['workers']):
                    dispatch()
                while active:
                    done, _ = wait(active, timeout=0.05, return_when=FIRST_COMPLETED)
                    drain()
                    for future in done:
                        segment = active.pop(future)
                        try:
                            future.result()
                        except Exception as exc:
                            errors.append(dict(table=name, segment_id=segment['id'], **engine.safe_error(exc)))
                    if not errors:
                        for _ in done:
                            dispatch()
            except BaseException:
                cancel.set()
                raise
            finally:
                pool.shutdown(wait=True, cancel_futures=True)
                drain()
            if errors:
                raise ParallelLoadError(errors, [name + ':segment:' + str(x['id']) for x in waiting])
        # Fresh MVCC view of worker commits, then one combined whole-table check.
        target.rollback()
        combined = core.Digest()
        chunks = size = seconds = 0
        for segment in state['segments']:
            part = journal.get('segment:' + name + ':' + str(segment['id']))
            if not part or part['phase'] != 'loaded':
                raise core.MigrationError('Faixa sem conclusao confirmada: ' + name)
            digest = engine.restore_digest(part['digest'])
            combined.count += digest.count
            combined.total = (combined.total + digest.total) % (2**256)
            combined.squared = (combined.squared + digest.squared) % (2**256)
            chunks += part['chunks']
            size += part['bytes']
            seconds += part['seconds']
        if engine.target_digest(target, table, schema, limits['payload_bytes_per_worker']) != combined.report():
            raise core.MigrationError('Conteudo global diverge das faixas: ' + name)
        state.update(phase='loaded', digest=combined.report(), chunks=chunks, bytes=size, seconds=seconds, finished_at=engine.now())
        journal.put(entry, state)
        target.commit()
        event('table_loaded', name, rows=combined.count, segments=len(state['segments']))
        return state
