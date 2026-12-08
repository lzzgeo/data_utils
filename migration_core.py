"""Conservative Oracle -> MySQL table copier. No third-party code is executed."""
from __future__ import annotations

import argparse
import datetime as dt
import decimal
import hashlib
import json
import os
from pathlib import Path
import re
import sys
from contextlib import closing, contextmanager


class MigrationError(Exception):
    pass


def identifier(value):
    # Deliberately exclude quoted/mixed punctuation identifiers for this increment.
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_$#]{0,63}", value):
        raise MigrationError("Identificador fora do subconjunto suportado: " + value)
    return value


def quoted(value, dialect):
    identifier(value)
    mark = '"' if dialect == "oracle" else '`'
    return mark + value + mark


def mysql_type(column):
    if column.get('raw_to_uuid'):
        if column['data_type'] != 'RAW' or column['data_length'] != 16:
            raise MigrationError('Conversão UUID requer coluna RAW(16).')
        return 'CHAR(36)'
    kind = column["data_type"]
    if kind in ("VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR"):
        length = int(column["char_length"])
        # Avoid exceeding the InnoDB row limit with automatic wide VARCHARs.
        return f"VARCHAR({length})" if length <= 1000 else "LONGTEXT"
    if kind == "NUMBER":
        p, s = column.get("data_precision"), column.get("data_scale")
        if p is None or s is None or s < 0 or s > 30 or p > 65 or s > p:
            raise MigrationError("NUMBER sem precisão/escala representável: " + column["column_name"])
        return f"DECIMAL({p},{s})"
    if kind == "DATE":
        return "DATETIME(0)"  # Oracle DATE contains time of day.
    if kind.startswith("TIMESTAMP") and "TIME ZONE" not in kind:
        scale = int(column.get("data_scale") or 0)
        if scale <= 6:
            return f"DATETIME({scale})"
    if kind in ("CLOB", "NCLOB"):
        return "LONGTEXT"
    if kind == "BLOB":
        return "LONGBLOB"
    if kind == "RAW":
        return f"VARBINARY({int(column['data_length'])})"
    raise MigrationError("Tipo requer conversão revisada: " + kind)


def make_ddl(table, target_schema):
    from schema_support import default_sql
    columns = []
    for c in table["columns"]:
        columns.append("  " + quoted(c["column_name"], "mysql") + " " + mysql_type(c)
                       + (" NOT NULL" if c["nullable"] == "N" else " NULL") + default_sql(c))
    pk = table.get("primary_key", [])
    if pk:
        columns.append("  PRIMARY KEY (" + ", ".join(quoted(c, "mysql") for c in pk) + ")")
    return ("CREATE TABLE " + quoted(target_schema, "mysql") + "."
            + quoted(table["table_name"], "mysql") + " (\n" + ",\n".join(columns)
            + "\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;")


def write_json(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open('w', encoding='utf-8') as stream:
        stream.write(json.dumps(data, ensure_ascii=False, indent=2, default=str))
        stream.flush()
        os.fsync(stream.fileno())
    tmp.replace(path)


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def fingerprint(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


def required(name):
    value = os.environ.get(name)
    if not value:
        raise MigrationError("Variável de ambiente ausente: " + name)
    return value


@contextmanager
def connections(backend="pymysql"):
    try:
        import oracledb
        import pymysql
    except ImportError as exc:
        raise MigrationError("Instale requirements-migration.txt antes de conectar.") from exc
    if not hasattr(oracledb.defaults, "fetch_decimals"):
        raise MigrationError("Atualize python-oracledb: suporte a fetch_decimals obrigatório.")
    oracledb.defaults.fetch_decimals = True
    oracledb.defaults.fetch_lobs = True
    with closing(oracledb.connect(user=required("ORA_USER"), password=required("ORA_PASSWORD"),
                                  dsn=required("ORA_DSN"), tcp_connect_timeout=10)) as source:
        if backend == 'connector':
            from mysql_connector_adapter import connect as destination_connect
            destination_kwargs = dict(connection_timeout=10, read_timeout=60, write_timeout=60)
        elif backend == 'pymysql':
            destination_connect = pymysql.connect
            destination_kwargs = dict(connect_timeout=10, read_timeout=60, write_timeout=60)
        else:
            raise MigrationError('Adaptador MySQL nao suportado.')
        with closing(destination_connect(host=required("MYSQL_HOST"),
                     port=int(os.environ.get("MYSQL_PORT", "3306")),
                     user=required("MYSQL_USER"), password=required("MYSQL_PASSWORD"),
                     database=required("MYSQL_DATABASE"), charset="utf8mb4", autocommit=False,
                     ssl_ca=required("MYSQL_SSL_CA"), ssl_verify_cert=True,
                     ssl_verify_identity=True, **destination_kwargs)) as target:
            # Local configuration only. No global/system parameter changes.
            with target.cursor() as cur:
                cur.execute("SHOW SESSION STATUS LIKE 'Ssl_cipher'")
                cipher = cur.fetchone()
                if not cipher or not cipher[1]:
                    raise MigrationError('A sessão MySQL não negociou TLS; conexão recusada.')
                cur.execute("SET SESSION sql_mode = 'STRICT_ALL_TABLES,NO_ZERO_DATE,NO_ZERO_IN_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION'")
            yield source, target


def query(connection, sql, binds=None):
    with closing(connection.cursor()) as cur:
        cur.execute(sql, binds or {})
        names = [c[0].lower() for c in cur.description]
        return [dict(zip(names, [int(v) if isinstance(v, decimal.Decimal) and v == v.to_integral_value()
                                else v for v in row])) for row in cur.fetchall()]


def collect(source, target, owner, names, profile=False, target_free_bytes=None):
    identifier(owner)
    for name in names:
        identifier(name)
    tables = []
    # ALL_* views honor the user's privileges; no SYSDBA connection.
    for name in names:
        binds = {"owner": owner, "name": name}
        meta = query(source, "SELECT table_name,tablespace_name,temporary,partitioned,iot_type,num_rows,avg_row_len,blocks,last_analyzed "
                     "FROM all_tables WHERE owner=:owner AND table_name=:name", binds)
        if len(meta) != 1:
            raise MigrationError("Tabela não encontrada ou inacessível: " + owner + "." + name)
        table = meta[0]
        table["columns"] = query(source, "SELECT column_name,data_type,data_length,char_length,"
            "data_precision,data_scale,nullable,default_length,data_default,virtual_column,identity_column "
            "FROM all_tab_columns WHERE owner=:owner AND table_name=:name ORDER BY column_id", binds)
        table["constraints"] = query(source, "SELECT constraint_name,constraint_type,search_condition_vc,status,validated,"
            "index_owner,index_name,r_owner,r_constraint_name,delete_rule,deferrable,deferred "
            "FROM all_constraints WHERE owner=:owner AND table_name=:name ORDER BY constraint_name", binds)
        table["primary_key"] = [r["column_name"] for r in query(source,
            "SELECT cc.column_name FROM all_cons_columns cc JOIN all_constraints c "
            "ON c.owner=cc.owner AND c.constraint_name=cc.constraint_name "
            "WHERE cc.owner=:owner AND cc.table_name=:name AND c.constraint_type='P' ORDER BY cc.position", binds)]
        table["indexes"] = query(source, "SELECT owner,index_name,index_type,uniqueness,tablespace_name "
            "FROM all_indexes WHERE table_owner=:owner AND table_name=:name ORDER BY index_name", binds)
        for index in table['indexes']:
            index['columns'] = query(source, 'SELECT column_name,descend FROM all_ind_columns '
                'WHERE index_owner=:owner AND index_name=:name ORDER BY column_position',
                {'owner': index['owner'], 'name': index['index_name']})
        for constraint in table['constraints']:
            constraint['columns'] = [r['column_name'] for r in query(source,
                'SELECT column_name FROM all_cons_columns WHERE owner=:owner AND constraint_name=:name ORDER BY position',
                {'owner': owner, 'name': constraint['constraint_name']})]
            if constraint['constraint_type'] == 'R':
                ref = query(source, 'SELECT table_name FROM all_constraints WHERE owner=:owner AND constraint_name=:name',
                            {'owner': constraint['r_owner'], 'name': constraint['r_constraint_name']})
                constraint['referenced_table'] = ref[0]['table_name'] if len(ref) == 1 else None
                constraint['referenced_columns'] = [r['column_name'] for r in query(source,
                    'SELECT column_name FROM all_cons_columns WHERE owner=:owner AND constraint_name=:name ORDER BY position',
                    {'owner': constraint['r_owner'], 'name': constraint['r_constraint_name']})]
        table["triggers"] = query(source, "SELECT trigger_name,status FROM all_triggers "
            "WHERE table_owner=:owner AND table_name=:name ORDER BY trigger_name", binds)
        tables.append(table)
    versions = query(source, "SELECT banner FROM v$version")
    character_sets = query(source, "SELECT parameter,value FROM nls_database_parameters "
                           "WHERE parameter IN ('NLS_CHARACTERSET','NLS_NCHAR_CHARACTERSET') ORDER BY parameter")
    with target.cursor() as cur:
        cur.execute("SELECT VERSION(), DATABASE(), @@innodb_page_size, @@innodb_file_per_table, @@lower_case_table_names, "
                    "@@character_set_server, @@collation_server, @@max_allowed_packet")
        version, schema, page_size, file_per_table, lower_case, charset, collation, packet = cur.fetchone()
        cur.execute("SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s", (schema,))
        existing = [r[0] for r in cur.fetchall()]
    from reliable_migration import environment_identity
    identity = environment_identity(source, target)
    from assessment_support import capacity_report
    capacity = capacity_report(source, tables, owner, profile, target_free_bytes)
    return {"format": 2, "direction": "oracle2mysql", "scope": "selected-tables-offline", 'identity': identity,
            'capacity': capacity,
            "status": "collected", "collected_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            "source": {"owner": owner, "versions": versions, "character_sets": character_sets, "tables": tables},
            "target": {"schema": schema, "version": version, "existing_tables": existing,
                       'character_set_server': charset, 'collation_server': collation, 'max_allowed_packet': packet,
                       "page_size": page_size, "file_per_table": file_per_table,
                       "lower_case_table_names": lower_case},
            "limits": ["Assessment restrito às tabelas selecionadas; não é inventário completo do banco.",
                       "Requer Oracle 19c+ e MySQL 8.0+; compatibilidade real deve ser validada em laboratório.",
                       "Sem CDC, conversão procedural ou rollback automático de DDL."]}


def plan(assessment):
    if assessment.get("status") != "collected" or assessment.get("direction") != "oracle2mysql":
        raise MigrationError("Assessment conectado e concluído obrigatório.")
    from schema_support import schema_blockers, secondary_ddl, foreign_ddl
    blockers = schema_blockers(assessment)
    capacity = assessment.get('capacity', {})
    if capacity.get('space_sufficient_for_estimate') is False:
        blockers.append('Espaço livre informado é inferior à margem estimada de planejamento.')
    for t in capacity.get('tables', []):
        if any((t.get('profile') or {}).get('incompatible_dates', {}).values()):
            blockers.append(t['table'] + ': datas fora do intervalo alvo MySQL.')
    target = assessment["target"]
    for table in assessment['source']['tables']:
        if not table.get('lob_stream'):
            continue
        cap = min(table['lob_stream']['max_bytes_per_row'], int(target.get('max_allowed_packet', 16*1024*1024)) - 65536)
        if cap < 1024:
            blockers.append(table['table_name'] + ': packet insuficiente para LOB streaming.')
        profile = next((x.get('profile') or {} for x in capacity.get('tables', []) if x['table'] == table['table_name']), {})
        if any(value is not None and value > cap for value in profile.get('lob_max_lengths', {}).values()):
            blockers.append(table['table_name'] + ': comprimento LOB do profiling excede limite minimo permitido; revisar politica/destino.')
    if assessment.get('options', {}).get('preserve_case') and target.get('lower_case_table_names') != 0:
        blockers.append('Preservação de case exige lower_case_table_names=0; nenhuma alteração global será feita.')
    if "mariadb" in target["version"].lower() or int(target["version"].split('.')[0]) < 8:
        blockers.append("Destino exige MySQL 8.0+; MariaDB não homologado.")
    if not target["file_per_table"]:
        blockers.append("Incremento atual suporta somente file-per-table habilitado.")
    if not any(re.search(r"(?:19|2[1-9])c|2[3-9]ai", v["banner"], re.I)
               for v in assessment["source"]["versions"]):
        blockers.append("Versão Oracle fora do alvo 19c+; conferir versão coletada.")
    for t in assessment["source"]["tables"]:
        name = t["table_name"]
        if any(name.casefold() == x.casefold() for x in target["existing_tables"]):
            blockers.append(name + ": já existe no destino; nenhuma exclusão automática permitida.")
        if t["temporary"] != "N" or t["partitioned"] != "NO" or t["iot_type"]:
            blockers.append(name + ": tabela temporária, particionada ou IOT exige revisão.")
        if t["triggers"]:
            blockers.append(name + ": triggers exigem conversão manual.")
        # Only simple NOT NULL checks are implicit in column nullability.
        for c in t["constraints"]:
            condition = c.get("search_condition_vc") or ""
            simple_nn = c["constraint_type"] == "C" and re.fullmatch(r'\s*"[^"\n]+"\s+IS\s+NOT\s+NULL\s*', condition, re.I)
            if c["constraint_type"] not in ("P", "R", "U") and not simple_nn:
                blockers.append(name + ": constraint não convertida: " + c["constraint_name"])
            if c["status"] != "ENABLED" or c["validated"] != "VALIDATED":
                blockers.append(name + ": constraint desabilitada ou não validada.")
        for index in t["indexes"]:
            if index["index_type"] != "NORMAL":
                blockers.append(name + ": índice requer revisão: " + index["index_name"])
        for col in t["columns"]:
            if col["virtual_column"] != "NO" or col["identity_column"] != "NO":
                blockers.append(name + "." + col["column_name"] + ": default, virtual ou identity requer revisão.")
            try:
                mysql_type(col)
                identifier(col["column_name"])
            except MigrationError as exc:
                blockers.append(name + ": " + str(exc))
        try:
            secondary_ddl(t, target['schema'])
            foreign_ddl(t, target['schema'])
        except (MigrationError, KeyError) as exc:
            blockers.append(name + ': DDL pendente de revisão: ' + str(exc))
    return {"format": 1, "assessment_hash": fingerprint(assessment),
            "strategy": "offline-stream-batches", "tablespace_policy": "flatten",
            "ready": not blockers, "blockers": blockers,
            "tables": [t["table_name"] for t in assessment["source"]["tables"]],
            'warnings': ['Sem PK numérica simples, a tabela usa transação integral e só retoma entre tabelas.',
                         'Capacidade estimada exige conferência do espaço livre no host de destino.']}


def value_token(value):
    if value is None:
        return ["null"]
    if isinstance(value, (decimal.Decimal, int)):
        number = format(decimal.Decimal(value), 'f')
        if '.' in number:
            number = number.rstrip('0').rstrip('.')
        return ["number", '0' if decimal.Decimal(number) == 0 else number]
    if isinstance(value, dt.datetime):
        return ["datetime", value.isoformat(timespec='microseconds')]
    if isinstance(value, bytes):
        return ["bytes", value.hex()]
    if isinstance(value, str):
        return ["text", value]
    from lob_streaming import LobFingerprint, OracleLobStream
    if isinstance(value, OracleLobStream):
        value = value.fingerprint()
    if isinstance(value, LobFingerprint):
        return ['lob-sha256-v1', value.kind, value.size_bytes, value.sha256]
    raise MigrationError("Valor de tipo não suportado para validação: " + type(value).__name__)


class Digest:
    """Order-independent multiset fingerprint; duplicates affect the result."""
    def __init__(self):
        self.count = self.total = self.squared = 0

    def add(self, row):
        encoded = json.dumps([value_token(x) for x in row], ensure_ascii=False, separators=(',', ':')).encode()
        number = int.from_bytes(hashlib.sha256(encoded).digest(), 'big')
        modulus = 2 ** 256
        self.count += 1
        self.total = (self.total + number) % modulus
        self.squared = (self.squared + number * number) % modulus

    def report(self):
        return {"count": self.count, "sha256_multiset_sum": f"{self.total:064x}",
                "sha256_multiset_squares": f"{self.squared:064x}"}


def rows(connection, sql, batch_size, mysql=False):
    if mysql:
        from pymysql.cursors import SSCursor
        cursor = connection.cursor(SSCursor)
    else:
        cursor = connection.cursor()
    with closing(cursor) as cur:
        cur.arraysize = batch_size
        cur.execute(sql)
        while True:
            batch = cur.fetchmany(batch_size)
            if not batch:
                break
            yield [tuple(x.read() if hasattr(x, 'read') else x for x in row) for row in batch]


def transfer(source, target, table, owner, schema, batch_size):
    name = table["table_name"]
    source_cols = ','.join(quoted(c["column_name"], 'oracle') for c in table["columns"])
    target_cols = ','.join(quoted(c["column_name"], 'mysql') for c in table["columns"])
    placeholders = ','.join(['%s'] * len(table["columns"]))
    table_ref = quoted(schema, 'mysql') + '.' + quoted(name, 'mysql')
    expected = Digest()
    with target.cursor() as cur:
        cur.execute(make_ddl(table, schema))
        try:
            for batch in rows(source, f'SELECT {source_cols} FROM {quoted(owner, "oracle")}.{quoted(name, "oracle")}', batch_size):
                for row in batch:
                    expected.add(row)
                cur.executemany(f'INSERT INTO {table_ref} ({target_cols}) VALUES ({placeholders})', batch)
            observed = Digest()
            for batch in rows(target, f'SELECT {target_cols} FROM {table_ref}', batch_size, mysql=True):
                for row in batch:
                    observed.add(row)
            if expected.report() != observed.report():
                raise MigrationError("Divergência de conteúdo: " + name)
            target.commit()  # One transaction per table, only after validation.
        except Exception:
            target.rollback()  # MySQL CREATE TABLE itself cannot be rolled back.
            raise
    return {"table": name, "status": "pass", "source": expected.report(), "target": observed.report()}


def require_ready(assessment, execution_plan):
    if execution_plan.get("assessment_hash") != fingerprint(assessment):
        raise MigrationError("Assessment mudou; gere um novo plano.")
    if not execution_plan.get("ready"):
        raise MigrationError("Plano bloqueado; confira plan.json.")


def main(argv=None):
    parser = argparse.ArgumentParser(description="Incremento seguro de ora2mysql (Python 3).")
    parser.add_argument("command", choices=['assess', 'plan', 'generate', 'run', 'validate', 'compare', 'report'])
    parser.add_argument('--work-dir', type=Path, default=Path('migration_work'))
    parser.add_argument('--owner')
    parser.add_argument('--inventory-owners', help='Owners adicionais separados por virgulas, apenas para inventario em assess.')
    parser.add_argument('--inventory-limit', type=int, default=10000, help='Teto por owner/consulta do inventario.')
    parser.add_argument('--diagnose-differences', action='store_true', help='Em validate, localizar diferencas por PK/coluna sem reparar dados.')
    parser.add_argument('--diagnostic-max-rows', type=int, default=100000)
    parser.add_argument('--diagnostic-samples', type=int, default=20)
    parser.add_argument('--diagnostic-max-disk-bytes', type=int, default=64*1024*1024)
    parser.add_argument('--diagnostic-show-keys', action='store_true', help='Revela chaves das amostras no relatorio; padrao protegido.')
    parser.add_argument('--tables', help='Lista explícita separada por vírgulas; sem SQL livre.')
    parser.add_argument('--exclude', default='', help='Tabelas excluídas, separadas por vírgulas.')
    parser.add_argument('--delta-column')
    parser.add_argument('--delta-from')
    parser.add_argument('--delta-to', help='Fim exclusivo do intervalo temporal.')
    parser.add_argument('--table-filter', action='append', default=[], help='TABELA:COLUNA OPERADOR VALOR; um predicado por opção.')
    parser.add_argument('--rawtochar', choices=['Y', 'N'], default='N', help='Y converte somente RAW(16) para UUID canônico.')
    parser.add_argument('--allow-case-folding', action='store_true', help='Aceita normalização de nomes no MySQL; decisão registrada no assessment.')
    parser.add_argument('--blob-batch-size', type=int, default=50)
    parser.add_argument('--lob-mode', choices=['bounded', 'stream'], help='Definido no assess: stream exige PK NUMBER simples e Connector/Python.')
    parser.add_argument('--lob-chunk-bytes', type=int)
    parser.add_argument('--lob-max-bytes', type=int, help='Limite somado de LOBs por registro; tambem limitado pelo packet.')
    parser.add_argument('--batch-size', type=int, default=500)
    parser.add_argument('--parallel', type=int, default=2, help='Workers globais (1 a 8); entre tabelas ou entre faixas quando habilitadas.')
    parser.add_argument('--segments-per-table', type=int, default=1, help='Experimental: 2..32 faixas por tabela com PK NUMBER inteira simples, sem LOBs; padrao 1.')
    parser.add_argument('--max-connections', type=int, default=10, help='Total de conexoes Oracle+MySQL, incluindo coordenador.')
    parser.add_argument('--max-total-batch-bytes', type=int, default=32 * 1024 * 1024)
    parser.add_argument('--db-call-timeout-ms', type=int, default=60000)
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--resume', action='store_true', help='Retoma usando journal transacional e SCN original.')
    parser.add_argument('--max-batch-bytes', type=int, default=8 * 1024 * 1024)
    parser.add_argument('--profile', action='store_true', help='Scans opcionais de contagem, LOBs e datas no assessment.')
    parser.add_argument('--target-free-bytes', type=int, help='Espaço livre informado pelo operador no host MySQL.')
    parser.add_argument('--offline-confirmed', action='store_true', help='Confirma que as escritas da aplicação foram suspensas.')
    args = parser.parse_args(argv)
    if (args.lob_mode or args.lob_chunk_bytes is not None or args.lob_max_bytes is not None) and args.command not in ('assess', 'compare'):
        parser.error('lob-mode deve ser definido no assess e mantido no plano')
    if args.lob_chunk_bytes is not None and not 4096 <= args.lob_chunk_bytes <= 1024*1024 or args.lob_max_bytes is not None and not 1024 <= args.lob_max_bytes <= 1024**3-65536:
        parser.error('LOB: chunk exige 4096..1048576; max-bytes exige 1024..1073676288')
    if not 1 <= args.segments_per_table <= 32:
        parser.error('segments-per-table exige 1..32')
    if args.inventory_owners and args.command != 'assess':
        parser.error('inventory-owners exige assess; nao amplia o escopo da carga')
    if not 1 <= args.inventory_limit <= 100000:
        parser.error('inventory-limit exige 1..100000')
    if not 1 <= args.diagnostic_max_rows <= 10000000 or not 1 <= args.diagnostic_samples <= 1000 or not 65536 <= args.diagnostic_max_disk_bytes <= 2*1024**3:
        parser.error('Limites do diagnostico fora do intervalo permitido')
    if (args.diagnose_differences or args.diagnostic_show_keys) and args.command != 'validate':
        parser.error('diagnose-differences/diagnostic-show-keys exigem validate')
    if args.diagnostic_show_keys and not args.diagnose_differences:
        parser.error('diagnostic-show-keys exige diagnose-differences')
    if not 1 <= args.batch_size <= 10000:
        parser.error('batch-size deve estar entre 1 e 10000')
    if not 1 <= args.parallel <= 8 or not 2 <= args.max_connections <= 64:
        parser.error('parallel exige 1..8; max-connections exige 2..64')
    if not 2048 <= args.max_total_batch_bytes <= 2 * 1024 ** 3:
        parser.error('max-total-batch-bytes deve estar entre 2048 e 2147483648')
    if not 1000 <= args.db_call_timeout_ms <= 3600000:
        parser.error('db-call-timeout-ms deve estar entre 1000 e 3600000')
    if not 1 <= args.blob_batch_size <= 10000:
        parser.error('blob-batch-size deve estar entre 1 e 10000')
    if args.command not in ('assess', 'compare') and (args.exclude or args.delta_column or args.delta_from or args.delta_to or args.table_filter or args.rawtochar != 'N' or args.allow_case_folding):
        parser.error('Seleção/filtros/UUID são definidos em assess; não podem mudar após o plano.')
    if not 1024 <= args.max_batch_bytes <= 256 * 1024 * 1024:
        parser.error('max-batch-bytes deve estar entre 1024 e 268435456')
    if args.target_free_bytes is not None and args.target_free_bytes < 0:
        parser.error('target-free-bytes não pode ser negativo')
    if args.resume and args.command != 'run':
        parser.error('--resume é usado somente com run')
    work = args.work_dir
    # OS advisory locks are released even if the process crashes. The file may remain.
    if args.dry_run:
        return dispatch(args, parser)
    from workspace_lock import workspace_lock
    try:
        with workspace_lock(work):
            return dispatch(args, parser)
    except MigrationError as exc:
        print('Bloqueado: ' + str(exc), file=sys.stderr)
        return 2


def dispatch(args, parser):
    work = args.work_dir
    try:
        if args.dry_run and args.command in ('assess', 'compare', 'report'):
            print('Assessment somente leitura de origem e destino; nenhum arquivo ou conexão criado em dry-run.')
            return 0
        if args.command == 'report':
            from migration_reports import report_workspace
            report_workspace(work)
        elif args.command in ('assess', 'compare'):
            if not args.owner or not args.tables:
                parser.error('assess/compare exigem --owner e --tables (use * para todas)')
            with connections(**({'backend': 'connector'} if args.lob_mode == 'stream' else {})) as (source, target):
                source.call_timeout = args.db_call_timeout_ms
                from migration_options import select_tables, apply_options
                identifier(args.owner)
                available = [r['table_name'] for r in query(source, 'SELECT table_name FROM all_tables WHERE owner=:owner ORDER BY table_name', {'owner': args.owner})]
                tables = select_tables(available, None if args.tables == '*' else [x.strip() for x in args.tables.split(',')],
                                       [x.strip() for x in args.exclude.split(',') if x.strip()])
                assessment = collect(source, target, args.owner, tables,
                                     args.profile, args.target_free_bytes)
                apply_options(assessment, dict(filters=args.table_filter, delta_column=args.delta_column,
                    delta_from=args.delta_from, delta_to=args.delta_to, raw_to_uuid=args.rawtochar == 'Y', preserve_case=not args.allow_case_folding,
                    lob_mode=args.lob_mode or 'bounded', lob_chunk_bytes=args.lob_chunk_bytes or 65536, lob_max_bytes=args.lob_max_bytes or 256*1024*1024))
                if args.command == 'assess':
                    from object_inventory import collect_inventory, write_inventory
                    owners = [args.owner] + ([x.strip() for x in args.inventory_owners.split(',') if x.strip()] if args.inventory_owners else [])
                    inventory = collect_inventory(source, owners, assessment, args.inventory_limit)
                    write_inventory(work, inventory)
                    assessment['inventory_summary'] = dict(summary=inventory['summary'],
                        collection_complete=inventory['collection_complete'], instance_inventory_complete=False,
                        owners=inventory['owners'], report='inventory.json')
                if args.command == 'compare':
                    from migration_reports import compare_live
                    compare_live(source, target, assessment, work)
            if args.command == 'assess':
                write_json(work / 'assessment.json', assessment)
                from migration_reports import report_workspace
                report_workspace(work, kinds=['assessment'])
        else:
            assessment = read_json(work / 'assessment.json')
            if args.command == 'plan':
                execution_plan = plan(assessment)
                if args.dry_run:
                    print(json.dumps(execution_plan, ensure_ascii=False, indent=2))
                    return 0 if execution_plan['ready'] else 2
                write_json(work / 'plan.json', execution_plan)
                (work / 'plan.md').write_text('# Plano de migração\n\nEstratégia: offline-stream-batches.\n\n'
                    + ('Pronto para revisão operacional.' if execution_plan['ready'] else '\n'.join('- ' + x for x in execution_plan['blockers'])), encoding='utf-8')
                if not execution_plan['ready']:
                    raise MigrationError('Plano bloqueado; consulte plan.md.')
            else:
                execution_plan = read_json(work / 'plan.json')
                require_ready(assessment, execution_plan)
                if args.command == 'generate':
                    ddl = '\n\n'.join(make_ddl(t, assessment['target']['schema']) for t in assessment['source']['tables'])
                    if args.dry_run:
                        print(ddl)
                        return 0
                    folder = work / 'scripts' / '02_schema'
                    folder.mkdir(parents=True, exist_ok=True)
                    (folder / '01_tables.sql').write_text(ddl + '\n', encoding='utf-8')
                    from schema_support import secondary_ddl, foreign_ddl
                    commands = []
                    for generator in (secondary_ddl, foreign_ddl):
                        for table in assessment['source']['tables']:
                            commands.extend(generator(table, assessment['target']['schema']))
                    post = work / 'scripts' / '04_postcheck'
                    post.mkdir(parents=True, exist_ok=True)
                    (post / '01_indexes_foreign_keys.sql').write_text(';\n'.join(commands) + (';\n' if commands else ''), encoding='utf-8')
                elif args.dry_run:
                    print(json.dumps(execution_plan, ensure_ascii=False, indent=2))
                elif args.command == 'run':
                    if not args.offline_confirmed:
                        raise MigrationError('Suspenda escritas e use --offline-confirmed para carga e retomada.')
                    from reliable_migration import execute
                    from lob_streaming import backend_options
                    with connections(**backend_options(assessment)) as (source, target):
                        source.call_timeout = args.db_call_timeout_ms
                        fresh = collect(source, target, assessment['source']['owner'], execution_plan['tables'])
                        from migration_options import apply_options
                        if 'options' in assessment:
                            apply_options(fresh, assessment['options'])
                        execute(args, assessment, execution_plan, source, target, fresh)
                else:
                    from reliable_migration import validate
                    from lob_streaming import backend_options
                    with connections(**backend_options(assessment)) as (source, target):
                        source.call_timeout = args.db_call_timeout_ms
                        validate(args, assessment, execution_plan, source, target)
            if not args.dry_run:
                from migration_reports import report_workspace
                report_workspace(work)
        print('Concluído: ' + args.command)
        return 0
    except MigrationError as exc:
        if args.command == 'assess' and not args.dry_run:
            write_json(work / 'assessment.json', {'status': 'incomplete', 'missing': [str(exc)]})
        print('Bloqueado: ' + str(exc), file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print('Interrompido pelo operador. Preserve plano/journal e use --resume apos conferir o relatorio.', file=sys.stderr)
        return 130
    except Exception as exc:
        if args.command == 'assess' and not args.dry_run:
            write_json(work / 'assessment.json', {'status': 'incomplete', 'error_type': type(exc).__name__,
                       'missing': ['Conferir conectividade, privilégios e versões. Nenhum plano liberado.']})
        from reliable_migration import safe_error
        print('Falha: ' + safe_error(exc)['hint'], file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
