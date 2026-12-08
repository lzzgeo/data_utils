"""Selection/filter policies adapted from the user-supplied migration_tool.py."""
import datetime as dt
import decimal
import re
import uuid
from migration_core import MigrationError, identifier, quoted


def select_tables(available, include=None, exclude=None):
    lookup = {}
    for name in available:
        lookup.setdefault(name.casefold(), []).append(name)
    def resolve(names):
        result = []
        for name in names:
            matches = lookup.get(name.casefold(), [])
            if len(matches) != 1:
                raise MigrationError('Tabela ausente ou nome ambíguo: ' + name)
            if matches[0] not in result:
                result.append(matches[0])
        return result
    selected = resolve(include) if include else list(available)
    removed = set(resolve(exclude or []))
    selected = [x for x in selected if x not in removed]
    if not selected:
        raise MigrationError('Seleção de tabelas vazia; nenhuma carga liberada.')
    return selected


def parse_filter(spec):
    # One predicate per occurrence. No arbitrary WHERE, functions, SQL subqueries or OR.
    match = re.fullmatch(r'\s*([A-Za-z][\w$#]*)\s*:\s*"?([A-Za-z][\w$#]*)"?\s*(>=|<=|<>|!=|=|>|<)\s*(.+?)\s*', spec)
    if not match:
        raise MigrationError('Filtro exige TABELA:COLUNA OPERADOR VALOR; SQL livre não é aceito.')
    table, column, operator, value = match.groups()
    identifier(table)
    identifier(column)
    prefix = re.fullmatch(r"(?:DATE|TIMESTAMP)\s+('(?:[^']|'')*')", value, re.I | re.S)
    if prefix:
        value = prefix[1]
    if value.startswith("'"):
        if not re.fullmatch(r"'(?:[^']|'')*'", value, re.S):
            raise MigrationError('Literal de filtro inválido.')
        value = value[1:-1].replace("''", "'")
    elif not re.fullmatch(r'[+-]?\d+(?:\.\d+)?|\d{4}-\d{2}-\d{2}(?:[T ][\d:.]+)?', value):
        raise MigrationError('Valor de filtro exige número, data ISO ou texto entre aspas simples.')
    return {'table': table, 'column': column, 'op': operator, 'value': value}


def typed_predicate(column, predicate):
    value, kind = str(predicate['value']), column['data_type']
    if kind == 'NUMBER':
        try:
            result = decimal.Decimal(value)
            if not result.is_finite():
                raise decimal.InvalidOperation
        except decimal.InvalidOperation as exc:
            raise MigrationError('Filtro numérico inválido.') from exc
        return dict(predicate, type='number', value=str(result))
    if kind == 'DATE' or kind.startswith('TIMESTAMP') and 'TIME ZONE' not in kind:
        try:
            result = dt.datetime.fromisoformat(value)
            if result.tzinfo is not None:
                raise ValueError('timezone')
        except ValueError as exc:
            raise MigrationError('Filtro temporal exige data/hora ISO sem fuso.') from exc
        return dict(predicate, type='datetime', value=result.isoformat(timespec='microseconds'))
    if kind in ('VARCHAR2', 'NVARCHAR2', 'CHAR', 'NCHAR'):
        return dict(predicate, type='text', value=value)
    raise MigrationError('Tipo de coluna não suportado no filtro: ' + kind)


def apply_options(assessment, options):
    mode = options.get('lob_mode', 'bounded')
    chunk, maximum = options.get('lob_chunk_bytes', 65536), options.get('lob_max_bytes', 256*1024*1024)
    if mode not in ('bounded', 'stream') or not isinstance(chunk, int) or not isinstance(maximum, int) or not 4096 <= chunk <= 1024*1024 or not 1024 <= maximum <= 1024**3-65536:
        raise MigrationError('Politica LOB invalida.')
    tables = assessment['source']['tables']
    by_name = {t['table_name'].casefold(): t for t in tables}
    if len(by_name) != len(tables):
        raise MigrationError('Nomes de tabelas ambíguos quanto a maiúsculas/minúsculas.')
    grouped = {}
    for spec in options.get('filters', []):
        predicate = parse_filter(spec)
        table = by_name.get(predicate.pop('table').casefold())
        if table is None:
            raise MigrationError('Filtro aponta para tabela fora da seleção.')
        grouped.setdefault(table['table_name'], []).append(predicate)
    if bool(options.get('delta_column')) != bool(options.get('delta_from')):
        raise MigrationError('Delta exige --delta-column e --delta-from juntos.')
    if options.get('delta_to') and not options.get('delta_column'):
        raise MigrationError('--delta-to exige coluna e início do delta.')
    for table in tables:
        if mode == 'stream' and any(c['data_type'] in ('BLOB', 'CLOB', 'NCLOB') for c in table['columns']):
            from reliable_migration import resumable_key
            if not resumable_key(table):
                raise MigrationError('LOB streaming exige PK NUMBER simples: ' + table['table_name'])
            table['lob_stream'] = dict(format=1, chunk_bytes=chunk, max_bytes_per_row=maximum,
                                       digest='lob-sha256-v1', transaction='one-complete-row')
        else:
            table.pop('lob_stream', None)
        columns = {c['column_name'].casefold(): c for c in table['columns']}
        if len(columns) != len(table['columns']):
            raise MigrationError('Nomes de colunas ambíguos quanto a maiúsculas/minúsculas.')
        predicates = list(grouped.get(table['table_name'], []))
        if options.get('delta_column'):
            key = options['delta_column']
            # Missing delta column is an error, never a fallback to a full table copy.
            if key.casefold() not in columns:
                raise MigrationError(table['table_name'] + ': coluna de delta ausente.')
            if not (columns[key.casefold()]['data_type'] == 'DATE' or
                    columns[key.casefold()]['data_type'].startswith('TIMESTAMP')):
                raise MigrationError('Delta global exige coluna temporal.')
            predicates.append(dict(column=key, op='>=', value=options['delta_from']))
            if options.get('delta_to'):
                predicates.append(dict(column=key, op='<', value=options['delta_to']))
                try:
                    if dt.datetime.fromisoformat(options['delta_from']) >= dt.datetime.fromisoformat(options['delta_to']):
                        raise ValueError('empty interval')
                except (TypeError, ValueError) as exc:
                    raise MigrationError('Intervalo delta inválido: início deve preceder fim, sem fuso.') from exc
        compiled = []
        for predicate in predicates:
            col = columns.get(predicate['column'].casefold())
            if col is None:
                raise MigrationError(table['table_name'] + ': coluna de filtro ausente.')
            predicate['column'] = col['column_name']
            compiled.append(typed_predicate(col, predicate))
        table['filters'] = compiled
        for col in table['columns']:
            if options.get('raw_to_uuid') and col['data_type'] == 'RAW' and col['data_length'] == 16:
                col['raw_to_uuid'] = True
    assessment['options'] = dict(options)
    return assessment


def filter_sql(table):
    clauses, binds = [], {}
    for i, predicate in enumerate(table.get('filters', [])):
        if predicate['op'] not in ('=', '!=', '<>', '<', '>', '<=', '>='):
            raise MigrationError('Operador de filtro inválido.')
        bind_name = 'filter_' + str(i)
        value = predicate['value']
        if predicate['type'] == 'number':
            value = decimal.Decimal(value)
        elif predicate['type'] == 'datetime':
            value = dt.datetime.fromisoformat(value)
        clauses.append(quoted(predicate['column'], 'oracle') + ' ' + predicate['op'] + ' :' + bind_name)
        binds[bind_name] = value
    return clauses, binds


def transform_row(table, row):
    output = []
    for column, value in zip(table['columns'], row):
        if column.get('raw_to_uuid') and value is not None:
            if not isinstance(value, bytes) or len(value) != 16:
                raise MigrationError('RAW→UUID exige exatamente 16 bytes; valor não foi convertido.')
            value = str(uuid.UUID(bytes=value))
        output.append(value)
    return tuple(output)


def has_lob(table):
    return any(c['data_type'] in ('BLOB', 'CLOB', 'NCLOB') or
               c['data_type'] == 'RAW' and c.get('data_length', 0) > 255 for c in table['columns'])
