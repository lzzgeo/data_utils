"""Explicitly supported schema conversions; expressions are never executed."""
import re
from migration_core import MigrationError, quoted, mysql_type


def pk_indexes(table):
    return {(c.get('index_owner'), c.get('index_name')) for c in table['constraints']
            if c['constraint_type'] in ('P', 'U') and c.get('index_name')}


def default_sql(column):
    if not column.get('default_length'):
        return ''
    value = (column.get('data_default') or '').strip()
    kind = mysql_type(column)
    if kind in ('LONGTEXT', 'LONGBLOB'):
        raise MigrationError('Default LOB/texto amplo requer revisão: ' + column['column_name'])
    if value.upper() == 'NULL' and column['nullable'] == 'Y':
        return ' DEFAULT NULL'
    if kind.startswith('DECIMAL') and re.fullmatch(r'[+-]?\d+(?:\.\d+)?', value):
        return ' DEFAULT ' + value
    if kind.startswith('VARCHAR') and re.fullmatch(r"'(?:[^']|'')*'", value, re.S):
        # Oracle does not interpret backslashes as escapes in SQL string literals.
        return ' DEFAULT ' + value.replace('\\', '\\\\')
    raise MigrationError('Default exige conversão manual: ' + column['column_name'])


def schema_blockers(assessment):
    blockers = []
    tables = assessment['source']['tables']
    selected = {t['table_name']: t for t in tables}
    for table in tables:
        name = table['table_name']
        columns = {c['column_name']: c for c in table['columns']}
        keys = [c['columns'] for c in table['constraints'] if c['constraint_type'] in ('P', 'U') and 'columns' in c]
        keys += [[x['column_name'] for x in i.get('columns', [])] for i in table['indexes']]
        for key in keys:
            try:
                size = 0
                for column_name in key:
                    col = columns[column_name]
                    kind = mysql_type(col)
                    if kind in ('LONGTEXT', 'LONGBLOB'):
                        raise MigrationError('Chave/indexação LOB ou texto longo exige revisão.')
                    size += (36 if col.get('raw_to_uuid') else int(col.get('char_length') or 0)) * 4 if kind.startswith(('VARCHAR', 'CHAR')) else int(col.get('data_length') or 32)
                page_size = int(assessment['target'].get('page_size', 16384))
                if size > min(3072, page_size * 3 // 16):
                    raise MigrationError('Chave excede orçamento conservador de bytes InnoDB.')
            except (KeyError, MigrationError) as exc:
                blockers.append(name + ': ' + str(exc))
        # Budget applies to the whole MySQL logical row, not each VARCHAR separately.
        logical_size = sum((int(c.get('char_length') or 0) * 4
                            if c['data_type'] in ('VARCHAR2', 'NVARCHAR2', 'CHAR', 'NCHAR')
                            and int(c.get('char_length') or 0) <= 1000 else 32) for c in table['columns'])
        if logical_size > 60000:
            blockers.append(name + ': largura estimada da linha requer mapeamento revisado.')
        for col in table['columns']:
            try:
                default_sql(col)
            except MigrationError as exc:
                blockers.append(name + ': ' + str(exc))
        for index in table['indexes']:
            if not index.get('columns'):
                blockers.append(name + ': colunas de índice ausentes: ' + index['index_name'])
            if any(c.get('descend') != 'ASC' for c in index.get('columns', [])):
                blockers.append(name + ': índice descendente requer revisão semântica.')
        for c in table['constraints']:
            if c.get('deferrable', 'NOT DEFERRABLE') != 'NOT DEFERRABLE':
                blockers.append(name + ': constraint deferrable requer revisão.')
            if c['constraint_type'] == 'R':
                parent = selected.get(c.get('referenced_table'))
                if c.get('r_owner') != assessment['source']['owner'] or parent is None:
                    blockers.append(name + ': FK fora do conjunto selecionado.')
                elif len(c.get('columns', [])) != len(c.get('referenced_columns', [])) or not c.get('columns'):
                    blockers.append(name + ': metadados de FK incompletos.')
                else:
                    parent_cols = {x['column_name']: x for x in parent['columns']}
                    for child, referenced in zip(c['columns'], c['referenced_columns']):
                        try:
                            if mysql_type(columns[child]) != mysql_type(parent_cols[referenced]):
                                blockers.append(name + ': tipos incompatíveis na FK ' + c['constraint_name'])
                        except (KeyError, MigrationError):
                            blockers.append(name + ': tipo não suportado na FK.')
    return blockers


def secondary_ddl(table, schema):
    ref = quoted(schema, 'mysql') + '.' + quoted(table['table_name'], 'mysql')
    commands = []
    for c in table['constraints']:
        if c['constraint_type'] == 'U':
            commands.append(f'ALTER TABLE {ref} ADD CONSTRAINT {quoted(c["constraint_name"], "mysql")} UNIQUE ('
                            + ','.join(quoted(x, 'mysql') for x in c['columns']) + ')')
    backing = pk_indexes(table)
    for i in table['indexes']:
        if (i.get('owner'), i['index_name']) in backing:
            continue
        commands.append(f'ALTER TABLE {ref} ADD ' + ('UNIQUE ' if i['uniqueness'] == 'UNIQUE' else '')
                        + f'INDEX {quoted(i["index_name"], "mysql")} ('
                        + ','.join(quoted(x['column_name'], 'mysql') for x in i['columns']) + ')')
    return commands


def foreign_ddl(table, schema):
    ref = quoted(schema, 'mysql') + '.' + quoted(table['table_name'], 'mysql')
    commands = []
    for c in table['constraints']:
        if c['constraint_type'] != 'R':
            continue
        rule = {'NO ACTION': 'RESTRICT', 'CASCADE': 'CASCADE', 'SET NULL': 'SET NULL'}.get(c['delete_rule'])
        if rule is None:
            raise MigrationError('Regra de FK não suportada.')
        commands.append(f'ALTER TABLE {ref} ADD CONSTRAINT {quoted(c["constraint_name"], "mysql")} FOREIGN KEY ('
                        + ','.join(quoted(x, 'mysql') for x in c['columns']) + ') REFERENCES '
                        + quoted(schema, 'mysql') + '.' + quoted(c['referenced_table'], 'mysql') + ' ('
                        + ','.join(quoted(x, 'mysql') for x in c['referenced_columns']) + ') ON DELETE ' + rule)
    return commands
