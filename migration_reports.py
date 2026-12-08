"""Local HTML reports and bounded, read-only live schema/row-count comparison."""
import datetime as dt
from html import escape
from pathlib import Path

from migration_core import MigrationError, query, quoted, mysql_type, read_json, write_json
from migration_options import filter_sql


def html_report(title, headers, records, note=''):
    def cell(value):
        if isinstance(value, (list, tuple)):
            value = ', '.join(map(str, value))
        return escape(str(value if value is not None else 'Pendente'))
    head = ''.join('<th>' + cell(x) + '</th>' for x in headers)
    body = ''.join('<tr>' + ''.join('<td>' + cell(x) + '</td>' for x in row) + '</tr>' for row in records)
    return ('<!doctype html><html lang="pt-BR"><meta charset="utf-8"><title>' + cell(title)
            + '</title><style>body{font:16px system-ui;margin:32px;color:#152339;background:#f3f6fa}'
            'table{border-collapse:collapse;background:white;width:100%}td,th{padding:12px;border-bottom:1px solid #d6dfec;text-align:left}'
            'th{background:#1e4679;color:white}p{max-width:1000px;line-height:1.5}</style><h1>' + cell(title)
            + '</h1><p>' + cell(note) + '</p><table><thead><tr>' + head + '</tr></thead><tbody>' + body + '</tbody></table></html>')


def report_workspace(work, kinds=None):
    work = Path(work)
    generated = []
    for kind in kinds or ['assessment', 'plan', 'run', 'validation', 'comparison']:
        path = work / (kind + '.json')
        if not path.exists():
            continue
        data = read_json(path)
        note = 'Relatório local. Resultados devem ser interpretados dentro do escopo declarado.'
        if kind == 'assessment':
            headers = ['Tabela', 'Linhas estimadas', 'Bytes médios/linha', 'Filtro', 'RAW→UUID']
            records = [[t['table_name'], t.get('num_rows'), t.get('avg_row_len'), bool(t.get('filters')),
                        [c['column_name'] for c in t['columns'] if c.get('raw_to_uuid')]]
                       for t in data.get('source', {}).get('tables', [])]
            note = 'Estado do assessment: ' + data.get('status', 'indefinido') + '. Estatísticas/profiling de capacidade cobrem tabelas completas, mesmo quando a carga será filtrada. Não representam duração prevista ou dimensionamento garantido.'
        elif kind == 'plan':
            headers = ['Plano pronto', 'Estratégia', 'Bloqueios', 'Avisos']
            records = [[data['ready'], data['strategy'], data['blockers'], data.get('warnings', [])]]
        elif kind == 'run':
            headers = ['Tabela', 'Fase', 'Linhas confirmadas', 'Blocos', 'Bytes estimados']
            records = [[t['table'], t['phase'], t['digest']['count'], t['chunks'], t['bytes']] for t in data['tables']]
            for table, progress in data.get('progress', {}).items():
                if not any(x['table'] == table for x in data['tables']):
                    records.append([table, 'parcial', progress['rows'], progress['chunks'], progress['bytes']])
            note = 'Execução: ' + data['status'] + '. Journal MySQL é a fonte do checkpoint confirmado; o relatório local pode ficar atrás após uma queda.'
            if data.get('resources'):
                note += ' Workers: ' + str(data['resources']['workers']) + '.'
            if data.get('table_errors'):
                note += ' Falhas nesta tentativa: ' + ', '.join(x['table'] + ' (' + x['error_type'] + ')' for x in data['table_errors']) + '.'
            if data.get('pending_tables'):
                note += ' Ainda nao iniciadas: ' + ', '.join(data['pending_tables']) + '.'
        elif kind == 'validation':
            headers = ['Tabela', 'Aprovada no escopo', 'Conteúdo', 'Estrutura', 'Diagnostico', 'Diferencas/amostras']
            records = [[x['table'], x['pass'], x.get('content_matches'), x.get('schema_matches'),
                        x.get('diagnostic', {}).get('status', 'nao solicitado/necessario'),
                        str(x.get('diagnostic', {}).get('counts', {})) + ' ' + str(x.get('diagnostic', {}).get('samples', []))]
                       for x in data['checks']]
            note = 'Diagnostico limitado por linhas, disco e amostras; incompleto/erro nao significa igualdade. Chaves protegidas por padrao. Nenhum reparo automatico.'
        else:
            headers = ['Tabela', 'Oracle', 'MySQL', 'Linhas Oracle', 'Linhas MySQL', 'Diferenças de colunas']
            records = [[x['table'], True, x['target_exists'], x['source_rows'], x['target_rows'], x['column_differences']] for x in data['tables']]
            note = data['scope_note']
        output = work / (kind + '.html')
        output.write_text(html_report('Migração — ' + kind, headers, records, note), encoding='utf-8')
        generated.append(output)
    if not generated:
        raise MigrationError('Nenhum relatório JSON disponível nesta pasta.')
    return generated


def normalize_type(value):
    value = value.lower()
    return value.replace('datetime(0)', 'datetime')


def compare_live(source, target, assessment, work):
    schema, owner = assessment['target']['schema'], assessment['source']['owner']
    snapshot = query(source, 'SELECT current_scn FROM v$database')[0]['current_scn']
    target.rollback()
    with target.cursor() as cur:
        cur.execute('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
    records = []
    for table in assessment['source']['tables']:
        name = table['table_name']
        clauses, binds = filter_sql(table)
        binds['snapshot'] = snapshot
        sql = f'SELECT COUNT(*) row_count FROM {quoted(owner, "oracle")}.{quoted(name, "oracle")} AS OF SCN :snapshot'
        if clauses:
            sql += ' WHERE ' + ' AND '.join('(' + c + ')' for c in clauses)
        count = query(source, sql, binds)[0]['row_count']
        with target.cursor() as cur:
            cur.execute('SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s AND TABLE_TYPE=%s',
                        (schema, name, 'BASE TABLE'))
            present = cur.fetchone() is not None
            target_count, columns = None, []
            if present:
                cur.execute(f'SELECT COUNT(*) FROM {quoted(schema, "mysql")}.{quoted(name, "mysql")}')
                target_count = cur.fetchone()[0]
                cur.execute('SELECT COLUMN_NAME,COLUMN_TYPE,IS_NULLABLE FROM information_schema.COLUMNS '
                            'WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s ORDER BY ORDINAL_POSITION', (schema, name))
                columns = cur.fetchall()
        expected, differences = [], []
        for col in table['columns']:
            try:
                expected.append((col['column_name'], normalize_type(mysql_type(col)), col['nullable']))
            except MigrationError:
                differences.append(col['column_name'] + ': conversão requer revisão')
        observed = [(n, normalize_type(t), 'Y' if nullable == 'YES' else 'N') for n, t, nullable in columns]
        if expected != observed:
            differences.append('Nomes, ordem, tipos ou nulabilidade divergem do mapeamento suportado.')
        records.append(dict(table=name, target_exists=present, source_rows=count, target_rows=target_count,
                            source_filtered=bool(table.get('filters')), column_differences=differences))
    views_source = [x['view_name'] for x in query(source, 'SELECT view_name FROM all_views WHERE owner=:owner ORDER BY view_name', {'owner': owner})]
    with target.cursor() as cur:
        cur.execute('SELECT TABLE_NAME FROM information_schema.VIEWS WHERE TABLE_SCHEMA=%s ORDER BY TABLE_NAME', (schema,))
        views_target = [x[0] for x in cur.fetchall()]
    target.rollback()
    payload = {'at': dt.datetime.now(dt.timezone.utc).isoformat(), 'snapshot_scn': snapshot,
               'identity': assessment['identity'], 'tables': records,
               'views': {'source_names': views_source, 'target_names': views_target,
                         'note': 'Nomes em comum não comprovam equivalência de definição ou comportamento.'},
               'scope_note': 'Comparação somente leitura de tabelas selecionadas: contagem e colunas. Origem usa filtros/SCN; destino é contado integralmente. Views são inventariadas por nome. Não valida conteúdo, índices, FKs ou lógica da aplicação; use validate após uma carga concluída.'}
    write_json(Path(work) / 'comparison.json', payload)
    report_workspace(work, kinds=['comparison'])
    return payload
