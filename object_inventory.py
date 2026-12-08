"""Read-only visible-object inventory; never mistaken for an instance-wide census."""
from collections import Counter
import csv
from pathlib import Path

from migration_core import identifier, query, fingerprint, write_json


POLICIES = {
    'VIEW': ('VIEW_CONVERSION', 'Converter SQL e revisar equivalencia funcional.'),
    'MATERIALIZED VIEW': ('MVIEW_DESIGN', 'Definir tabela/view e estrategia de atualizacao.'),
    'SEQUENCE': ('SEQUENCE_MAPPING', 'Definir geracao de chaves e valor inicial.'),
    'TRIGGER': ('TRIGGER_REVIEW', 'Revisar eventos, ordem e semantica transacional.'),
    'PROCEDURE': ('PROCEDURAL_REVIEW', 'Converter e testar codigo procedural.'),
    'FUNCTION': ('PROCEDURAL_REVIEW', 'Converter e testar codigo procedural.'),
    'PACKAGE': ('PACKAGE_REDESIGN', 'Revisar API, estado de sessao e dependencias.'),
    'PACKAGE BODY': ('PACKAGE_REDESIGN', 'Revisar implementacao e testes funcionais.'),
    'TYPE': ('TYPE_REDESIGN', 'Definir representacao alvo para o tipo.'),
    'TYPE BODY': ('TYPE_REDESIGN', 'Revisar implementacao do tipo.'),
    'SYNONYM': ('SYNONYM_MAPPING', 'Revisar referencias e mapeamento de nomes.'),
    'DATABASE LINK': ('DBLINK_REDESIGN', 'Revisar integracao externa; credenciais nao coletadas.'),
    'JOB': ('JOB_REDESIGN', 'Revisar agendamento e ambiente de execucao.'),
    'INDEX': ('INDEX_DEPENDENCY', 'Conferir suporte no plano da tabela selecionada.'),
}


def _visible(connection, sql, owner, limit):
    # Bind the cap; query() fetchall can never allocate an unbounded inventory.
    rows = query(connection, 'SELECT * FROM (' + sql + ') WHERE ROWNUM <= :cap',
                 {'owner': owner, 'cap': limit + 1})
    return rows[:limit], len(rows) > limit


def collect_inventory(source, owners, assessment=None, limit=10000):
    if not 1 <= limit <= 100000:
        raise ValueError('inventory limit: 1..100000')
    owners = sorted(set(identifier(x) for x in owners))
    if not owners:
        raise ValueError('Informe ao menos um owner.')
    selected_owner = (assessment or {}).get('source', {}).get('owner')
    selected = {t['table_name'] for t in (assessment or {}).get('source', {}).get('tables', [])}
    from migration_core import plan
    ready = bool(assessment and plan(assessment)['ready'])
    objects, dependencies, coverage = [], [], []
    specs = [
        ('objects', "SELECT owner,object_name,object_type,status FROM all_objects WHERE owner=:owner AND subobject_name IS NULL ORDER BY object_type,object_name"),
        ('dependencies', "SELECT owner,name,type,referenced_owner,referenced_name,referenced_type FROM all_dependencies WHERE owner=:owner ORDER BY name,type,referenced_owner,referenced_name,referenced_type"),
        ('grants', "SELECT table_schema owner,table_name object_name,privilege FROM all_tab_privs WHERE table_schema=:owner ORDER BY table_name,privilege"),
        ('jobs', "SELECT owner,job_name object_name FROM all_scheduler_jobs WHERE owner=:owner ORDER BY job_name"),
    ]
    for owner in owners:
        for category, sql in specs:
            try:
                rows, truncated = _visible(source, sql, owner, limit)
            except Exception as exc:
                # No raw driver message: it can contain connection or data details.
                coverage.append(dict(owner=owner, category=category, state='unavailable',
                                     error_type=type(exc).__name__, count=None))
                continue
            coverage.append(dict(owner=owner, category=category,
                                 state='truncated' if truncated else 'visible_scope_only', count=len(rows)))
            if category == 'dependencies':
                dependencies.extend(rows)
                continue
            for row in rows:
                kind = row.get('object_type', 'GRANT' if category == 'grants' else 'JOB')
                name = row['object_name']
                status = 'review_required'
                code, action = POLICIES.get(kind, ('UNSUPPORTED_OBJECT', 'Objeto fora do conversor atual; definir tratamento.'))
                if kind == 'TABLE':
                    in_load = owner == selected_owner and name in selected
                    status = 'supported' if in_load and ready else 'review_required' if in_load else 'out_of_scope'
                    code = 'SELECTED_TABLE' if in_load else 'UNSELECTED_TABLE'
                    action = 'Subconjunto de DDL/dados aprovado no plano; requer homologacao.' if status == 'supported' else 'Consultar bloqueios do plano.' if in_load else 'Nao selecionada para carga.'
                if row.get('status') == 'INVALID':
                    status, code, action = 'blocked', 'INVALID_SOURCE_OBJECT', 'Corrigir objeto invalido e revisar dependencias.'
                if category == 'grants':
                    status, code, action = 'review_required', 'GRANT_REVIEW', 'Revisar privilegio ' + str(row['privilege']) + '; usuarios/grantees nao coletados.'
                item = dict(owner=owner, name=name, object_type=kind, source_status=row.get('status'),
                            status=status, action_code=code, action=action)
                if category == 'grants':
                    item['privilege'] = row['privilege']
                item['id'] = fingerprint([owner, name, kind, row.get('privilege')])[:24]
                objects.append(item)
    # ALL_OBJECTS and ALL_SCHEDULER_JOBS may both expose JOB; grants may repeat by grantee.
    unique = {}
    for item in objects:
        if unique.get(item['id'], {}).get('status') != 'blocked':
            unique[item['id']] = item
    objects = list(unique.values())
    return dict(format=1, owners=owners, objects=objects, dependencies=dependencies, coverage=coverage,
                summary=dict(Counter(x['status'] for x in objects)),
                collection_complete=all(x['state'] != 'unavailable' and x['state'] != 'truncated' for x in coverage),
                instance_inventory_complete=False,
                scope='Objetos visiveis em ALL_* para os owners selecionados; nao comprova inventario integral da instancia.',
                notes=['Sem definicoes de codigo, senhas, strings de conexao, destinos de links ou usuarios de grants.',
                       'Inventario nao amplia a carga: somente um owner e tabelas selecionadas continuam executaveis.',
                       'Nao visivel nao significa inexistente. Jobs legados DBMS_JOB, grants de colunas/roles e objetos PUBLIC nao sao inventariados.'])


def write_inventory(work, data):
    from migration_reports import html_report
    work = Path(work)
    write_json(work / 'inventory.json', data)
    headers = ['Owner', 'Objeto', 'Tipo', 'Situacao', 'Codigo', 'Acao']
    records = [[x['owner'], x['name'], x['object_type'], x['status'], x['action_code'], x['action']] for x in data['objects']]
    note = data['scope'] + ' Coleta completa nas consultas tentadas: ' + str(data['collection_complete']) + '. Veja coverage/notes no JSON.'
    (work / 'inventory.html').write_text(html_report('Inventario e acoes de conversao', headers, records, note), encoding='utf-8')
    def safe(value):
        text = str(value)
        return "'" + text if text.lstrip()[:1] in ('=', '+', '-', '@') or text[:1] in ('\t', '\r', '\n') else text
    with (work / 'inventory.csv').open('w', encoding='utf-8-sig', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(headers)
        writer.writerows([[safe(v) for v in row] for row in records])
