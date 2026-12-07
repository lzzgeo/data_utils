"""Capacity estimates and opt-in data profiling; all queries are read-only."""
from migration_core import query, quoted, MigrationError


def capacity_report(source, tables, owner, profile=False, target_free_bytes=None):
    reports = []
    for table in tables:
        item = {'table': table['table_name'], 'estimated_rows': table.get('num_rows'),
                'avg_row_len': table.get('avg_row_len'), 'statistics_at': str(table.get('last_analyzed')),
                'estimated_heap_payload_bytes': None, 'profile': None}
        if item['estimated_rows'] is not None and item['avg_row_len'] is not None:
            item['estimated_heap_payload_bytes'] = item['estimated_rows'] * item['avg_row_len']
        if profile:
            ref = quoted(owner, 'oracle') + '.' + quoted(table['table_name'], 'oracle')
            item['profile'] = {'row_count': query(source, 'SELECT COUNT(*) row_count FROM ' + ref)[0]['row_count'],
                               'lob_max_lengths': {}, 'incompatible_dates': {}}
            for col in table['columns']:
                name, kind = col['column_name'], col['data_type']
                field = quoted(name, 'oracle')
                if kind in ('CLOB', 'NCLOB', 'BLOB'):
                    item['profile']['lob_max_lengths'][name] = query(source,
                        f'SELECT MAX(DBMS_LOB.GETLENGTH({field})) max_length FROM {ref}')[0]['max_length']
                if kind == 'DATE' or kind.startswith('TIMESTAMP') and 'TIME ZONE' not in kind:
                    item['profile']['incompatible_dates'][name] = query(source,
                        f"SELECT COUNT(*) bad_dates FROM {ref} WHERE {field} < TIMESTAMP '1000-01-01 00:00:00'")[0]['bad_dates']
        reports.append(item)
    known = [r['estimated_heap_payload_bytes'] for r in reports]
    total = sum(x for x in known if x is not None)
    return {'tables': reports, 'profiled': profile, 'estimated_heap_payload_bytes': total,
            'estimate_complete': all(x is not None for x in known),
            'planning_budget_bytes': total * 3, 'reported_target_free_bytes': target_free_bytes,
            'space_sufficient_for_estimate': None if target_free_bytes is None else target_free_bytes >= total * 3,
            'limitations': ['3x é margem de planejamento, não dimensionamento garantido.',
                           'Estatísticas podem estar antigas; estimativa de heap não inclui todo o volume LOB/índices/UNDO/binlog.',
                           'Espaço livre é fornecido pelo operador, não medido automaticamente no host MySQL.',
                           'Profiling opcional faz scans; a aplicação deve estar sem escritas.']}
