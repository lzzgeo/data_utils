import copy
import datetime as dt
import decimal
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch, MagicMock

import migration_core as m
import migration_options as options
import migration_reports as reports
import migration_tool as frontend
import reliable_migration as r
from test_migration import fixture


def with_date():
    a = fixture()
    a['source']['tables'][0]['columns'].append(dict(column_name='UPDATED_AT', data_type='DATE', nullable='Y',
        default_length=0, virtual_column='NO', identity_column='NO'))
    return a


class FeatureTests(unittest.TestCase):
    def test_include_exclude_and_missing_names(self):
        self.assertEqual(options.select_tables(['ITEMS', 'LOGS'], ['items', 'logs'], ['LOGS']), ['ITEMS'])
        for include in [['TYPO'], ['items']]:
            with self.assertRaises(m.MigrationError):
                options.select_tables(['ITEMS', 'items'], include)
        with self.assertRaises(m.MigrationError):
            options.select_tables(['ITEMS'], exclude=['ITEMS'])

    def test_filters_are_binds_combined_with_resume_key(self):
        a = fixture()
        options.apply_options(a, dict(filters=['ITEMS:ID >= 100']))
        table = a['source']['tables'][0]
        sql, binds = r.source_select(table, 'APP', 123, key='ID', last_key='150')
        self.assertIn('"ID" >= :filter_0', sql)
        self.assertIn('"ID" > :last_key', sql)
        self.assertNotIn('100', sql)
        self.assertEqual(binds, dict(snapshot=123, filter_0=decimal.Decimal(100), last_key=decimal.Decimal(150)))

    def test_arbitrary_sql_and_unbalanced_literals_are_rejected(self):
        for spec in ['ITEMS:ID > 1 OR 1=1', 'ITEMS:ID IN (SELECT ID FROM OTHER)',
                     'ITEMS:ID > 1; DROP TABLE X', "ITEMS:NAME = 'x' OR 'x'='x'", 'ITEMS:ID > func()']:
            with self.assertRaises(m.MigrationError):
                options.parse_filter(spec)

    def test_quoted_text_is_a_value_never_sql(self):
        a = fixture()
        col = a['source']['tables'][0]['columns'][0]
        col.update(data_type='VARCHAR2', char_length=100, data_length=400)
        options.apply_options(a, dict(filters=["ITEMS:ID = 'a''b; --literal'"]))
        clauses, binds = options.filter_sql(a['source']['tables'][0])
        self.assertEqual(binds['filter_0'], "a'b; --literal")
        self.assertNotIn('literal', clauses[0])

    def test_delta_half_open_interval_and_absent_column_fail_closed(self):
        a = with_date()
        options.apply_options(a, dict(delta_column='updated_at', delta_from='2026-12-01', delta_to='2026-12-02'))
        clauses, binds = options.filter_sql(a['source']['tables'][0])
        self.assertIn('>=', clauses[0])
        self.assertIn(' < ', clauses[1])
        self.assertEqual(binds['filter_1'], dt.datetime(2026, 12, 2))
        for policy in [dict(delta_column='MISSING', delta_from='2026-12-01'),
                       dict(delta_column='UPDATED_AT', delta_from='2026-12-02', delta_to='2026-12-01'),
                       dict(delta_column='UPDATED_AT'), dict(delta_to='2026-12-01')]:
            with self.assertRaises(m.MigrationError):
                options.apply_options(with_date(), policy)

    def test_uuid_only_raw16_and_short_values_are_not_silently_accepted(self):
        a = fixture()
        table = a['source']['tables'][0]
        table['columns'][0].update(data_type='RAW', data_length=16)
        options.apply_options(a, dict(raw_to_uuid=True))
        self.assertEqual(m.mysql_type(table['columns'][0]), 'CHAR(36)')
        value = bytes.fromhex('00112233445566778899aabbccddeeff')
        self.assertEqual(options.transform_row(table, (value,)), ('00112233-4455-6677-8899-aabbccddeeff',))
        self.assertEqual(options.transform_row(table, (None,)), (None,))
        with self.assertRaises(m.MigrationError):
            options.transform_row(table, (b'\x00',))
        b = fixture()
        b['source']['tables'][0]['columns'][0].update(data_type='RAW', data_length=8)
        options.apply_options(b, dict(raw_to_uuid=True))
        self.assertEqual(m.mysql_type(b['source']['tables'][0]['columns'][0]), 'VARBINARY(8)')

    def test_filter_policy_change_invalidates_plan(self):
        a = fixture()
        options.apply_options(a, dict(filters=['ITEMS:ID > 10']))
        plan = m.plan(a)
        a['options']['filters'] = ['ITEMS:ID > 20']
        with self.assertRaises(m.MigrationError):
            m.require_ready(a, plan)

    def test_html_escapes_values_and_has_no_import_side_effect(self):
        html = reports.html_report('<script>x</script>', ['Tabela'], [['<img src=x onerror=alert(1)>']])
        self.assertNotIn('<script>', html)
        self.assertNotIn('<img', html)
        self.assertIn('&lt;img', html)

    def test_case_preservation_is_a_plan_decision_not_a_global_change(self):
        a = fixture()
        a['options'] = {'preserve_case': True}
        a['target']['lower_case_table_names'] = 1
        self.assertFalse(m.plan(a)['ready'])
        a['options']['preserve_case'] = False
        self.assertTrue(m.plan(a)['ready'])

    def test_live_comparison_only_reads_and_reports_limited_scope(self):
        a = fixture()
        a['identity'] = {'environment': 'lab'}
        target = MagicMock()
        cur = target.cursor.return_value.__enter__.return_value
        cur.fetchone.side_effect = [('ITEMS',), (3,)]
        cur.fetchall.side_effect = [[('ID', 'decimal(38,0)', 'NO')], [('V_ITEMS',)]]
        with tempfile.TemporaryDirectory() as tmp, patch.object(reports, 'query', side_effect=[
                [{'current_scn': 123}], [{'row_count': 3}], [{'view_name': 'V_ITEMS'}]]):
            result = reports.compare_live(MagicMock(), target, a, Path(tmp))
            self.assertEqual(result['tables'][0]['column_differences'], [])
            self.assertTrue((Path(tmp) / 'comparison.html').exists())
            self.assertIn('Não valida conteúdo', result['scope_note'])
        for call in cur.execute.call_args_list:
            self.assertTrue(call.args[0].startswith(('SELECT', 'START TRANSACTION')))

    def test_yaml_password_is_ignored_and_environment_wins(self):
        text = '''oracle:
  host: db.example
  service_name: pdb
mysql:
  host: mysql.example
migration:
  oracle_schema: APP
  mysql_database: lab
credentials:
  oracle_user: yaml_user
  oracle_password: do_not_use
  mysql_admin_password: do_not_use
'''
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'config.yaml'
            path.write_text(text)
            env = {'ORACLE_USER': 'env_user', 'ORACLE_PASSWORD': 'from_environment', 'MYSQL_HOST': 'env_host'}
            frontend.load_config(path, env)
            self.assertEqual(env['ORA_USER'], 'env_user')
            self.assertEqual(env['ORA_PASSWORD'], 'from_environment')
            self.assertEqual(env['MYSQL_HOST'], 'env_host')
            self.assertNotIn('MYSQL_PASSWORD', env)

    def test_yaml_object_construction_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'config.yaml'
            path.write_text('!!python/object/apply:os.system ["never_execute"]')
            with self.assertRaises(m.MigrationError):
                frontend.load_config(path, {})

    def test_frontend_stops_on_first_failed_phase(self):
        config = dict(migration=dict(oracle_schema='APP'))
        with patch.object(frontend, 'load_config', return_value=config), patch.object(frontend, 'migrate', side_effect=[0, 2]) as cli:
            self.assertEqual(frontend.main(['-c', 'not-read.yaml', '--phase', 'all', '--offline-confirmed']), 2)
            self.assertEqual([call.args[0][0] for call in cli.call_args_list], ['assess', 'plan'])

    def test_frontend_dry_run_all_never_calls_engine(self):
        with patch.object(frontend, 'load_config', return_value={}), patch.object(frontend, 'migrate') as cli:
            self.assertEqual(frontend.main(['-c', 'not-read.yaml', '--phase', 'all', '--dry-run']), 0)
            cli.assert_not_called()

    def test_unsafe_legacy_phases_and_parallel_are_explicitly_blocked(self):
        with patch.object(frontend, 'load_config', return_value={}), patch.object(frontend, 'migrate') as cli:
            for parameters in [['--phase', 'apply'], ['--phase', 'migrate', '--parallel', '4']]:
                self.assertEqual(frontend.main(['-c', 'not-read.yaml'] + parameters), 2)
            cli.assert_not_called()

    def test_report_command_is_local_without_connections(self):
        with tempfile.TemporaryDirectory() as tmp:
            m.write_json(Path(tmp) / 'assessment.json', fixture())
            with patch.object(m, 'connections', side_effect=AssertionError('must not connect')):
                self.assertEqual(m.main(['report', '--work-dir', tmp]), 0)
            self.assertIn('Migração', (Path(tmp) / 'assessment.html').read_text(encoding='utf-8'))


if __name__ == '__main__':
    unittest.main()
