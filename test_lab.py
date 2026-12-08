import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch, MagicMock

import lab
import migration_core as core


class LabTests(unittest.TestCase):
    def test_connected_doctor_profiles_support_without_writing(self):
        from test_migration import fixture
        assessment = fixture()
        assessment['target']['lower_case_table_names'] = 0
        cfg = {'migration': {'oracle_schema': 'APP'}, 'lab': {'tables': ['ITEMS']}}
        source, target = MagicMock(), MagicMock()
        context = MagicMock()
        context.__enter__.return_value = (source, target)
        with tempfile.TemporaryDirectory() as tmp:
            ca = Path(tmp) / 'ca.pem'
            ca.write_text('fixture-only')
            env = dict(ORA_DSN='unused', ORA_USER='lab', ORA_PASSWORD='not-in-report', MYSQL_HOST='unused',
                       MYSQL_DATABASE='migrator_lab', MYSQL_USER='lab', MYSQL_PASSWORD='not-in-report', MYSQL_SSL_CA=str(ca))
            with patch.dict(os.environ, env, clear=True), patch.object(lab, 'runtime_checks', return_value=[]), \
                    patch.object(lab, 'load_config', return_value=cfg), patch.object(core, 'connections', return_value=context), \
                    patch.object(core, 'collect', return_value=assessment), \
                    patch.object(core, 'query', side_effect=[[{'current_scn': 123}], [{'checked_rows': 1}]]), \
                    patch('reliable_migration.environment_identity', return_value={'lab': True}):
                report = lab.doctor('unused', connect=True)
        self.assertTrue(report['pass'])
        self.assertTrue(report['connection_tested'])
        self.assertFalse(report['database_writes_tested'])
        target.commit.assert_not_called()
        self.assertNotIn('not-in-report', json.dumps(report))

    def test_offline_doctor_does_not_connect(self):
        with patch.object(lab, 'runtime_checks', return_value=[dict(name='runtime', pass_=True)]), \
                patch.object(core, 'connections', side_effect=AssertionError('must not connect')):
            report = lab.doctor()
        self.assertTrue(report['pass'])
        self.assertFalse(report['connection_tested'])
        self.assertEqual(report['scope'], 'runtime_only')

    def test_missing_configuration_values_are_named_without_values(self):
        with patch.dict(os.environ, {}, clear=True), \
                patch.object(lab, 'load_config', return_value={'migration': {'oracle_schema': 'LAB'}}), \
                patch.object(lab, 'runtime_checks', return_value=[]):
            report = lab.doctor('not-read.yaml')
        self.assertFalse(report['pass'])
        missing = [x['name'] for x in report['checks'] if not x['pass_']]
        self.assertIn('ORA_PASSWORD', missing)
        self.assertNotIn('password', json.dumps(report).lower().replace('ora_password', '').replace('mysql_password', ''))

    def test_live_run_requires_explicit_confirmation(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(lab, 'run_tests') as tests:
            self.assertEqual(lab.main(['integration', '--output', tmp]), 2)
            tests.assert_not_called()
            self.assertFalse(core.read_json(Path(tmp) / 'failure.json')['pass'])

    def test_live_run_rejects_non_lab_database(self):
        with tempfile.TemporaryDirectory() as tmp, \
                patch.dict(os.environ, {'MYSQL_DATABASE': 'production'}, clear=True), \
                patch.object(lab, 'load_config', return_value={}), patch.object(lab, 'run_tests') as tests:
            self.assertEqual(lab.main(['integration', '--config', 'unused', '--confirm-lab', '--output', tmp]), 2)
            tests.assert_not_called()

    def test_live_run_preserves_work_directory_and_uses_configured_tables(self):
        cfg = {'migration': {'oracle_schema': 'LAB'}, 'lab': {'tables': ['PARENT', 'CHILD']}, 'options': {'raw_to_char': True}}
        with tempfile.TemporaryDirectory() as tmp, \
                patch.dict(os.environ, {'MYSQL_DATABASE': 'migrator_lab_001'}, clear=True), \
                patch.object(lab, 'load_config', return_value=cfg), \
                patch.object(lab, 'run_tests', return_value={'pass_': True}) as tests:
            self.assertEqual(lab.main(['integration', '--config', 'unused', '--confirm-lab', '--output', tmp]), 0)
            self.assertEqual(os.environ['MIGRATOR_LAB_TABLES'], 'PARENT,CHILD')
            self.assertEqual(os.environ['MIGRATOR_LAB_WORK_DIR'], str(Path(tmp) / 'migration'))
            self.assertEqual(os.environ['MIGRATOR_LAB_RAW_UUID'], '1')
            self.assertTrue(tests.call_args.kwargs['live'])

    def test_selftest_never_imports_live_suite(self):
        tiny = unittest.TestSuite([unittest.FunctionTestCase(lambda: None)])
        with tempfile.TemporaryDirectory() as tmp, \
                patch.dict(os.environ, {'MIGRATOR_LAB': 'I_ACCEPT_LAB_WRITES'}), \
                patch.object(unittest.defaultTestLoader, 'loadTestsFromNames', return_value=tiny) as loader:
            report = lab.run_tests(tmp)
            self.assertNotIn('test_integration', loader.call_args.args[0])
            self.assertEqual(os.environ['MIGRATOR_LAB'], 'I_ACCEPT_LAB_WRITES')
            self.assertTrue(report['pass_'])
            self.assertFalse(report['real_database_integration_passed'])

    def test_connected_doctor_requires_config(self):
        with patch.object(lab, 'runtime_checks', return_value=[]):
            with self.assertRaises(core.MigrationError):
                lab.doctor(connect=True)

    def test_mysql_plaintext_fallback_is_rejected(self):
        # Uses installed driver APIs but all network calls are replaced.
        import oracledb, pymysql
        source, target = MagicMock(), MagicMock()
        target.cursor.return_value.__enter__.return_value.fetchone.return_value = ('Ssl_cipher', '')
        env = dict(ORA_USER='x', ORA_PASSWORD='secret', ORA_DSN='dsn', MYSQL_HOST='host',
                   MYSQL_USER='x', MYSQL_PASSWORD='secret', MYSQL_DATABASE='migrator_lab', MYSQL_SSL_CA='file')
        with patch.dict(os.environ, env), patch.object(oracledb, 'connect', return_value=source), \
                patch.object(pymysql, 'connect', return_value=target):
            with self.assertRaisesRegex(core.MigrationError, 'TLS'):
                with core.connections():
                    self.fail('must not yield a plaintext connection')
        source.close.assert_called_once()
        target.close.assert_called_once()


if __name__ == '__main__':
    unittest.main()
