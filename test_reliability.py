"""State-machine tests use real SQLite transactions behind a MySQL-shaped adapter.
They are not a substitute for tests against MySQL/Oracle engines.
"""
import copy
import decimal
import json
import re
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch, MagicMock
from types import SimpleNamespace

import migration_core as m
import reliable_migration as r
import schema_support as s
from assessment_support import capacity_report
from test_migration import fixture


class Cursor:
    def __init__(self, target):
        self.target = target
        self.cursor = target.connection.cursor()

    def execute(self, sql, params=()):
        if sql.startswith('SELECT GET_LOCK') or sql.startswith('SELECT RELEASE_LOCK'):
            sql, params = 'SELECT 1', ()
        if sql == 'SELECT @@max_allowed_packet':
            sql = 'SELECT 16777216'
        sql = sql.replace('`app`.', '').replace('%s', '?')
        sql = re.sub(r'ON DUPLICATE KEY UPDATE payload=VALUES\(payload\)',
                     'ON CONFLICT(entry_name) DO UPDATE SET payload=excluded.payload', sql)
        sql = re.sub(r' ENGINE=InnoDB.*$', '', sql, flags=re.S)
        return self.cursor.execute(sql, params)

    def executemany(self, sql, batch):
        return self.cursor.executemany(sql.replace('`app`.', '').replace('%s', '?'),
                                      [tuple(str(v) if isinstance(v, decimal.Decimal) else v for v in row) for row in batch])

    def fetchone(self):
        return self.cursor.fetchone()

    def close(self):
        self.cursor.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


class Target:
    def __init__(self):
        self.connection = sqlite3.connect(':memory:')
        self.fail_before_commit = False
        self.fail_after_commit = False

    def cursor(self):
        return Cursor(self)

    def commit(self):
        if self.fail_before_commit:
            self.fail_before_commit = False
            raise ConnectionError('before commit')
        self.connection.commit()
        if self.fail_after_commit:
            self.fail_after_commit = False
            raise ConnectionError('commit reply lost')

    def rollback(self):
        self.connection.rollback()


class SourceReader:
    def __init__(self, source):
        self.source = source
        self.position = 0

    def execute(self, sql, binds):
        self.source.binds = binds
        self.source.sql = sql
        self.values = [row for row in self.source.values
                       if 'last_key' not in binds or row[0] > binds['last_key']]

    def fetchone(self):
        if self.source.fail_at == self.position:
            raise ConnectionError('source disconnected')
        if self.position == len(self.values):
            return None
        value = self.values[self.position]
        self.position += 1
        return value

    def close(self):
        pass


class Source:
    def __init__(self, fail_at=None):
        self.values = [(decimal.Decimal(i),) for i in range(1, 8)]
        self.fail_at = fail_at

    def cursor(self):
        return SourceReader(self)


def digest(target, table, schema, limit):
    result = m.Digest()
    for row in target.connection.execute('SELECT ID FROM ITEMS'):
        result.add(row)
    return result.report()


class ReliableTests(unittest.TestCase):
    def setUp(self):
        self.target = Target()
        self.journal = r.Journal(self.target, 'app', 'JOURNAL')
        self.journal.create()
        self.target.commit()
        self.table = fixture()['source']['tables'][0]
        self.table['primary_key'] = ['ID']
        self.patches = [patch.object(r, 'target_digest', side_effect=digest),
                        patch.object(r, 'ddl_hash', return_value='same-ddl'),
                        patch.object(r, 'table_exists', return_value=False),
                        patch.object(r, 'make_ddl', return_value='CREATE TABLE ITEMS (ID INTEGER PRIMARY KEY)')]
        for p in self.patches:
            p.start()
            self.addCleanup(p.stop)
        self.addCleanup(self.target.connection.close)

    def copy(self, source, event=lambda *a, **kw: None):
        return r.copy_table(source, self.target, self.journal, self.table, 'APP', 'app', 12345, 2, 4096, event)

    def test_source_disconnect_resumes_at_durable_key_same_scn_no_duplicates(self):
        # The generator has already yielded/committed one chunk when this read fails.
        with self.assertRaises(ConnectionError):
            self.copy(Source(fail_at=4))
        state = self.journal.get('table:ITEMS')
        self.assertEqual(state['digest']['count'], 2)
        self.assertEqual(self.target.connection.execute('SELECT COUNT(*) FROM ITEMS').fetchone()[0], 2)
        fresh_source = Source()
        state = self.copy(fresh_source)
        self.assertEqual(state['digest']['count'], 7)
        self.assertEqual(fresh_source.binds, {'snapshot': 12345, 'last_key': decimal.Decimal(2)})
        self.assertIn('AS OF SCN :snapshot', fresh_source.sql)
        self.assertEqual(self.target.connection.execute('SELECT COUNT(DISTINCT ID) FROM ITEMS').fetchone()[0], 7)

    def test_unknown_commit_outcome_reconciles_destination_journal(self):
        def interrupt(kind, table, **fields):
            if kind == 'chunk_committed':
                self.target.fail_after_commit = True
        with self.assertRaises(ConnectionError):
            self.copy(Source(), interrupt)
        # The second chunk committed, although the client did not receive success.
        state = self.journal.get('table:ITEMS')
        self.assertEqual(state['digest']['count'], 4)
        self.copy(Source())
        self.assertEqual(self.target.connection.execute('SELECT COUNT(*) FROM ITEMS').fetchone()[0], 7)

    def test_checkpoint_failure_before_commit_rolls_back_rows_too(self):
        def interrupt(kind, table, **fields):
            if kind == 'chunk_committed':
                self.target.fail_before_commit = True
        with self.assertRaises(ConnectionError):
            self.copy(Source(), interrupt)
        state = self.journal.get('table:ITEMS')
        self.assertEqual(state['digest']['count'], 2)
        self.assertEqual(self.target.connection.execute('SELECT COUNT(*) FROM ITEMS').fetchone()[0], 2)
        self.copy(Source())
        self.assertEqual(self.target.connection.execute('SELECT COUNT(*) FROM ITEMS').fetchone()[0], 7)

    def test_target_tampering_blocks_resume_before_inserting(self):
        self.copy(Source())
        self.target.connection.execute('DELETE FROM ITEMS WHERE ID=1')
        self.target.commit()
        with self.assertRaises(m.MigrationError):
            self.copy(Source())
        self.assertEqual(self.target.connection.execute('SELECT COUNT(*) FROM ITEMS').fetchone()[0], 6)

    def test_no_numeric_key_rolls_back_whole_table_on_failure(self):
        self.table['primary_key'] = []
        with self.assertRaises(ConnectionError):
            self.copy(Source(fail_at=4))
        self.assertEqual(self.target.connection.execute('SELECT COUNT(*) FROM ITEMS').fetchone()[0], 0)
        self.copy(Source())
        self.assertEqual(self.target.connection.execute('SELECT COUNT(*) FROM ITEMS').fetchone()[0], 7)

    def test_operator_interrupt_rolls_back_uncommitted_rows(self):
        # An interrupt can arrive after the INSERT but before journal/COMMIT.
        original_put = self.journal.put
        def interrupt(name, state):
            if name == 'table:ITEMS' and state.get('digest', {}).get('count') == 2:
                raise KeyboardInterrupt()
            return original_put(name, state)
        with patch.object(self.journal, 'put', side_effect=interrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.copy(Source())
        self.assertEqual(self.target.connection.execute('SELECT COUNT(*) FROM ITEMS').fetchone()[0], 0)
        self.assertEqual(self.journal.get('table:ITEMS')['digest']['count'], 0)
        self.copy(Source())
        self.assertEqual(self.target.connection.execute('SELECT COUNT(*) FROM ITEMS').fetchone()[0], 7)

    def test_duplicate_key_is_not_ignored_or_counted_as_success(self):
        import sqlite3
        source = Source()
        source.values = [(decimal.Decimal(1),), (decimal.Decimal(1),)]
        with self.assertRaises(sqlite3.IntegrityError):
            self.copy(source)
        self.assertEqual(self.target.connection.execute('SELECT COUNT(*) FROM ITEMS').fetchone()[0], 0)
        self.assertEqual(self.journal.get('table:ITEMS')['digest']['count'], 0)

    def test_creating_with_ambiguous_ddl_never_blindly_retries(self):
        self.journal.put('table:ITEMS', {'phase': 'creating'})
        self.target.commit()
        with self.assertRaisesRegex(m.MigrationError, 'DDL'):
            self.copy(Source())

    def test_orchestrator_failure_resume_and_validation_reports(self):
        assessment = fixture()
        assessment['source']['tables'] = [self.table]
        assessment['identity'] = {'oracle': {'dbid': 1}, 'mysql': {'server_uuid': 'lab'}}
        execution_plan = m.plan(assessment)
        with tempfile.TemporaryDirectory() as tmp:
            args = SimpleNamespace(work_dir=Path(tmp), resume=False, batch_size=2, max_batch_bytes=4096)
            with patch.object(r, 'query', return_value=[{'current_scn': 98765}]):
                with self.assertRaises(ConnectionError):
                    r.execute(args, assessment, execution_plan, Source(fail_at=4), self.target, assessment)
                report = m.read_json(Path(tmp) / 'run.json')
                self.assertEqual(report['status'], 'failed')
                self.assertEqual(report['phase'], 'data')
                args.resume = True
                result = r.execute(args, assessment, execution_plan, Source(), self.target, assessment)
            self.assertEqual(result['status'], 'succeeded')
            self.assertEqual(result['snapshot_scn'], 98765)
            self.assertEqual(result['tables'][0]['digest']['count'], 7)
            self.assertTrue((Path(tmp) / 'events.jsonl').exists())
            self.assertIn('Recuperação', (Path(tmp) / 'run_report.md').read_text(encoding='utf-8'))
            with patch.object(r, 'environment_identity', return_value=assessment['identity']):
                r.validate(args, assessment, execution_plan, Source(), self.target)
            self.assertTrue(m.read_json(Path(tmp) / 'validation.json')['pass'])

    def test_validation_rejects_different_server_before_reading_data(self):
        with tempfile.TemporaryDirectory() as tmp:
            assessment = fixture()
            assessment['identity'] = {'server': 'one'}
            p = m.plan(assessment)
            m.write_json(Path(tmp) / 'run.json', dict(format=2, status='succeeded', plan_hash=m.fingerprint(p), identity={'server': 'one'}))
            with patch.object(r, 'environment_identity', return_value={'server': 'two'}):
                with self.assertRaisesRegex(m.MigrationError, 'outro ambiente'):
                    r.validate(SimpleNamespace(work_dir=Path(tmp)), assessment, p, Source(), self.target)

    def test_schema_operation_with_uncertain_ddl_blocks_reexecution(self):
        sql = 'ALTER TABLE ITEMS ADD CONSTRAINT UK_X UNIQUE (ID)'
        self.journal.put('ddl:' + m.fingerprint(sql), {'phase': 'applying'})
        self.target.commit()
        with self.assertRaisesRegex(m.MigrationError, 'DDL'):
            r.apply_schema(self.target, self.journal, self.table, 'app', sql, lambda *a, **kw: None)

    def test_uuid_conversion_is_applied_to_insert_and_expected_digest(self):
        self.table['columns'].append(dict(column_name='UID', data_type='RAW', data_length=16, raw_to_uuid=True))
        source = Source()
        source.values = [(decimal.Decimal(i), bytes.fromhex('00112233445566778899aabbccddeeff')) for i in range(1, 4)]
        def full_digest(target, table, schema, limit):
            value = m.Digest()
            for row in target.connection.execute('SELECT ID,UID FROM ITEMS'):
                value.add(row)
            return value.report()
        with patch.object(r, 'make_ddl', return_value='CREATE TABLE ITEMS (ID INTEGER PRIMARY KEY, UID TEXT)'), \
                patch.object(r, 'target_digest', side_effect=full_digest):
            state = self.copy(source)
        self.assertEqual(state['digest']['count'], 3)
        self.assertEqual(self.target.connection.execute('SELECT UID FROM ITEMS WHERE ID=1').fetchone()[0],
                         '00112233-4455-6677-8899-aabbccddeeff')


class PlannerTests(unittest.TestCase):
    def test_advisory_lock_is_released_after_error(self):
        target = MagicMock()
        cur = target.cursor.return_value.__enter__.return_value
        cur.fetchone.return_value = (1,)
        with self.assertRaises(RuntimeError):
            with r.destination_lock(target, 'app'):
                raise RuntimeError('simulated')
        self.assertIn('RELEASE_LOCK', cur.execute.call_args_list[-1].args[0])

    def test_workspace_lock_blocks_second_writer_and_releases(self):
        from workspace_lock import workspace_lock
        with tempfile.TemporaryDirectory() as tmp:
            with workspace_lock(Path(tmp)):
                with self.assertRaises(m.MigrationError):
                    with workspace_lock(Path(tmp)):
                        pass
            with workspace_lock(Path(tmp)):
                pass

    def test_snapshot_error_is_actionable_without_raw_message(self):
        detail = SimpleNamespace(code=1555)
        value = r.safe_error(Exception(detail, 'secret payload'))
        self.assertEqual(value['vendor_code'], 1555)
        self.assertIn('Snapshot', value['hint'])
        self.assertNotIn('secret', json.dumps(value))

    def test_endpoint_change_is_blocked_even_with_same_schema_and_version(self):
        a = fixture()
        a['identity'] = {'oracle': {'dbid': 1, 'con_id': '3'}, 'mysql': {'server_uuid': 'one'}}
        b = copy.deepcopy(a)
        b['identity']['mysql']['server_uuid'] = 'two'
        with self.assertRaises(m.MigrationError):
            r.check_binding(a, b)

    def test_stats_change_does_not_masquerade_as_schema_change(self):
        a = fixture()
        a['identity'] = {'oracle': {'dbid': 1}, 'mysql': {'server_uuid': 'one'}}
        b = copy.deepcopy(a)
        b['source']['tables'][0]['num_rows'] = 1000
        r.check_binding(a, b)
        b['source']['tables'][0]['columns'][0]['nullable'] = 'Y'
        with self.assertRaises(m.MigrationError):
            r.check_binding(a, b)

    def test_pk_index_name_can_differ_from_constraint(self):
        a = fixture()
        t = a['source']['tables'][0]
        t['primary_key'] = ['ID']
        t['constraints'] = [dict(constraint_name='PK_ITEMS', constraint_type='P', status='ENABLED', validated='VALIDATED',
                                 index_owner='APP', index_name='IX_BACKING', columns=['ID'])]
        t['indexes'] = [dict(owner='APP', index_name='IX_BACKING', index_type='NORMAL', uniqueness='UNIQUE',
                            columns=[dict(column_name='ID', descend='ASC')])]
        self.assertTrue(m.plan(a)['ready'])
        self.assertEqual(s.secondary_ddl(t, 'app'), [])

    def test_simple_defaults_are_converted_without_executing_expressions(self):
        c = fixture()['source']['tables'][0]['columns'][0]
        c.update(default_length=2, data_default='42')
        self.assertEqual(s.default_sql(c), ' DEFAULT 42')
        c['data_default'] = 'malicious_function()'
        with self.assertRaises(m.MigrationError):
            s.default_sql(c)

    def test_unique_index_and_foreign_keys_are_staged_after_data(self):
        a = fixture()
        t = a['source']['tables'][0]
        t['constraints'] = [dict(constraint_type='U', constraint_name='UK_ID', columns=['ID'])]
        self.assertIn('UNIQUE', s.secondary_ddl(t, 'app')[0])
        t['constraints'] = [dict(constraint_type='R', constraint_name='FK_PARENT', columns=['ID'],
                                 referenced_table='PARENT', referenced_columns=['ID'], delete_rule='CASCADE')]
        self.assertIn('REFERENCES `app`.`PARENT`', s.foreign_ddl(t, 'app')[0])
        self.assertTrue(s.foreign_ddl(t, 'app')[0].endswith('ON DELETE CASCADE'))

    def test_limits_are_by_bytes_not_only_rows(self):
        cursor = MagicMock()
        cursor.fetchone.side_effect = [('x' * 200,), ('y' * 200,), None]
        batches = list(r.limited_batches(cursor, 1000, 600))
        self.assertEqual([len(b[0]) for b in batches], [1, 1])
        lob = MagicMock()
        lob.size.return_value = 1000000
        with self.assertRaises(m.MigrationError):
            r.bounded_row((lob,), 1024)
        lob.read.assert_not_called()

    def test_capacity_is_explicit_estimate_and_insufficient_space_blocks(self):
        t = fixture()['source']['tables'][0]
        t.update(num_rows=100, avg_row_len=50)
        report = capacity_report(None, [t], 'APP', target_free_bytes=10)
        self.assertEqual(report['planning_budget_bytes'], 15000)
        self.assertFalse(report['space_sufficient_for_estimate'])
        a = fixture()
        a['capacity'] = report
        self.assertFalse(m.plan(a)['ready'])


if __name__ == '__main__':
    unittest.main()
