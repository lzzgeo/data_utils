from contextlib import ExitStack, closing
import copy
import json
import os
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch, MagicMock

import migration_core as core
import reliable_migration as engine
import parallel_migration as parallel
from parallel_simulation import Backend, target_digest


def rows(n):
    return [(i,) for i in range(1, n + 1)]


class ParallelTests(unittest.TestCase):
    def tearDown(self):
        destination = os.environ.get('MIGRATOR_SIMULATION_DIR')
        if destination:
            import sqlite3
            folder = Path(destination)
            folder.mkdir(parents=True, exist_ok=True)
            manifest_path = self.args.work_dir / 'run.json'
            manifest = core.read_json(manifest_path) if manifest_path.exists() else {}
            self.evidence = dict(peak_connections=self.backend.peak, connections_still_open=self.backend.active,
                snapshot_scns=sorted({x['scn'] for x in self.backend.reads}),
                source_read_threads=len({x['thread'] for x in self.backend.reads}),
                run_status=manifest.get('status'), table_counts=self.counts(),
                failed_tables=[x['table'] for x in manifest.get('table_errors', [])],
                pending_tables=manifest.get('pending_tables', []))
            core.write_json(folder / 'observed.json', self.evidence)
            if manifest:
                core.write_json(folder / 'run.json', manifest)
            with closing(sqlite3.connect(self.backend.path)) as source, \
                    closing(sqlite3.connect(folder / 'synthetic-parallel.sqlite')) as target:
                source.backup(target)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.backend = Backend(self.root / 'destination.sqlite', {'LARGE': rows(12), 'SMALL': rows(8), 'PENDING': rows(6)})
        self.assessment = self.backend.assessment({'LARGE': 1000, 'SMALL': 1, 'PENDING': 100})
        self.plan = core.plan(self.assessment)
        self.args = SimpleNamespace(work_dir=self.root / 'work', resume=False, batch_size=2, max_batch_bytes=4096,
                                    parallel=2, max_connections=6, max_total_batch_bytes=16384, db_call_timeout_ms=10000)
        self.stack = ExitStack()
        self.stack.enter_context(patch.object(core, 'connections', side_effect=self.backend.connections))
        self.stack.enter_context(patch.object(engine, 'environment_identity', side_effect=self.backend.identities))
        self.scn = self.stack.enter_context(patch.object(engine, 'query', side_effect=lambda *a, **kw: self.backend.capture_snapshot()))
        self.stack.enter_context(patch.object(engine, 'target_digest', side_effect=target_digest))
        self.addCleanup(self.temp.cleanup)
        self.addCleanup(self.stack.close)

    def run_migration(self):
        with self.backend.connections() as (source, target):
            return engine.execute(self.args, self.assessment, self.plan, source, target, copy.deepcopy(self.assessment))

    def counts(self):
        import sqlite3
        result = {}
        with closing(sqlite3.connect(self.backend.path)) as connection:
            for name in self.backend.data:
                exists = connection.execute('SELECT 1 FROM sqlite_master WHERE name=?', (name,)).fetchone()
                result[name] = connection.execute('SELECT COUNT(*) FROM ' + name).fetchone()[0] if exists else None
        return result

    def test_workers_use_distinct_connections_same_scn_and_coordinator_writes_reports(self):
        self.backend.barrier, self.backend.barrier_remaining = threading.Barrier(2), 2
        writer_threads, original_write = [], engine.write_json
        def write(*args, **kwargs):
            writer_threads.append(threading.get_ident())
            return original_write(*args, **kwargs)
        with patch.object(engine, 'write_json', side_effect=write):
            result = self.run_migration()
        self.assertEqual(result['status'], 'succeeded')
        worker_threads = {x['thread'] for x in self.backend.reads}
        self.assertGreaterEqual(len(worker_threads), 2)
        self.assertNotIn(threading.get_ident(), worker_threads)
        self.assertEqual(set(writer_threads), {threading.get_ident()})
        self.assertEqual({x['scn'] for x in self.backend.reads}, {12345})
        self.assertEqual(self.backend.peak, 6)
        self.assertEqual(self.backend.active, 0)
        self.assertEqual(self.counts(), {'LARGE': 12, 'SMALL': 8, 'PENDING': 6})
        for connection, thread in self.backend.opened:
            owners = {x['thread'] for x in self.backend.reads if x['connection'] == connection}
            self.assertTrue(not owners or owners == {thread})

    def test_one_failure_allows_inflight_table_to_finish_but_does_not_start_pending(self):
        self.backend.failures = {'LARGE': 4}
        self.backend.barrier, self.backend.barrier_remaining = threading.Barrier(2), 2
        with patch.object(engine, 'apply_schema') as schema:
            with self.assertRaises(parallel.ParallelLoadError):
                self.run_migration()
            schema.assert_not_called()
        report = core.read_json(self.args.work_dir / 'run.json')
        self.assertEqual(report['status'], 'failed')
        self.assertEqual(self.counts(), {'LARGE': 2, 'SMALL': 8, 'PENDING': None})
        self.assertEqual([x['table'] for x in report['table_errors']], ['LARGE'])
        self.assertEqual(report['pending_tables'], ['PENDING'])
        self.assertEqual(report['active_tables'], {})
        self.assertEqual(self.backend.active, 0)

    def test_two_failures_are_aggregated_and_resume_has_no_duplicates(self):
        self.backend.failures = {'LARGE': 4, 'SMALL': 4}
        self.backend.barrier, self.backend.barrier_remaining = threading.Barrier(2), 2
        with self.assertRaises(parallel.ParallelLoadError):
            self.run_migration()
        failed = core.read_json(self.args.work_dir / 'run.json')
        self.assertEqual({x['table'] for x in failed['table_errors']}, {'LARGE', 'SMALL'})
        self.args.resume = True
        result = self.run_migration()
        self.assertEqual(result['status'], 'succeeded')
        self.assertEqual(result['snapshot_scn'], failed['snapshot_scn'])
        self.assertEqual(self.scn.call_count, 1)
        self.assertEqual(self.counts(), {'LARGE': 12, 'SMALL': 8, 'PENDING': 6})
        for name in self.backend.data:
            import sqlite3
            with closing(sqlite3.connect(self.backend.path)) as connection:
                total, unique = connection.execute(f'SELECT COUNT(*),COUNT(DISTINCT ID) FROM {name}').fetchone()
            self.assertEqual(total, unique)

    def test_resume_revalidates_completed_table_without_reloading_it(self):
        self.backend.failures = {'LARGE': 4}
        self.backend.barrier, self.backend.barrier_remaining = threading.Barrier(2), 2
        with self.assertRaises(parallel.ParallelLoadError):
            self.run_migration()
        completed_reads = sum(x['table'] == 'SMALL' for x in self.backend.reads)
        self.args.resume = True
        self.args.parallel = 1  # Execution concurrency may change; snapshot/plan must not.
        result = self.run_migration()
        self.assertEqual(result['status'], 'succeeded')
        self.assertEqual(sum(x['table'] == 'SMALL' for x in self.backend.reads), completed_reads)
        self.assertEqual(self.scn.call_count, 1)

    def test_indexes_and_foreign_keys_wait_for_all_tables(self):
        seen = []
        def ddl(target, journal, table, schema, sql, event):
            states = [journal.get('table:' + name)['phase'] for name in self.backend.data]
            self.assertEqual(states, ['loaded'] * len(states))
            seen.append(sql)
        with patch.object(engine, 'secondary_ddl', side_effect=lambda t, s: ['INDEX ' + t['table_name']]), \
                patch.object(engine, 'foreign_ddl', side_effect=lambda t, s: ['FK ' + t['table_name']]), \
                patch.object(engine, 'apply_schema', side_effect=ddl):
            self.run_migration()
        self.assertEqual([x.split()[0] for x in seen], ['INDEX'] * 3 + ['FK'] * 3)

    def test_cancellation_waits_for_workers_and_releases_locks(self):
        self.backend.delay = 0.002
        with patch.object(parallel, 'wait', side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.run_migration()
        self.assertEqual(self.backend.active, 0)
        self.assertEqual(self.backend.locks, {})
        report = core.read_json(self.args.work_dir / 'run.json')
        self.assertEqual(report['status'], 'interrupted')
        self.assertEqual(report['active_tables'], {})

    def test_same_table_cannot_be_owned_by_two_connections(self):
        with self.backend.connections() as (_, a), self.backend.connections() as (_, b):
            with parallel.table_lock(a, 'app', 'LARGE'):
                with self.assertRaises(core.MigrationError):
                    with parallel.table_lock(b, 'app', 'LARGE'):
                        self.fail('second writer must not enter')

    def test_lost_coordinator_lock_is_detected(self):
        with self.backend.connections() as (_, target):
            with engine.destination_lock(target, 'app'):
                owner = parallel.connection_id(target)
                parallel.check_control(target, 'app', owner, threading.Event())
                self.backend.locks.clear()
                with self.assertRaises(core.MigrationError):
                    parallel.check_control(target, 'app', owner, threading.Event())

    def test_empty_tables_succeed_in_parallel(self):
        self.backend.data = {name: [] for name in self.backend.data}
        result = self.run_migration()
        self.assertEqual(result['status'], 'succeeded')
        self.assertTrue(all(x['digest']['count'] == 0 for x in result['tables']))

    def test_foreign_environment_worker_is_rejected_before_copy(self):
        self.stack.enter_context(patch.object(engine, 'environment_identity', return_value={'foreign': True}))
        with self.assertRaises(parallel.ParallelLoadError):
            self.run_migration()
        self.assertTrue(all(value is None for value in self.counts().values()))
        self.assertEqual(self.backend.active, 0)

    def test_text_primary_key_uses_table_transaction_and_resumes(self):
        self.backend.data['LARGE'] = [(f'key-{i}',) for i in range(8)]
        table = next(t for t in self.assessment['source']['tables'] if t['table_name'] == 'LARGE')
        table['columns'][0].update(data_type='VARCHAR2', char_length=32, data_length=128)
        self.plan = core.plan(self.assessment)
        self.backend.failures = {'LARGE': 4}
        with self.assertRaises(parallel.ParallelLoadError):
            self.run_migration()
        self.assertEqual(self.counts()['LARGE'], 0)
        self.args.resume = True
        self.run_migration()
        self.assertEqual(self.counts()['LARGE'], 8)
        self.assertTrue(all(x['last_key'] == 'None' for x in self.backend.reads if x['table'] == 'LARGE'))

    def test_composite_primary_key_retains_both_columns_without_partial_checkpoint(self):
        self.backend.data['LARGE'] = [(i, j) for i in range(1, 4) for j in range(1, 3)]
        table = next(t for t in self.assessment['source']['tables'] if t['table_name'] == 'LARGE')
        second = copy.deepcopy(table['columns'][0])
        second['column_name'] = 'SUB_ID'
        table['columns'].append(second)
        table['primary_key'] = ['ID', 'SUB_ID']
        self.plan = core.plan(self.assessment)
        self.backend.failures = {'LARGE': 4}
        with self.assertRaises(parallel.ParallelLoadError):
            self.run_migration()
        self.assertEqual(self.counts()['LARGE'], 0)
        self.args.resume = True
        result = self.run_migration()
        self.assertEqual(result['status'], 'succeeded')
        self.assertEqual(self.counts()['LARGE'], 6)

    def test_uuid_key_is_copied_in_parallel_without_numeric_checkpoint(self):
        self.backend.data['LARGE'] = [(i.to_bytes(16, 'big'),) for i in range(1, 5)]
        table = next(t for t in self.assessment['source']['tables'] if t['table_name'] == 'LARGE')
        table['columns'][0].update(data_type='RAW', data_length=16, raw_to_uuid=True)
        self.plan = core.plan(self.assessment)
        self.run_migration()
        self.assertEqual(self.counts()['LARGE'], 4)
        import sqlite3
        with closing(sqlite3.connect(self.backend.path)) as connection:
            value = connection.execute('SELECT ID FROM LARGE ORDER BY ID LIMIT 1').fetchone()[0]
        self.assertEqual(value, '00000000-0000-0000-0000-000000000001')

    def test_new_source_rows_do_not_change_the_shared_snapshot(self):
        original_write = engine.write_json
        changed = [False]
        def write(path, payload):
            if Path(path).name == 'run.json' and payload.get('progress') and not changed[0]:
                self.backend.data['PENDING'].append((999,))
                changed[0] = True
            return original_write(path, payload)
        with patch.object(engine, 'write_json', side_effect=write):
            self.run_migration()
        self.assertTrue(changed[0])
        self.assertEqual(len(self.backend.data['PENDING']), 7)
        self.assertEqual(self.counts()['PENDING'], 6)
        self.assertEqual({x['scn'] for x in self.backend.reads}, {12345})

    def test_circular_fk_sql_is_delayed_until_all_data_is_loaded(self):
        from schema_support import foreign_ddl
        self.backend.data['LARGE'] = rows(3)
        self.backend.data['SMALL'] = rows(3)
        for child, parent in [('LARGE', 'SMALL'), ('SMALL', 'LARGE')]:
            table = next(t for t in self.assessment['source']['tables'] if t['table_name'] == child)
            table['constraints'] = [dict(constraint_type='R', constraint_name='FK_' + child,
                columns=['ID'], referenced_table=parent, referenced_columns=['ID'], r_owner='APP',
                delete_rule='NO ACTION', status='ENABLED', validated='VALIDATED', deferrable='NOT DEFERRABLE')]
        self.plan = core.plan(self.assessment)
        self.assertTrue(self.plan['ready'])
        observed = []
        def check(target, journal, table, schema, sql, event):
            self.assertTrue(all(journal.get('table:' + t)['phase'] == 'loaded' for t in self.backend.data))
            observed.append(sql)
        with patch.object(engine, 'apply_schema', side_effect=check):
            self.run_migration()
        self.assertEqual(len(observed), 2)
        self.assertTrue(all('FOREIGN KEY' in sql for sql in observed))
        # SQL ordering/barrier only; SQLite does not execute MySQL ALTER FOREIGN KEY here.

    def test_parallel_commit_reply_loss_is_reconciled_on_resume(self):
        self.backend.lost_commit_for = {'LARGE'}
        with self.assertRaises(parallel.ParallelLoadError):
            self.run_migration()
        self.assertEqual(self.counts()['LARGE'], 2)
        self.args.resume = True
        self.run_migration()
        self.assertEqual(self.counts()['LARGE'], 12)
        large_reads = [r for r in self.backend.reads if r['table'] == 'LARGE']
        self.assertEqual(large_reads[-1]['last_key'], '2')

    def test_many_small_tables_keep_connection_usage_bounded(self):
        # More tables than workers exercises repeated dispatch and connection closure.
        self.backend.data = {f'TABLE_{i}': rows(i % 5) for i in range(12)}
        self.assessment = self.backend.assessment()
        self.plan = core.plan(self.assessment)
        self.backend.barrier, self.backend.barrier_remaining = threading.Barrier(2), 2
        result = self.run_migration()
        self.assertEqual(result['status'], 'succeeded')
        self.assertEqual(len(result['tables']), 12)
        self.assertLessEqual(self.backend.peak, 6)
        self.assertEqual(self.backend.active, 0)

    def test_lob_tables_use_smaller_batches_with_global_payload_budget(self):
        self.backend.data['LARGE'] = [(i, bytes([i]) * 128) for i in range(1, 5)]
        table = next(t for t in self.assessment['source']['tables'] if t['table_name'] == 'LARGE')
        table['columns'].append(dict(column_name='PAYLOAD', data_type='BLOB', data_length=4000,
            nullable='Y', default_length=0, virtual_column='NO', identity_column='NO'))
        self.plan = core.plan(self.assessment)
        self.args.blob_batch_size = 1
        self.args.max_total_batch_bytes = 8192
        result = self.run_migration()
        summary = next(x for x in result['tables'] if x['table'] == 'LARGE')
        self.assertEqual(summary['chunks'], 4)
        self.assertEqual(summary['digest']['count'], 4)
        self.assertLessEqual(result['resources']['max_inflight_payload_estimate'], 8192)


class SchedulingTests(unittest.TestCase):
    def test_fair_lanes_start_one_large_and_one_small_table(self):
        tables = [dict(table_name=name, num_rows=size, avg_row_len=1) for name, size in [('BIG', 1000), ('SMALL', 1), ('MID', 100)]]
        queue = parallel.FairTableQueue(tables)
        self.assertEqual(queue.take(0)['table_name'], 'BIG')
        self.assertEqual(queue.take(1)['table_name'], 'SMALL')
        self.assertEqual(queue.take(1)['table_name'], 'MID')
        self.assertIsNone(queue.take(0))

    def test_global_connection_and_payload_limits(self):
        args = SimpleNamespace(parallel=8, max_connections=10, max_batch_bytes=8*1024*1024, max_total_batch_bytes=32*1024*1024)
        with self.assertRaises(core.MigrationError):
            parallel.resources(args, 20, 16*1024*1024)
        args.max_connections = 18
        result = parallel.resources(args, 20, 16*1024*1024)
        self.assertLessEqual(result['max_inflight_payload_estimate'], args.max_total_batch_bytes)
        self.assertEqual(result['required_connections'], 18)
        args.max_total_batch_bytes = 2048
        with self.assertRaises(core.MigrationError):
            parallel.resources(args, 20, 16*1024*1024)

    def test_rac_nodes_can_differ_but_database_cannot(self):
        a = {'oracle': {'dbid': 1, 'con_id': '3', 'server_host': 'node1'}, 'mysql': {'server_uuid': 'x'}}
        b = copy.deepcopy(a)
        b['oracle']['server_host'] = 'node2'
        self.assertTrue(engine.same_identity(a, b))
        b['oracle']['dbid'] = 2
        self.assertFalse(engine.same_identity(a, b))


if __name__ == '__main__':
    unittest.main()
