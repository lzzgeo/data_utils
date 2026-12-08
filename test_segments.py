"""Real threads and SQLite transactions exercise range journals; not engine homologation."""
from contextlib import closing
import copy
from decimal import Decimal
import threading
import unittest
from unittest.mock import patch, MagicMock

import migration_core as core
import reliable_migration as engine
import segmented_migration as ranges
from parallel_migration import ParallelLoadError
import test_parallel


class RangeTests(unittest.TestCase):
    def setUp(self):
        test_parallel.ParallelTests.setUp(self)
        self.args.segments_per_table=4
        self.backend.data={'BIG':[(i,) for i in range(-9,16)],'SMALL':[(1,),(2,)]}
        self.assessment=self.backend.assessment()
        self.plan=core.plan(self.assessment)
        def bounds(source,table,owner,scn):
            values=[x[0] for x in source.backend.snapshots[scn][table['table_name']]]
            return (min(values),max(values)) if values else (None,None)
        self.real_bounds=ranges.bounds
        self.stack.enter_context(patch.object(ranges,'bounds',side_effect=bounds))

    def run_migration(self):
        return test_parallel.ParallelTests.run_migration(self)

    def counts(self):
        return test_parallel.ParallelTests.counts(self)

    def test_parallel_ranges_same_scn_no_overlap_bounded_connections(self):
        self.backend.barrier,self.backend.barrier_remaining=threading.Barrier(2),2
        report=self.run_migration()
        self.assertEqual(report['status'],'succeeded')
        self.assertEqual(self.counts(),{'BIG':25,'SMALL':2})
        self.assertEqual(self.backend.peak,6)
        self.assertEqual(self.backend.active,0)
        self.assertEqual({x['scn'] for x in self.backend.reads},{12345})
        self.assertEqual(report['resources']['segments_per_table'],4)
        self.assertGreater(len({x['thread'] for x in self.backend.reads}),1)
        self.args.resume=True
        self.run_migration()
        self.assertEqual(self.counts()['BIG'],25)

    def test_fail_and_resume_then_lost_commit_reply(self):
        self.backend.failures={'BIG':3}
        with self.assertRaises(ParallelLoadError):
            self.run_migration()
        before=self.counts()['BIG']
        self.assertTrue(0<before<25)
        self.args.resume=True
        self.backend.lost_commit_for={'BIG'}
        with self.assertRaises(ParallelLoadError):
            self.run_migration()
        self.run_migration()
        self.assertEqual(self.counts()['BIG'],25)
        with closing(__import__('sqlite3').connect(self.backend.path)) as db:
            self.assertEqual(db.execute('SELECT COUNT(DISTINCT ID) FROM BIG').fetchone()[0],25)

    def test_serial_segment_mode_uses_only_coordinator_pair(self):
        self.args.parallel=1
        self.args.max_connections=2
        self.run_migration()
        self.assertEqual(self.backend.peak,2)
        self.assertEqual(self.counts()['BIG'],25)

    def test_empty_tables_and_original_mode_on_resume(self):
        self.backend.data={name:[] for name in self.backend.data}
        self.run_migration()
        self.assertTrue(all(v==0 for v in self.counts().values()))
        self.args.resume=True
        self.args.segments_per_table=3
        with self.assertRaises(core.MigrationError):
            self.run_migration()

    def test_external_change_and_mode_switch_blocked(self):
        self.run_migration()
        self.args.resume=True
        self.args.segments_per_table=1
        self.args.parallel=1
        with self.assertRaises(core.MigrationError):
            self.run_migration()
        self.args.segments_per_table=4
        with closing(__import__('sqlite3').connect(self.backend.path)) as db:
            db.execute('DELETE FROM BIG WHERE ID=1')
            db.commit()
        with self.assertRaises(core.MigrationError):
            self.run_migration()

    def test_reject_ineligible_before_destination_changes(self):
        self.assessment['source']['tables'][0]['columns'][0]['data_scale']=1
        self.plan=core.plan(self.assessment)
        with self.assertRaises(core.MigrationError):
            self.run_migration()
        self.assertFalse((self.args.work_dir/'run.json').exists())

    def test_integer_ranges_cover_38_digits_sparse_and_negative(self):
        for lo,hi,count in [(-9,15,4),(1,1,8),(10**37,10**37+71,8)]:
            result=ranges.integer_ranges(Decimal(lo),Decimal(hi),count)
            self.assertLessEqual(len(result),count)
            for value in [lo,hi,lo+(hi-lo)//2]:
                matches=[x for x in result if (x['lower'] is None or value>=int(x['lower'])) and (x['upper'] is None or value<int(x['upper']))]
                self.assertEqual(len(matches),1)
        with self.assertRaises(core.MigrationError):
            ranges.integer_ranges(Decimal('1.5'),Decimal(5),2)

    def test_bounds_are_filtered_at_original_scn(self):
        table=self.assessment['source']['tables'][0]
        with patch.object(core,'query',return_value=[dict(lo=-9,hi=15)]) as q:
            self.assertEqual(self.real_bounds(MagicMock(),table,'APP',12345),(-9,15))
        self.assertIn('AS OF SCN :snapshot',q.call_args.args[1])
        self.assertEqual(q.call_args.args[2]['snapshot'],12345)


if __name__=='__main__':
    unittest.main()
