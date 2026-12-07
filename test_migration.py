import copy
import datetime
import decimal
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch, MagicMock
import migration_core as m


def fixture():
    column = dict(column_name='ID', data_type='NUMBER', data_precision=38, data_scale=0,
                  nullable='N', default_length=0, virtual_column='NO', identity_column='NO')
    return dict(status='collected', direction='oracle2mysql', source=dict(owner='APP',
        versions=[dict(banner='Oracle Database 19c Enterprise Edition')],
        tables=[dict(table_name='ITEMS', temporary='N', partitioned='NO', iot_type=None,
                     columns=[column], primary_key=[], constraints=[], indexes=[], triggers=[])]),
        target=dict(version='8.4.0', schema='app', existing_tables=[], file_per_table=1))


class MigrationTests(unittest.TestCase):
    def test_number_precision_and_oracle_date_time_preserved(self):
        self.assertEqual(m.mysql_type(fixture()['source']['tables'][0]['columns'][0]), 'DECIMAL(38,0)')
        self.assertEqual(m.mysql_type(dict(data_type='DATE')), 'DATETIME(0)')
        for p, s in [(None, None), (38, -2), (38, 31), (2, 3)]:
            with self.assertRaises(m.MigrationError):
                m.mysql_type(dict(column_name='N', data_type='NUMBER', data_precision=p, data_scale=s))

    def test_nullable_is_not_inverted_and_no_drop(self):
        f = fixture()
        t = f['source']['tables'][0]
        ddl = m.make_ddl(t, 'app')
        self.assertIn('NOT NULL', ddl)
        self.assertNotIn('DROP', ddl)
        self.assertIn('ENGINE=InnoDB', ddl)
        t['columns'][0]['nullable'] = 'Y'
        self.assertNotIn('NOT NULL', m.make_ddl(t, 'app'))

    def test_plan_blocks_existing_tables_and_unsupported_objects(self):
        self.assertTrue(m.plan(fixture())['ready'])
        for key, value in [('triggers', ['TRG']), ('indexes', [dict(index_name='X', index_type='NORMAL')])]:
            f = fixture()
            f['source']['tables'][0][key] = value
            self.assertFalse(m.plan(f)['ready'])
        f = fixture()
        f['target']['existing_tables'] = ['items']
        self.assertFalse(m.plan(f)['ready'])

    def test_unknown_assessment_and_stale_plan_rejected(self):
        with self.assertRaises(m.MigrationError):
            m.plan(dict(status='incomplete'))
        f = fixture()
        p = m.plan(f)
        f['source']['owner'] = 'OTHER'
        with self.assertRaises(m.MigrationError):
            m.require_ready(f, p)

    def test_identifiers_cannot_inject_sql(self):
        for value in ['APP;DROP TABLE X', 'A`B', 'A"B', '', 'A.B']:
            with self.assertRaises(m.MigrationError):
                m.quoted(value, 'mysql')

    def test_multiset_digest_preserves_duplicates_and_precision(self):
        a, b, c = m.Digest(), m.Digest(), m.Digest()
        rows = [(None, decimal.Decimal('12345678901234567890123456789012345678'), 'ação', b'\x00\xff'),
                (datetime.datetime(2026, 12, 7, 12, 34, 56, 123456), decimal.Decimal('1.00'))]
        for row in rows:
            a.add(row)
        for row in reversed(rows):
            b.add(row)
        for row in rows + [rows[0]]:
            c.add(row)
        self.assertEqual(a.report(), b.report())
        self.assertNotEqual(a.report(), c.report())
        self.assertEqual(m.value_token(decimal.Decimal('1.00')), m.value_token(1))
        self.assertNotEqual(m.value_token(None), m.value_token(''))

    def test_failed_batch_rolls_back_and_never_commits(self):
        target = MagicMock()
        cur = target.cursor.return_value.__enter__.return_value
        cur.executemany.side_effect = RuntimeError('simulated failure')
        with patch.object(m, 'rows', return_value=iter([[(1,)]])):
            with self.assertRaises(RuntimeError):
                m.transfer(MagicMock(), target, fixture()['source']['tables'][0], 'APP', 'app', 50)
        target.rollback.assert_called_once()
        target.commit.assert_not_called()

    def test_digest_mismatch_rolls_back(self):
        target = MagicMock()
        with patch.object(m, 'rows', side_effect=[iter([[(1,)]]), iter([[(2,)]])]):
            with self.assertRaises(m.MigrationError):
                m.transfer(MagicMock(), target, fixture()['source']['tables'][0], 'APP', 'app', 50)
        target.rollback.assert_called_once()
        target.commit.assert_not_called()

    def test_success_commits_only_after_matching_content(self):
        target = MagicMock()
        with patch.object(m, 'rows', side_effect=[iter([[(1,)]]), iter([[(1,)]])]):
            result = m.transfer(MagicMock(), target, fixture()['source']['tables'][0], 'APP', 'app', 50)
        self.assertEqual(result['status'], 'pass')
        target.commit.assert_called_once()
        target.rollback.assert_not_called()

    def test_dry_run_does_not_write_or_connect(self):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            m.write_json(work / 'assessment.json', fixture())
            m.write_json(work / 'plan.json', m.plan(fixture()))
            before = {p.name: p.read_bytes() for p in work.iterdir()}
            with patch.object(m, 'connections', side_effect=AssertionError('must not connect')):
                for cmd in ['assess', 'plan', 'generate', 'run', 'validate']:
                    self.assertEqual(m.main([cmd, '--dry-run', '--work-dir', tmp]), 0)
            after = {p.name: p.read_bytes() for p in work.iterdir()}
            self.assertEqual(before, after)

    def test_failed_assessment_invalidates_old_success_without_leaking_driver_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(m, 'connections', side_effect=RuntimeError('secret-password')):
                self.assertEqual(m.main(['assess', '--owner', 'APP', '--tables', 'ITEMS', '--work-dir', tmp]), 1)
            result = (Path(tmp) / 'assessment.json').read_text()
            self.assertNotIn('secret-password', result)
            self.assertEqual(json.loads(result)['status'], 'incomplete')


if __name__ == '__main__':
    unittest.main()
