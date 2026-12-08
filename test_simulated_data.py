"""Synthetic data and state-machine scenarios, never external Oracle/MySQL."""
from contextlib import contextmanager
import datetime as dt
import decimal
import os
from pathlib import Path
import sqlite3
import unittest
from unittest.mock import patch

import migration_core as core
import reliable_migration as engine
import test_reliability as simulation_backend
from test_reliability import Source, Cursor


@contextmanager
def harness():
    case = simulation_backend.ReliableTests('runTest')
    case.setUp()
    try:
        yield case
    finally:
        case.doCleanups()


def sqlite_ddl_hash(target, schema, name):
    row = target.connection.execute('SELECT sql FROM sqlite_master WHERE type=? AND name=?', ('table', name)).fetchone()
    return core.fingerprint(row[0] if row else None)


def preserve_evidence(target, test, observed):
    test.evidence = observed
    destination = os.environ.get('MIGRATOR_SIMULATION_DIR')
    if destination:
        folder = Path(destination)
        folder.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(folder / 'synthetic-destination.sqlite') as snapshot:
            target.connection.backup(snapshot)
        core.write_json(folder / 'observed.json', observed)


class SyntheticDataTests(unittest.TestCase):
    def test_roundtrip_decimal_unicode_null_datetime_binary_uuid(self):
        with harness() as h:
            h.table['columns'] += [
                dict(column_name='AMOUNT', data_type='NUMBER', data_precision=38, data_scale=8),
                dict(column_name='LABEL', data_type='VARCHAR2', char_length=100),
                dict(column_name='CREATED_AT', data_type='TIMESTAMP(6)', data_scale=6),
                dict(column_name='BINARY_DATA', data_type='BLOB'),
                dict(column_name='UID', data_type='RAW', data_length=16, raw_to_uuid=True)]
            value = decimal.Decimal('123456789012345678901234567890.12345678')
            timestamp = dt.datetime(2026, 12, 7, 13, 14, 15, 123456)
            binary = b'\x00\xff\x10\x00'
            uuid_bytes = bytes.fromhex('00112233445566778899aabbccddeeff')
            source = Source()
            source.values = [(decimal.Decimal(1), value, "ação 'aspas' \\ linha\n漢字", timestamp, binary, uuid_bytes),
                             (decimal.Decimal(2), None, None, None, None, None),
                             (decimal.Decimal(3), value.copy_negate(), '', timestamp.replace(microsecond=1), b'', uuid_bytes)]
            class SyntheticCursor(Cursor):
                def executemany(self, sql, rows):
                    converted = [tuple(str(x) if isinstance(x, decimal.Decimal) else x.isoformat() if isinstance(x, dt.datetime) else x for x in row) for row in rows]
                    return self.cursor.executemany(sql.replace('`app`.', '').replace('%s', '?'), converted)
            h.target.cursor = lambda: SyntheticCursor(h.target)
            def typed_digest(target, table, schema, max_bytes):
                result = core.Digest()
                for row in target.connection.execute('SELECT ID,AMOUNT,LABEL,CREATED_AT,BINARY_DATA,UID FROM ITEMS'):
                    values = list(row)
                    values[1] = decimal.Decimal(values[1]) if values[1] is not None else None
                    values[3] = dt.datetime.fromisoformat(values[3]) if values[3] is not None else None
                    result.add(values)
                return result.report()
            sql = 'CREATE TABLE ITEMS (ID INTEGER PRIMARY KEY,AMOUNT TEXT,LABEL TEXT,CREATED_AT TEXT,BINARY_DATA BLOB,UID TEXT)'
            with patch.object(engine, 'make_ddl', return_value=sql), patch.object(engine, 'target_digest', side_effect=typed_digest):
                state = h.copy(source)
            actual = h.target.connection.execute('SELECT AMOUNT,LABEL,CREATED_AT,BINARY_DATA,UID FROM ITEMS WHERE ID=1').fetchone()
            self.assertEqual(actual[0], str(value))
            self.assertEqual(actual[1], source.values[0][2])
            self.assertEqual(dt.datetime.fromisoformat(actual[2]), timestamp)
            self.assertEqual(actual[3], binary)
            self.assertEqual(actual[4], '00112233-4455-6677-8899-aabbccddeeff')
            self.assertEqual(state['digest']['count'], 3)
            preserve_evidence(h.target, self, dict(rows=3, decimal_exact=True, unicode_exact=True,
                nulls_preserved=True, timestamp_microseconds=timestamp.microsecond, binary_exact=True, uuid=actual[4],
                note='SQLite stores decimal/timestamp as text in this controlled adapter; actual MySQL storage is not tested.'))

    def test_destination_schema_change_is_detected(self):
        with harness() as h, patch.object(engine, 'ddl_hash', side_effect=sqlite_ddl_hash):
            h.copy(Source())
            h.target.connection.execute('ALTER TABLE ITEMS ADD COLUMN UNEXPECTED TEXT')
            h.target.commit()
            with self.assertRaisesRegex(core.MigrationError, 'DDL'):
                h.copy(Source())
            count = h.target.connection.execute('SELECT COUNT(*) FROM ITEMS').fetchone()[0]
            self.assertEqual(count, 7)
            preserve_evidence(h.target, self, dict(rows_unchanged=count, schema_drift_blocked=True))

    def test_expired_snapshot_does_not_get_replaced_on_resume(self):
        from types import SimpleNamespace
        from test_migration import fixture
        import tempfile
        a = fixture()
        a['identity'] = {'oracle': {'dbid': 1}, 'mysql': {'server_uuid': 'simulation'}}
        with harness() as h, tempfile.TemporaryDirectory() as temporary:
            a['source']['tables'] = [h.table]
            p = core.plan(a)
            args = SimpleNamespace(work_dir=Path(temporary), resume=False, batch_size=2, max_batch_bytes=4096)
            source = Source()
            original = source.cursor
            def expired_reader():
                reader = original()
                def fail(sql, binds):
                    self.assertEqual(binds['snapshot'], 12345)
                    raise RuntimeError(SimpleNamespace(code=1555))
                reader.execute = fail
                return reader
            source.cursor = expired_reader
            with patch.object(engine, 'query', return_value=[{'current_scn': 12345}]) as scn_lookup:
                with self.assertRaises(RuntimeError):
                    engine.execute(args, a, p, source, h.target, a)
                args.resume = True
                with self.assertRaises(RuntimeError):
                    engine.execute(args, a, p, source, h.target, a)
                self.assertEqual(scn_lookup.call_count, 1)
            report = core.read_json(Path(temporary) / 'run.json')
            self.assertEqual(report['snapshot_scn'], 12345)
            self.assertEqual(report['vendor_code'], 1555)
            self.assertEqual(report['status'], 'failed')
            preserve_evidence(h.target, self, dict(snapshot_scn=report['snapshot_scn'], vendor_code=report['vendor_code'],
                new_snapshot_on_resume=False, result=report['status'], note='ORA-01555 behavior injected; real Oracle UNDO retention is not tested.'))

    def test_thousand_rows_resume_without_duplicates(self):
        with harness() as h:
            source = Source(fail_at=102)
            source.values = [(decimal.Decimal(i),) for i in range(1, 1001)]
            with self.assertRaises(ConnectionError):
                h.copy(source)
            first = h.journal.get('table:ITEMS')['digest']['count']
            resumed = Source()
            resumed.values = list(source.values)
            state = h.copy(resumed)
            total, unique = h.target.connection.execute('SELECT COUNT(*), COUNT(DISTINCT ID) FROM ITEMS').fetchone()
            self.assertEqual(total, 1000)
            self.assertEqual(unique, total)
            self.assertEqual(state['digest']['count'], total)
            preserve_evidence(h.target, self, dict(rows_at_interruption=first, final_rows=total, distinct_keys=unique,
                                                  duplicate_rows=total-unique, source_snapshot=resumed.binds['snapshot']))


if __name__ == '__main__':
    unittest.main()
