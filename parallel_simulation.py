"""Offline thread-isolation simulator. SQLite is not a MySQL protocol/DDL emulator."""
from contextlib import contextmanager, closing
import copy
import decimal
import re
import sqlite3
import threading
import time

import migration_core as core
from test_migration import fixture


class Backend:
    def __init__(self, path, data):
        self.path, self.data = str(path), data
        self.lock = threading.RLock()
        self.locks, self.reads, self.opened = {}, [], []
        self.active = self.peak = self.sequence = 0
        self.snapshots = {}
        self.failures = {}
        self.lost_commit_for = set()
        self.delay = 0
        self.barrier = None
        self.barrier_remaining = 0
        self.identity = dict(oracle=dict(dbid=1, db_unique_name='SIM', con_id='3', con_name='LAB'),
                             mysql=dict(server_uuid='SIM', schema='app'))
        with closing(sqlite3.connect(self.path)) as connection:
            connection.execute('PRAGMA journal_mode=WAL')

    def assessment(self, estimates=None):
        assessment = fixture()
        assessment['identity'] = copy.deepcopy(self.identity)
        tables = []
        for name, values in self.data.items():
            table = copy.deepcopy(assessment['source']['tables'][0])
            table.update(table_name=name, primary_key=['ID'], num_rows=(estimates or {}).get(name, len(values)), avg_row_len=32)
            tables.append(table)
        assessment['source']['tables'] = tables
        return assessment

    def capture_snapshot(self):
        with self.lock:
            self.snapshots[12345] = copy.deepcopy(self.data)
        return [{'current_scn': 12345}]

    @contextmanager
    def connections(self):
        with self.lock:
            self.sequence += 1
            identifier = self.sequence
            self.active += 2
            self.peak = max(self.peak, self.active)
            self.opened.append((identifier, threading.get_ident()))
        source, target = Source(self, identifier), Target(self, identifier)
        try:
            yield source, target
        finally:
            target.close()
            with self.lock:
                self.active -= 2

    def identities(self, source, target):
        source.check()
        target.check()
        return copy.deepcopy(self.identity)


class Source:
    def __init__(self, backend, identifier):
        self.backend, self.identifier, self.owner = backend, identifier, threading.get_ident()

    def check(self):
        if threading.get_ident() != self.owner:
            raise AssertionError('Source connection shared across threads')

    def cursor(self):
        self.check()
        return Reader(self)


class Reader:
    def __init__(self, source):
        self.source, self.position = source, 0

    def execute(self, sql, binds):
        self.source.check()
        match = re.search(r'FROM "APP"\."([A-Za-z0-9_]+)" AS OF SCN', sql)
        if not match:
            raise AssertionError('Unexpected source SQL in simulation')
        self.name = match[1]
        backend = self.source.backend
        with backend.lock:
            backend.reads.append(dict(table=self.name, scn=binds['snapshot'], connection=self.source.identifier,
                                      thread=threading.get_ident(), last_key=str(binds.get('last_key'))))
            barrier = backend.barrier if backend.barrier_remaining > 0 else None
            if barrier:
                backend.barrier_remaining -= 1
        if barrier:
            barrier.wait(timeout=10)
        self.values = [row for row in backend.snapshots[binds['snapshot']][self.name]
                       if ('last_key' not in binds or row[0] > binds['last_key'])
                       and ('segment_lower' not in binds or row[0] >= binds['segment_lower'])
                       and ('segment_upper' not in binds or row[0] < binds['segment_upper'])]

    def fetchone(self):
        self.source.check()
        backend = self.source.backend
        with backend.lock:
            if backend.failures.get(self.name) == self.position:
                backend.failures.pop(self.name)
                raise ConnectionError('Injected source failure')
        if self.position == len(self.values):
            return None
        if backend.delay:
            time.sleep(backend.delay)
        value = self.values[self.position]
        self.position += 1
        return value

    def close(self):
        self.source.check()


class Target:
    def __init__(self, backend, identifier):
        self.backend, self.identifier, self.owner = backend, identifier, threading.get_ident()
        self.connection = sqlite3.connect(backend.path, timeout=10)
        self.pending_table = None

    def check(self):
        if threading.get_ident() != self.owner:
            raise AssertionError('Target connection shared across threads')

    def cursor(self, *args):
        self.check()
        return Cursor(self)

    def commit(self):
        self.check()
        name, self.pending_table = self.pending_table, None
        with self.backend.lock:
            lose_reply = name in self.backend.lost_commit_for
            self.backend.lost_commit_for.discard(name)
        self.connection.commit()
        if lose_reply:
            raise ConnectionError('Injected lost COMMIT reply')

    def rollback(self):
        self.check()
        self.pending_table = None
        self.connection.rollback()

    def close(self):
        self.check()
        self.connection.close()
        with self.backend.lock:
            for name in [name for name, owner in self.backend.locks.items() if owner == self.identifier]:
                self.backend.locks.pop(name)


class Cursor:
    def __init__(self, target):
        self.target = target
        self.cursor = target.connection.cursor()
        self.special = None

    def execute(self, sql, params=()):
        self.target.check()
        self.special = None
        backend, identifier = self.target.backend, self.target.identifier
        if sql.startswith('SELECT GET_LOCK'):
            with backend.lock:
                owner = backend.locks.get(params[0])
                success = owner in (None, identifier)
                if success:
                    backend.locks[params[0]] = identifier
                self.special = (1 if success else 0,)
            return
        if sql.startswith('SELECT RELEASE_LOCK'):
            with backend.lock:
                if backend.locks.get(params[0]) == identifier:
                    backend.locks.pop(params[0])
            self.special = (1,)
            return
        if sql.startswith('SELECT IS_USED_LOCK'):
            with backend.lock:
                self.special = (backend.locks.get(params[0]),)
            return
        if sql == 'SELECT CONNECTION_ID()':
            self.special = (identifier,)
            return
        if sql == 'SELECT @@max_allowed_packet':
            self.special = (16777216,)
            return
        if sql.startswith('SHOW CREATE TABLE'):
            name = re.findall(r'`([^`]+)`', sql)[-1]
            row = self.target.connection.execute('SELECT sql FROM sqlite_master WHERE name=?', (name,)).fetchone()
            self.special = (name, row[0])
            return
        if 'information_schema.TABLES' in sql:
            self.special = self.target.connection.execute('SELECT COUNT(*) FROM sqlite_master WHERE type=? AND name=?', ('table', params[1])).fetchone()
            return
        sql = sql.replace('`app`.', '').replace('%s', '?')
        sql = re.sub(r'ON DUPLICATE KEY UPDATE payload=VALUES\(payload\)',
                     'ON CONFLICT(entry_name) DO UPDATE SET payload=excluded.payload', sql)
        sql = re.sub(r' ENGINE=InnoDB.*$', '', sql, flags=re.S)
        return self.cursor.execute(sql, params)

    def executemany(self, sql, values):
        self.target.check()
        self.target.pending_table = re.findall(r'`([^`]+)`', sql)[1]
        return self.cursor.executemany(sql.replace('`app`.', '').replace('%s', '?'),
            [tuple(str(x) if isinstance(x, decimal.Decimal) else x for x in row) for row in values])

    def fetchone(self):
        self.target.check()
        return self.special if self.special is not None else self.cursor.fetchone()

    def close(self):
        self.target.check()
        self.cursor.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


def target_digest(target, table, schema, maximum_bytes):
    target.check()
    digest = core.Digest()
    columns = ','.join(core.quoted(c['column_name'], 'mysql') for c in table['columns'])
    clauses, values = [], []
    if table.get('_segment'):
        for bound, op in [('lower','>='),('upper','<')]:
            value = table['_segment'][bound]
            if value is not None:
                clauses.append(core.quoted(table['primary_key'][0], 'mysql') + op + '?')
                values.append(value)
    sql = 'SELECT ' + columns + ' FROM ' + core.quoted(table['table_name'], 'mysql')
    if clauses:
        sql += ' WHERE ' + ' AND '.join(clauses)
    for row in target.connection.execute(sql, values):
        digest.add(row)
    return digest.report()
