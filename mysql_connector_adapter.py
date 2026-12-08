"""Explicit pure-Python Connector adapter; journal/data share this one connection."""
import io
from migration_core import MigrationError


class Cursor:
    def __init__(self, connection):
        self.connection = connection
        self.raw = connection.raw.cursor(buffered=False)
        self.prepared = None

    @property
    def description(self):
        return self.raw.description

    def execute(self, sql, params=None):
        return self.raw.execute(sql, params) if params else self.raw.execute(sql)

    def executemany(self, sql, batch):
        # This method is used for data INSERTs. Metadata/journal use execute() on this same connection.
        if self.prepared is None:
            self.prepared = self.connection.raw.cursor(prepared=True)
        for row in batch:
            parameters = tuple(b'' if isinstance(v, io.IOBase) and getattr(v, 'total_units', None) == 0 else v for v in row)
            self.prepared.execute(sql, parameters)
            for value in row:
                if isinstance(value, io.IOBase) and hasattr(value, 'fingerprint'):
                    value.fingerprint()  # Reject a driver that failed to consume a stream completely.

    def fetchone(self):
        row = self.raw.fetchone()
        return None if row is None else tuple(bytes(v) if isinstance(v, (bytearray, memoryview)) else v for v in row)

    def fetchall(self):
        return [tuple(bytes(v) if isinstance(v, (bytearray, memoryview)) else v for v in row) for row in self.raw.fetchall()]

    def close(self):
        try:
            if self.prepared is not None:
                self.prepared.close()
        finally:
            self.raw.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


class Connection:
    lob_streaming = True

    def __init__(self, raw):
        self.raw = raw

    def cursor(self, *args):
        # Legacy SSCursor positional argument is accepted; all reads here are unbuffered.
        return Cursor(self)

    def commit(self):
        self.raw.commit()

    def rollback(self):
        self.raw.rollback()

    def close(self):
        self.raw.close()


def connect(**kwargs):
    try:
        import mysql.connector
    except ImportError as exc:
        raise MigrationError('Instale mysql-connector-python fixado em requirements-lab.lock para lob-mode stream.') from exc
    # No C-extension-dependent behavior, reconnect, local file loading or buffered result sets.
    return Connection(mysql.connector.connect(use_pure=True, allow_local_infile=False, **kwargs))
