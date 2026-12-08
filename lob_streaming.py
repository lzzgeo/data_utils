"""Bounded LOB source streams and chunked destination verification, opt-in only."""
from dataclasses import dataclass
import decimal
import hashlib
import io

from migration_core import MigrationError, Digest, quoted, value_token


LOB_TYPES = ('BLOB', 'CLOB', 'NCLOB')


@dataclass(frozen=True)
class LobFingerprint:
    kind: str
    size_bytes: int
    sha256: str


def policy(table):
    return table.get('lob_stream')


def backend_options(assessment):
    return {'backend': 'connector'} if (assessment or {}).get('options', {}).get('lob_mode') == 'stream' else {}


class RowBudget:
    def __init__(self, maximum):
        self.maximum, self.used = maximum, 0

    def add(self, size):
        if size < 0 or self.used + size > self.maximum:
            raise MigrationError('LOBs do registro excedem limite configurado/packet; nenhum truncamento realizado.')
        self.used += size


class OracleLobStream(io.RawIOBase):
    """Oracle UCS-2 offsets -> bounded UTF-8 bytes; binary protocol consumes read(size)."""
    def __init__(self, lob, kind, chunk_bytes, budget, cancel=None):
        super().__init__()
        if kind not in LOB_TYPES or chunk_bytes < 4:
            raise MigrationError('Tipo/tamanho de bloco LOB invalido.')
        self.lob, self.kind, self.chunk_bytes, self.budget, self.cancel = lob, kind, chunk_bytes, budget, cancel
        self.total_units, self.offset = int(lob.size()), 1
        self.buffer, self.hasher, self.size_bytes = b'', hashlib.sha256(), 0
        if self.total_units < 0 or self.total_units > budget.maximum:
            raise MigrationError('LOB excede limite minimo de bytes do registro.')
        self.finished = self.total_units == 0

    def readable(self):
        return True

    def _piece(self):
        if self.cancel and self.cancel():
            raise MigrationError('Transferencia LOB cancelada; registro incompleto deve ser revertido.')
        remaining = self.total_units - self.offset + 1
        if remaining <= 0:
            self.finished = True
            return b''
        text = self.kind != 'BLOB'
        amount = min(remaining, max(2, self.chunk_bytes // 4) if text else self.chunk_bytes)
        try:
            value = self.lob.read(self.offset, amount)
        except UnicodeDecodeError:
            # A UCS-2 window may end halfway through a supplemental character.
            # Retry only that boundary, never retry Oracle/network/snapshot errors.
            if not text or amount < 2:
                raise
            value = self.lob.read(self.offset, amount - 1)
        if text:
            if not isinstance(value, str):
                raise MigrationError('CLOB/NCLOB nao retornou texto Unicode.')
            if value and 0xD800 <= ord(value[-1]) <= 0xDBFF:
                value = value[:-1]
            # Strict encoding rejects invalid/unpaired surrogates, never replaces data.
            units = len(value.encode('utf-16-le')) // 2
            data = value.encode('utf-8')
        else:
            if not isinstance(value, bytes):
                raise MigrationError('BLOB nao retornou bytes.')
            units, data = len(value), value
        if not units or units > remaining or units > amount + 1 or len(data) > self.chunk_bytes + 4:
            raise MigrationError('Leitura LOB incompleta/inconsistente; checkpoint nao avancado.')
        self.budget.add(len(data))
        self.offset += units
        self.hasher.update(data)
        self.size_bytes += len(data)
        return data

    def read(self, size=-1):
        if self.closed:
            raise ValueError('closed LOB stream')
        # read() without a size still returns only a bounded chunk, never the entire LOB.
        size = self.chunk_bytes if size is None or size < 0 else min(size, self.chunk_bytes)
        if not size:
            return b''
        if not self.buffer and not self.finished:
            self.buffer = self._piece()
        output, self.buffer = self.buffer[:size], self.buffer[size:]
        if self.offset > self.total_units and not self.buffer:
            self.finished = True
        return output

    def fingerprint(self):
        if not self.finished or self.buffer:
            raise MigrationError('Driver nao consumiu o LOB integralmente.')
        return LobFingerprint('bytes' if self.kind == 'BLOB' else 'text', self.size_bytes, self.hasher.hexdigest())


def stream_batches(reader, target, table, max_bytes, control=None):
    from reliable_migration import bounded_row
    if getattr(target, 'lob_streaming', False) is not True:
        raise MigrationError('lob-mode stream exige adaptador Connector e a mesma conexao do journal.')
    with target.cursor() as cur:
        cur.execute('SELECT @@max_allowed_packet')
        packet = int(cur.fetchall()[0][0])
    chunk = min(policy(table)['chunk_bytes'], max_bytes // 16, max(0, packet - 65536) // 16)
    if chunk < 1024:
        raise MigrationError('Orcamento insuficiente para streaming LOB.')
    ordinary = [i for i,c in enumerate(table['columns']) if c['data_type'] not in LOB_TYPES]
    while True:
        raw = reader.fetchone()
        if raw is None:
            return
        _, base_size = bounded_row([raw[i] for i in ordinary], max_bytes // 2)
        budget = RowBudget(min(policy(table)['max_bytes_per_row'], packet - base_size - 65536))
        if budget.maximum < 0:
            raise MigrationError('Packet insuficiente para o registro.')
        row = list(raw)
        for i,col in enumerate(table['columns']):
            if col['data_type'] in LOB_TYPES and row[i] is not None:
                if not hasattr(row[i], 'read') or not hasattr(row[i], 'size'):
                    raise MigrationError('Streaming requer locator Oracle; mantenha fetch_lobs=True.')
                row[i] = OracleLobStream(row[i], col['data_type'], chunk, budget, getattr(control, 'cancelled', None))
        yield [tuple(row)], base_size  # Exactly one complete record per transaction.


def streamed_bytes(batch):
    return sum(v.size_bytes for row in batch for v in row if isinstance(v, OracleLobStream))


def target_rows(target, table, schema, max_bytes, row_limit=None, only_key=None):
    """Keyset reads of scalar/length metadata; LOB data requested via binary SUBSTRING."""
    from reliable_migration import bounded_row, resumable_key
    key = resumable_key(table)
    if not key:
        raise MigrationError('Validacao LOB streaming exige PK NUMBER simples.')
    ref = quoted(schema, 'mysql') + '.' + quoted(table['table_name'], 'mysql')
    columns = table['columns']
    key_pos = [c['column_name'] for c in columns].index(key)
    selections = [f'OCTET_LENGTH({quoted(c["column_name"], "mysql")})' if c['data_type'] in LOB_TYPES else quoted(c['column_name'], 'mysql') for c in columns]
    chunk = min(policy(table)['chunk_bytes'], max_bytes // 16)
    if chunk < 1024:
        raise MigrationError('Orcamento insuficiente para validacao LOB.')
    last, emitted = None, 0
    while True:
        sql = 'SELECT ' + ','.join(selections) + ' FROM ' + ref
        params = ()
        if only_key is not None:
            sql += ' WHERE ' + quoted(key, 'mysql') + ' = %s'
            params = (only_key,)
        elif last is not None:
            sql += ' WHERE ' + quoted(key, 'mysql') + ' > %s'
            params = (last,)
        sql += ' ORDER BY ' + quoted(key, 'mysql') + ' LIMIT 1'
        with target.cursor() as cur:
            cur.execute(sql, params)
            values = cur.fetchall()  # LIMIT 1: consume EOF before issuing chunk queries on same connection.
        if not values:
            break
        row = list(values[0])
        bounded_row([v for c,v in zip(columns,row) if c['data_type'] not in LOB_TYPES], max_bytes // 2)
        last = row[key_pos]
        total = 0
        for i,col in enumerate(columns):
            if col['data_type'] not in LOB_TYPES or row[i] is None:
                continue
            length = int(row[i]); total += length
            if length < 0 or total > policy(table)['max_bytes_per_row']:
                raise MigrationError('LOB de destino excede limite da politica.')
            hasher, offset = hashlib.sha256(), 1
            while offset <= length:
                amount = min(chunk, length - offset + 1)
                with target.cursor() as cur:
                    cur.execute('SELECT SUBSTRING(CAST(' + quoted(col['column_name'], 'mysql') + ' AS BINARY),%s,%s) FROM ' + ref +
                                ' WHERE ' + quoted(key, 'mysql') + '=%s', (offset, amount, last))
                    parts = cur.fetchall()
                if len(parts) != 1 or not isinstance(parts[0][0], (bytes, bytearray)) or len(parts[0][0]) != amount:
                    raise MigrationError('Parte LOB de destino ausente/inconsistente.')
                hasher.update(parts[0][0]); offset += amount
            row[i] = LobFingerprint('bytes' if col['data_type'] == 'BLOB' else 'text', length, hasher.hexdigest())
        yield tuple(row)
        emitted += 1
        if only_key is not None or row_limit is not None and emitted >= row_limit:
            return


def target_digest(target, table, schema, max_bytes):
    digest = Digest()
    for row in target_rows(target, table, schema, max_bytes):
        digest.add(row)
    return digest.report()


def source_fingerprint_rows(reader, target, table, max_bytes):
    from migration_options import transform_row
    for batch, _ in stream_batches(reader, target, table, max_bytes):
        row = list(transform_row(table, batch[0]))
        for i,value in enumerate(row):
            if isinstance(value, OracleLobStream):
                while value.read():
                    pass
                row[i] = value.fingerprint()
        yield tuple(row)


def verify_row(target, table, schema, row, max_bytes):
    key_pos = [c['column_name'] for c in table['columns']].index(table['primary_key'][0])
    observed = list(target_rows(target, table, schema, max_bytes, only_key=row[key_pos]))
    if len(observed) != 1 or [value_token(v) for v in observed[0]] != [value_token(v) for v in row]:
        raise MigrationError('Validacao incremental do registro LOB falhou; linha/checkpoint revertidos.')
