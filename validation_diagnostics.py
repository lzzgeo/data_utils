"""Bounded, disk-backed, unordered PK comparison. No row values stored by default."""
from contextlib import closing
import hashlib
import hmac
import json
from pathlib import Path
import secrets
import sqlite3
import tempfile

from migration_core import MigrationError, value_token, quoted


def compare_rows(source_rows, target_rows, columns, keys, *, max_rows=100000,
                 max_samples=20, max_disk_bytes=64*1024*1024, show_keys=False, temp_dir=None):
    if not 1 <= max_rows <= 10000000 or not 1 <= max_samples <= 1000 or max_disk_bytes < 65536:
        raise MigrationError('Limites invalidos para diagnostico.')
    if not keys:
        return dict(status='unsupported', complete=False, reason='primary_key_required', samples=[])
    positions = [columns.index(key) for key in keys]
    secret = secrets.token_bytes(32)
    def token(value):
        raw = json.dumps(value, ensure_ascii=False, separators=(',', ':')).encode()
        return hmac.new(secret, raw, hashlib.sha256).hexdigest()
    result = dict(status='complete', complete=True, scanned_source=0, scanned_target=0,
                  counts={'missing_target': 0, 'missing_source': 0, 'column_difference': 0},
                  samples=[], keys_disclosed=show_keys, key_fingerprints='Ephemeral HMAC; differ between diagnostic runs.')
    with tempfile.TemporaryDirectory(prefix='m2m-diagnostic-', dir=temp_dir) as folder:
        path = Path(folder) / 'hashes.sqlite'
        with closing(sqlite3.connect(path)) as db:
            db.execute('PRAGMA journal_mode=OFF')
            db.execute('PRAGMA temp_store=MEMORY')
            db.execute('PRAGMA cache_size=-2048')
            db.execute('PRAGMA max_page_count=' + str(max_disk_bytes // 4096))
            for side, rows in [('source', source_rows), ('target', target_rows)]:
                db.execute('CREATE TABLE ' + side + ' (k TEXT PRIMARY KEY, c TEXT NOT NULL, display TEXT)')
                for count, row in enumerate(rows, 1):
                    if count > max_rows:
                        result.update(status='limit_reached', complete=False, reason='max_rows_per_side')
                        return result
                    values = [value_token(v) for v in row]
                    if len(values) != len(columns) or any(values[p] == ['null'] for p in positions):
                        raise MigrationError('Linha/chave invalida durante diagnostico.')
                    key = [values[p] for p in positions]
                    try:
                        db.execute('INSERT INTO ' + side + ' VALUES (?,?,?)',
                                   (token(key), json.dumps([token(v) for v in values]), json.dumps(key) if show_keys else None))
                    except sqlite3.IntegrityError as exc:
                        raise MigrationError('Chave duplicada/canonica ambigua durante diagnostico: ' + side) from exc
                    except sqlite3.OperationalError as exc:
                        if getattr(exc, 'sqlite_errorcode', None) == sqlite3.SQLITE_FULL:
                            result.update(status='limit_reached', complete=False, reason='max_disk_bytes')
                            return result
                        raise
                    result['scanned_' + side] = count
                db.commit()
            sql = ('SELECT s.k,s.c,t.c,s.display,t.display FROM source s LEFT JOIN target t ON s.k=t.k '
                   'WHERE t.k IS NULL OR s.c<>t.c UNION ALL '
                   'SELECT t.k,NULL,t.c,NULL,t.display FROM target t LEFT JOIN source s ON s.k=t.k WHERE s.k IS NULL')
            for key, src, dst, display_s, display_t in db.execute(sql):
                kind = 'missing_source' if src is None else 'missing_target' if dst is None else 'column_difference'
                result['counts'][kind] += 1
                if len(result['samples']) < max_samples:
                    changed = [name for name, a, b in zip(columns, json.loads(src), json.loads(dst)) if a != b] if src and dst else []
                    sample = dict(kind=kind, key_fingerprint=key, columns=changed)
                    if show_keys:
                        sample['key'] = json.loads(display_s or display_t)
                    result['samples'].append(sample)
    result['matches'] = not any(result['counts'].values())
    result['samples_truncated'] = sum(result['counts'].values()) > len(result['samples'])
    return result


def diagnose_table(source, target, table, owner, schema, scn, args):
    from pymysql.cursors import SSCursor
    from reliable_migration import source_select, bounded_row
    from migration_options import transform_row
    if not table.get('primary_key'):
        return dict(status='unsupported', complete=False, reason='primary_key_required', samples=[])
    columns = [c['column_name'] for c in table['columns']]
    sql, binds = source_select(table, owner, scn)
    cap = getattr(args, 'diagnostic_max_rows', 100000) + 1
    sql = 'SELECT * FROM (' + sql + ') WHERE ROWNUM <= :diagnostic_cap'
    binds['diagnostic_cap'] = cap
    if table.get('lob_stream'):
        from lob_streaming import source_fingerprint_rows, target_rows
        with closing(source.cursor()) as reader:
            reader.arraysize, reader.prefetchrows = 1, 0
            reader.execute(sql, binds)
            return compare_rows(source_fingerprint_rows(reader, target, table, args.max_batch_bytes),
                                target_rows(target, table, schema, args.max_batch_bytes, row_limit=cap),
                                columns, table['primary_key'], max_rows=cap-1,
                                max_samples=getattr(args, 'diagnostic_samples', 20),
                                max_disk_bytes=getattr(args, 'diagnostic_max_disk_bytes', 64*1024*1024),
                                show_keys=getattr(args, 'diagnostic_show_keys', False), temp_dir=args.work_dir)
    # No ordering assumption across Oracle/MySQL collations; canonical keys indexed on disk.
    with closing(source.cursor()) as reader, closing(target.cursor(SSCursor)) as writer:
        reader.arraysize, reader.prefetchrows = 1, 0
        reader.execute(sql, binds)
        writer.execute('SELECT ' + ','.join(quoted(c, 'mysql') for c in columns) +
                       ' FROM ' + quoted(schema, 'mysql') + '.' + quoted(table['table_name'], 'mysql') + ' LIMIT %s', (cap,))
        def rows(cursor, transform=False):
            while True:
                row = cursor.fetchone()
                if row is None:
                    return
                row, _ = bounded_row(row, args.max_batch_bytes)
                yield transform_row(table, row) if transform else row
        return compare_rows(rows(reader, True), rows(writer), columns, table['primary_key'],
                            max_rows=getattr(args, 'diagnostic_max_rows', 100000),
                            max_samples=getattr(args, 'diagnostic_samples', 20),
                            max_disk_bytes=getattr(args, 'diagnostic_max_disk_bytes', 64*1024*1024),
                            show_keys=getattr(args, 'diagnostic_show_keys', False), temp_dir=args.work_dir)
