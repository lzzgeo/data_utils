"""One writer per local working directory. No stale PID lock after crashes."""
from contextlib import contextmanager
import os
from migration_core import MigrationError


@contextmanager
def workspace_lock(path):
    path.mkdir(parents=True, exist_ok=True)
    stream = (path / '.workspace.lock').open('a+b')
    locked = False
    try:
        if stream.seek(0, 2) == 0:
            stream.write(b'0')
            stream.flush()
        stream.seek(0)
        try:
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            locked = True
        except OSError as exc:
            raise MigrationError('Outra execução está usando esta pasta de trabalho.') from exc
        yield
    finally:
        if locked:
            stream.seek(0)
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
        stream.close()
