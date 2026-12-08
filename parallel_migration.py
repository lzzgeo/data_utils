"""Bounded table-level concurrency. Only the coordinator writes local reports."""
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from contextlib import contextmanager
import queue
import threading

import migration_core as core


class WorkerCancelled(core.MigrationError):
    pass


class ParallelLoadError(RuntimeError):
    def __init__(self, table_errors, pending_tables):
        super().__init__('Carga paralela falhou; consulte os erros por tabela e retome com o mesmo plano.')
        self.table_errors = table_errors
        self.pending_tables = pending_tables


def resources(args, table_count, packet_limit):
    requested = int(getattr(args, 'parallel', 1))
    if not 1 <= requested <= 8 or table_count < 1:
        raise core.MigrationError('parallel deve estar entre 1 e 8 e a selecao nao pode ser vazia.')
    workers = min(requested, table_count)
    required_connections = 2 if workers == 1 else 2 + workers * 2
    maximum_connections = int(getattr(args, 'max_connections', 10))
    total_bytes = int(getattr(args, 'max_total_batch_bytes', 32 * 1024 * 1024))
    per_worker = min(int(args.max_batch_bytes), int(packet_limit) // 4, total_bytes // (2 * workers))
    if required_connections > maximum_connections:
        raise core.MigrationError('Limite de conexoes insuficiente: requer ' + str(required_connections) + ' simultaneas.')
    if per_worker < 1024:
        raise core.MigrationError('Orcamento global/packet insuficiente para os workers solicitados.')
    return dict(requested_workers=requested, workers=workers, max_connections=maximum_connections,
                required_connections=required_connections, payload_bytes_per_worker=per_worker,
                max_total_batch_bytes=total_bytes, max_inflight_payload_estimate=2 * workers * per_worker,
                budget_note='2x payload por worker; nao e limite de RSS: drivers/Python/LOBs tem overhead adicional.')


class FairTableQueue:
    """One lane prefers large estimates; remaining lanes prefer small tables."""
    def __init__(self, tables):
        def estimate(table):
            return int(table.get('num_rows') or 0) * max(int(table.get('avg_row_len') or 1), 1)
        self.tables = sorted(tables, key=lambda t: (estimate(t), t['table_name']))

    def take(self, lane):
        if not self.tables:
            return None
        return self.tables.pop(-1 if lane == 0 else 0)


def connection_id(target):
    with target.cursor() as cur:
        cur.execute('SELECT CONNECTION_ID()')
        return int(cur.fetchone()[0])


def coordinator_lock_name(schema):
    return 'ora2mysql:' + core.fingerprint(schema)[:48]


@contextmanager
def table_lock(target, schema, table):
    name = 'ora2mysql:table:' + core.fingerprint([schema, table])[:45]
    with target.cursor() as cur:
        cur.execute('SELECT GET_LOCK(%s,0)', (name,))
        if cur.fetchone()[0] != 1:
            raise core.MigrationError('Outro worker ainda possui a tabela: ' + table)
    try:
        yield
    finally:
        try:
            with target.cursor() as cur:
                cur.execute('SELECT RELEASE_LOCK(%s)', (name,))
        except Exception:
            pass


def check_control(target, schema, expected_owner, cancel):
    if cancel.is_set():
        raise WorkerCancelled('Worker interrompido no limite do bloco; checkpoint anterior preservado.')
    with target.cursor() as cur:
        cur.execute('SELECT IS_USED_LOCK(%s)', (coordinator_lock_name(schema),))
        owner = cur.fetchone()[0]
    if owner != expected_owner:
        raise core.MigrationError('Coordenador perdeu o lock; worker interrompido antes de confirmar novo bloco.')


def load_tables(args, assessment, report, target, binding, on_event, on_complete, limits):
    """All callbacks run on this coordinator thread; workers communicate via Queue."""
    from migration_options import has_lob
    import reliable_migration as engine
    tables = FairTableQueue(assessment['source']['tables'])
    messages = queue.SimpleQueue()
    cancelled = threading.Event()
    schema = assessment['target']['schema']
    owner_id = connection_id(target)
    errors, pending, interrupted = [], {}, None
    failed = False

    def emit(kind, table, **fields):
        messages.put((kind, table, fields))

    def worker(table, lane):
        name = table['table_name']
        emit('worker_started', name, worker_id=lane)
        try:
            from lob_streaming import backend_options
            with core.connections(**backend_options(assessment)) as (source, destination):
                source.call_timeout = int(getattr(args, 'db_call_timeout_ms', 60000))
                if not engine.same_identity(engine.environment_identity(source, destination), report['identity']):
                    raise core.MigrationError('Worker conectado a outro ambiente.')
                journal = engine.Journal(destination, schema, report['journal'])
                if journal.get('run') != binding:
                    raise core.MigrationError('Worker encontrou journal de outra execucao.')
                destination.rollback()  # End snapshot opened by the binding read.
                with table_lock(destination, schema, name):
                    def guard():
                        check_control(destination, schema, owner_id, cancelled)
                    guard.cancelled = cancelled.is_set
                    guard()
                    with destination.cursor() as cur:
                        cur.execute('SELECT @@max_allowed_packet')
                        packet = int(cur.fetchone()[0])
                    payload = min(limits['payload_bytes_per_worker'], packet // 4)
                    if payload < 1024:
                        raise core.MigrationError('Packet insuficiente na conexao do worker.')
                    batch = min(args.batch_size, getattr(args, 'blob_batch_size', 50)) if has_lob(table) else args.batch_size
                    state = engine.copy_table(source, destination, journal, table, assessment['source']['owner'], schema,
                        report['snapshot_scn'], batch, payload,
                        lambda kind, table, **fields: emit(kind, table, worker_id=lane, **fields), control=guard)
            emit('worker_finished', name, worker_id=lane)
            return state
        except BaseException as exc:
            emit('worker_failed', name, worker_id=lane, **engine.safe_error(exc))
            raise

    def drain():
        nonlocal failed
        while True:
            try:
                kind, table, fields = messages.get_nowait()
            except queue.Empty:
                break
            if kind == 'worker_failed':
                failed = True
            on_event(kind, table, **fields)

    pool = ThreadPoolExecutor(max_workers=limits['workers'], thread_name_prefix='migration')
    try:
        for lane in range(limits['workers']):
            table = tables.take(lane)
            if table:
                pending[pool.submit(worker, table, lane)] = (table, lane)
        while pending:
            done, _ = wait(pending, timeout=0.05, return_when=FIRST_COMPLETED)
            drain()
            available = []
            for future in done:
                table, lane = pending.pop(future)
                try:
                    state = future.result()
                except (KeyboardInterrupt, SystemExit):
                    raise
                except Exception as exc:
                    failed = True
                    errors.append(dict(table=table['table_name'], **engine.safe_error(exc)))
                else:
                    on_complete(table, state)
                available.append(lane)
            # Do not dispatch new tables after any observed failure. In-flight jobs finish.
            if not failed:
                for lane in sorted(available):
                    table = tables.take(lane)
                    if table:
                        pending[pool.submit(worker, table, lane)] = (table, lane)
    except BaseException as exc:
        cancelled.set()
        interrupted = exc
    finally:
        pool.shutdown(wait=True, cancel_futures=True)
        drain()
    if interrupted:
        raise interrupted
    if errors:
        raise ParallelLoadError(errors, [t['table_name'] for t in tables.tables])
