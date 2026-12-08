#!/usr/bin/env python3
"""Lab readiness, offline self-tests and explicitly enabled real integration runs."""
import argparse
from contextlib import redirect_stdout, redirect_stderr
import datetime as dt
import importlib
import importlib.metadata
import io
import json
import os
from pathlib import Path
import platform
import sys
import unittest

import migration_core as core
from migration_tool import load_config

ROOT = Path(__file__).resolve().parent
OFFLINE_SUITES = ['test_migration', 'test_reliability', 'test_tool_features', 'test_lab', 'test_simulated_data', 'test_parallel', 'test_enhancements', 'test_segments', 'test_lob_streaming']


def runtime_checks():
    checks = [dict(name='python_3_11_plus', pass_=sys.version_info >= (3, 11), version=platform.python_version())]
    for package, module in [('oracledb', 'oracledb'), ('PyMySQL', 'pymysql'), ('PyYAML', 'yaml'), ('mysql-connector-python', 'mysql.connector')]:
        try:
            imported = importlib.import_module(module)
            version = importlib.metadata.version(package)
            checks.append(dict(name=package, pass_=True, version=version))
            if package == 'oracledb':
                checks.append(dict(name='decimal_fetch_support', pass_=hasattr(imported.defaults, 'fetch_decimals')))
        except ImportError:
            checks.append(dict(name=package, pass_=False, reason='dependency_missing'))
    return checks


def doctor(config=None, connect=False):
    checks = runtime_checks()
    report = {'checked_at': dt.datetime.now(dt.timezone.utc).isoformat(), 'checks': checks,
              'connection_tested': False, 'database_writes_tested': False,
              'scope': 'runtime_only' if config is None else 'runtime_and_configuration'}
    cfg = None
    if config:
        cfg = load_config(config)
        for name in ['ORA_DSN', 'ORA_USER', 'ORA_PASSWORD', 'MYSQL_HOST', 'MYSQL_DATABASE', 'MYSQL_USER', 'MYSQL_PASSWORD', 'MYSQL_SSL_CA']:
            checks.append(dict(name=name, pass_=bool(os.environ.get(name)), reason='value_present' if os.environ.get(name) else 'missing'))
        certificate = os.environ.get('MYSQL_SSL_CA')
        checks.append(dict(name='mysql_ca_file', pass_=bool(certificate and Path(certificate).is_file())))
        checks.append(dict(name='oracle_schema', pass_=bool(cfg.get('migration', {}).get('oracle_schema'))))
    if connect and not config:
        raise core.MigrationError('--connect exige --config.')
    if connect and all(x['pass_'] for x in checks):
        from reliable_migration import environment_identity
        from lob_streaming import backend_options
        with core.connections(**backend_options({'options': cfg.get('options', {})})) as (source, target):
            source.call_timeout = 60000
            identity = environment_identity(source, target)
            owner = cfg['migration']['oracle_schema']
            core.identifier(owner)
            tables = cfg.get('lab', {}).get('tables', ['M2M_PARENT', 'M2M_CHILD'])
            if not isinstance(tables, list) or not tables:
                raise core.MigrationError('lab.tables deve ser uma lista nao vazia.')
            assessment = core.collect(source, target, owner, tables)
            from migration_options import apply_options
            apply_options(assessment, dict(raw_to_uuid=cfg.get('options', {}).get('raw_to_char') in (True, 'Y'),
                                          preserve_case=cfg.get('options', {}).get('preserve_case', True),
                                          lob_mode=cfg.get('options', {}).get('lob_mode', 'bounded'),
                                          lob_chunk_bytes=cfg.get('options', {}).get('lob_chunk_bytes', 65536),
                                          lob_max_bytes=cfg.get('options', {}).get('lob_max_bytes', 256*1024*1024)))
            execution_plan = core.plan(assessment)
            checks.append(dict(name='supported_schema_and_target', pass_=execution_plan['ready'],
                               blockers=execution_plan['blockers']))
            from parallel_migration import resources
            from types import SimpleNamespace
            options = cfg.get('options', {})
            report['execution_resources'] = resources(SimpleNamespace(
                parallel=options.get('parallel_tables', 2), max_connections=options.get('max_connections', 10),
                max_batch_bytes=options.get('max_batch_bytes', 8*1024*1024),
                max_total_batch_bytes=options.get('max_total_batch_bytes', 32*1024*1024)),
                len(tables), assessment['target'].get('max_allowed_packet', 16*1024*1024))
            scn = core.query(source, 'SELECT current_scn FROM v$database')[0]['current_scn']
            for table in tables:
                core.identifier(table)
                core.query(source, f'SELECT COUNT(*) checked_rows FROM (SELECT 1 FROM {core.quoted(owner,"oracle")}.{core.quoted(table,"oracle")} AS OF SCN :scn WHERE ROWNUM <= 1)', {'scn': scn})
            existing = {x.casefold() for x in assessment['target']['existing_tables']}
            checks.append(dict(name='target_fixture_names_absent', pass_=not existing.intersection(t.casefold() for t in tables)))
            report.update(identity=identity, connection_tested=True, scope='connected_readonly_preflight',
                          source_tables=tables, flashback_current_scn_tested=True)
            target.rollback()
    report['pass'] = all(x['pass_'] for x in checks)
    report['next_step'] = ('Configure e execute o preflight conectado; bancos nao foram testados.' if not report['connection_tested']
                           else 'Preflight de leitura concluido. Permissoes de escrita/DDL e retomada ainda exigem o teste de integracao.')
    return report


def run_tests(output, live=False):
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    # Import the real integration suite only when explicitly requested.
    suites = ['test_integration'] if live else OFFLINE_SUITES
    previous = os.environ.pop('MIGRATOR_LAB', None) if not live else None
    stream = io.StringIO()
    try:
        with redirect_stdout(stream), redirect_stderr(stream):
            suite = unittest.defaultTestLoader.loadTestsFromNames(suites)
            result = unittest.TextTestRunner(stream=stream, verbosity=2).run(suite)
    finally:
        if not live and previous is not None:
            os.environ['MIGRATOR_LAB'] = previous
    (output / 'tests.txt').write_text(stream.getvalue(), encoding='utf-8')
    report = dict(at=dt.datetime.now(dt.timezone.utc).isoformat(), mode='real_integration' if live else 'offline_selftest',
                  tests=result.testsRun, failures=len(result.failures), errors=len(result.errors), skipped=len(result.skipped),
                  pass_=result.wasSuccessful() and result.testsRun > 0 and (not live or not result.skipped),
                  live_suite_requested=live,
                  real_database_integration_passed=live and result.testsRun > 0 and not result.skipped and result.wasSuccessful())
    core.write_json(output / 'tests.json', report)
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description='Preparacao e homologacao do laboratorio Oracle -> MySQL.')
    parser.add_argument('command', choices=['doctor', 'selftest', 'integration'])
    parser.add_argument('--config', type=Path)
    parser.add_argument('--connect', action='store_true')
    parser.add_argument('--output', type=Path)
    parser.add_argument('--confirm-lab', action='store_true')
    parser.add_argument('--prompt-passwords', action='store_true', help='Solicita senhas sem eco no terminal; nao grava no disco.')
    args = parser.parse_args(argv)
    try:
        if args.prompt_passwords:
            if not sys.stdin.isatty() or not args.config or args.command == 'selftest':
                raise core.MigrationError('--prompt-passwords exige terminal interativo, config e doctor/integration.')
            import getpass
            for name in ('ORA_PASSWORD', 'MYSQL_PASSWORD'):
                if not os.environ.get(name):
                    os.environ[name] = getpass.getpass(name + ': ')
        if args.command == 'doctor':
            report = doctor(args.config, args.connect)
            destination = args.output or ROOT / 'lab-results' / 'readiness.json'
            core.write_json(destination, report)
            print(json.dumps({'pass': report['pass'], 'scope': report['scope'], 'report': str(destination)}))
            return 0 if report['pass'] else 2
        output = args.output or ROOT / 'lab-results' / (args.command + '-' + dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%S%fZ'))
        if args.command == 'integration':
            if not args.confirm_lab or not args.config:
                raise core.MigrationError('Integracao real exige --config e --confirm-lab; use somente schemas descartaveis.')
            cfg = load_config(args.config)
            if not os.environ.get('MYSQL_DATABASE', '').lower().startswith('migrator_lab'):
                raise core.MigrationError('Database de laboratorio deve comecar com migrator_lab.')
            if (output / 'migration' / 'run.json').exists():
                raise core.MigrationError('Diretorio ja tem execucao. Preserve evidencias e escolha outro laboratorio vazio.')
            tables = cfg.get('lab', {}).get('tables', ['M2M_PARENT', 'M2M_CHILD'])
            if not isinstance(tables, list) or not tables:
                raise core.MigrationError('lab.tables deve ser uma lista nao vazia.')
            os.environ.update(MIGRATOR_LAB='I_ACCEPT_LAB_WRITES', MIGRATOR_LAB_OWNER=cfg['migration']['oracle_schema'],
                              MIGRATOR_LAB_TABLES=','.join(tables), MIGRATOR_LAB_WORK_DIR=str(output / 'migration'),
                              MIGRATOR_LAB_RAW_UUID='1' if cfg.get('options', {}).get('raw_to_char') in (True, 'Y') else '0',
                              MIGRATOR_LAB_PARALLEL=str(cfg.get('options', {}).get('parallel_tables', 2)),
                              MIGRATOR_LAB_MAX_CONNECTIONS=str(cfg.get('options', {}).get('max_connections', 10)),
                              MIGRATOR_LAB_TOTAL_BYTES=str(cfg.get('options', {}).get('max_total_batch_bytes', 33554432)),
                              MIGRATOR_LAB_BATCH_BYTES=str(cfg.get('options', {}).get('max_batch_bytes', 8388608)),
                              MIGRATOR_LAB_CALL_TIMEOUT=str(cfg.get('options', {}).get('db_call_timeout_ms', 60000)),
                              MIGRATOR_LAB_LOB_ROWS=str(cfg.get('options', {}).get('blob_batch_size', 50)),
                              MIGRATOR_LAB_LOB_MODE=str(cfg.get('options', {}).get('lob_mode', 'bounded')),
                              MIGRATOR_LAB_LOB_CHUNK=str(cfg.get('options', {}).get('lob_chunk_bytes', 65536)),
                              MIGRATOR_LAB_LOB_MAX=str(cfg.get('options', {}).get('lob_max_bytes', 256*1024*1024)),
                              MIGRATOR_LAB_ALLOW_CASE_FOLDING='1' if cfg.get('options', {}).get('preserve_case', True) is False else '0')
        report = run_tests(output, live=args.command == 'integration')
        print(json.dumps(report, ensure_ascii=True))
        return 0 if report['pass_'] else 1
    except Exception as exc:
        from reliable_migration import safe_error
        detail = {'pass': False, 'error_type': type(exc).__name__, 'hint': safe_error(exc)['hint']}
        # Own validation errors contain only controlled messages, never driver data.
        if isinstance(exc, core.MigrationError):
            detail['hint'] = str(exc)
        destination = args.output or ROOT / 'lab-results' / 'failure.json'
        if destination.suffix.lower() != '.json':
            destination = destination / 'failure.json'
        core.write_json(destination, detail)
        print(json.dumps(detail, ensure_ascii=True), file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
