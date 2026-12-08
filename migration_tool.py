#!/usr/bin/env python3
"""YAML/phase front end integrated with the assessment-bound migration engine.

Adapted interface, not an executable copy of the supplied destructive legacy engine.
"""
import argparse
import os
from pathlib import Path
import sys

from migration_core import MigrationError, main as migrate


def load_config(path, environ=None):
    if environ is None:
        environ = os.environ
    try:
        import yaml
        cfg = yaml.safe_load(Path(path).read_text(encoding='utf-8-sig'))
    except ImportError as exc:
        raise MigrationError('Instale PyYAML pelo requirements-migration.txt.') from exc
    except Exception as exc:
        raise MigrationError('Não foi possível ler o YAML; confira a estrutura sem expor credenciais.') from exc
    if not isinstance(cfg, dict):
        raise MigrationError('Configuração YAML exige um mapa na raiz.')
    for key in ('oracle', 'mysql', 'migration', 'options', 'credentials', 'lab'):
        if key in cfg and not isinstance(cfg[key], dict):
            raise MigrationError('Seção YAML inválida: ' + key)
    oracle, mysql = cfg.get('oracle', {}), cfg.get('mysql', {})
    migration, credentials = cfg.get('migration', {}), cfg.get('credentials', {})
    if environ.get('ORACLE_USER'):
        environ.setdefault('ORA_USER', environ['ORACLE_USER'])
    defaults = {'MYSQL_HOST': mysql.get('host'), 'MYSQL_PORT': mysql.get('port', 3306),
                'MYSQL_DATABASE': migration.get('mysql_database'), 'MYSQL_SSL_CA': mysql.get('ssl_ca'),
                'ORA_USER': oracle.get('user', credentials.get('oracle_user')),
                'MYSQL_USER': mysql.get('user', credentials.get('mysql_admin_user'))}
    if oracle.get('dsn'):
        defaults['ORA_DSN'] = oracle['dsn']
    elif oracle.get('host') and oracle.get('service_name'):
        defaults['ORA_DSN'] = f"{oracle['host']}:{int(oracle.get('port', 1521))}/{oracle['service_name']}"
    for name, value in defaults.items():
        if value is not None:
            environ.setdefault(name, str(value))
    # Legacy environment aliases are accepted; passwords in YAML are never used.
    if environ.get('ORACLE_PASSWORD'):
        environ.setdefault('ORA_PASSWORD', environ['ORACLE_PASSWORD'])
    return cfg


def main(argv=None):
    parser = argparse.ArgumentParser(description='Interface YAML integrada ao migrador com assessment e retomada.')
    parser.add_argument('--config', '-c', type=Path, required=True)
    parser.add_argument('--schema', '-s')
    parser.add_argument('--database', '-d')
    parser.add_argument('--phase', '-p', default='compare', choices=['compare', 'assess', 'plan', 'generate', 'migrate', 'validate', 'report', 'all', 'apply', 'post-apply'])
    parser.add_argument('--work-dir', type=Path)
    parser.add_argument('--tables', '-t', nargs='+')
    parser.add_argument('--exclude', '-x', nargs='+', default=[])
    parser.add_argument('--delta-column', '--dc')
    parser.add_argument('--delta-from', '--df')
    parser.add_argument('--delta-to', '--dt')
    parser.add_argument('--table-filter', '--tf', action='append', default=[])
    parser.add_argument('--batch-size', '-b', type=int)
    parser.add_argument('--blob-batch-size', type=int)
    parser.add_argument('--lob-mode', choices=['bounded', 'stream'])
    parser.add_argument('--lob-chunk-bytes', type=int)
    parser.add_argument('--lob-max-bytes', type=int)
    parser.add_argument('--max-batch-bytes', type=int)
    parser.add_argument('--rawtochar', choices=['Y', 'N'])
    parser.add_argument('--parallel', '-j', type=int)
    parser.add_argument('--segments-per-table', type=int)
    parser.add_argument('--max-connections', type=int)
    parser.add_argument('--max-total-batch-bytes', type=int)
    parser.add_argument('--db-call-timeout-ms', type=int)
    parser.add_argument('--no-truncate', action='store_true', help='Já é a política padrão; não habilita append em tabela existente.')
    parser.add_argument('--profile', action='store_true')
    parser.add_argument('--inventory-owners', nargs='+')
    parser.add_argument('--inventory-limit', type=int)
    parser.add_argument('--diagnose-differences', action='store_true')
    parser.add_argument('--diagnostic-max-rows', type=int)
    parser.add_argument('--diagnostic-samples', type=int)
    parser.add_argument('--diagnostic-max-disk-bytes', type=int)
    parser.add_argument('--diagnostic-show-keys', action='store_true')
    parser.add_argument('--offline-confirmed', action='store_true')
    parser.add_argument('--resume', action='store_true')
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args(argv)
    try:
        cfg = load_config(args.config)
        if args.inventory_owners and args.phase not in ('assess', 'all'):
            raise MigrationError('inventory-owners exige assess/all; nao muda owners da carga.')
        if (args.diagnose_differences or args.diagnostic_show_keys) and args.phase not in ('validate', 'all'):
            raise MigrationError('Diagnostico exige validate/all.')
        opts = cfg.get('options', {})
        owner = args.schema or cfg.get('migration', {}).get('oracle_schema')
        if args.database:
            os.environ['MYSQL_DATABASE'] = args.database
        if args.phase in ('apply', 'post-apply'):
            raise MigrationError('Fases isoladas apply/post-apply foram substituídas por migrate, que exige assessment/plano e executa a ordem correta.')
        parallel = args.parallel if args.parallel is not None else opts.get('parallel_tables', 2)
        if not isinstance(parallel, int) or not 1 <= parallel <= 8:
            raise MigrationError('parallel_tables deve estar entre 1 e 8.')
        if args.resume and args.phase != 'migrate':
            raise MigrationError('--resume exige --phase migrate e o mesmo diretório/plano.')
        work = args.work_dir or Path(opts.get('work_dir', 'migration_work'))
        common = ['--work-dir', str(work), '--parallel', str(parallel)]
        segments = args.segments_per_table if args.segments_per_table is not None else opts.get('segments_per_table', 1)
        common += ['--segments-per-table', str(segments)]
        sizes = [('batch_size', '--batch-size', 500), ('blob_batch_size', '--blob-batch-size', 50),
                 ('max_batch_bytes', '--max-batch-bytes', 8 * 1024 * 1024),
                 ('max_connections', '--max-connections', 10),
                 ('max_total_batch_bytes', '--max-total-batch-bytes', 32 * 1024 * 1024),
                 ('db_call_timeout_ms', '--db-call-timeout-ms', 60000)]
        for field, flag, default in sizes:
            value = getattr(args, field)
            common += [flag, str(value if value is not None else opts.get(field, default))]
        if args.dry_run:
            if args.phase == 'all':
                print('Plano de fases: assess -> plan -> generate -> run -> validate. Nenhuma conexão ou gravação realizada.')
                return 0
            common.append('--dry-run')
        selection = []
        if args.phase in ('assess', 'compare', 'all'):
            if not owner:
                raise MigrationError('Informe --schema ou migration.oracle_schema no YAML.')
            selection = ['--owner', owner, '--tables', ','.join(args.tables) if args.tables else '*']
            excluded = args.exclude or opts.get('exclude_tables', [])
            if excluded:
                selection += ['--exclude', ','.join(excluded)]
            for field in ('delta_column', 'delta_from', 'delta_to'):
                value = getattr(args, field) or opts.get(field)
                if value:
                    selection += ['--' + field.replace('_', '-'), str(value)]
            configured_filters = opts.get('table_filters', {})
            if not isinstance(configured_filters, dict):
                raise MigrationError('options.table_filters deve mapear tabela para predicado simples.')
            for value in [f'{table}:{clause}' for table, clause in configured_filters.items()] + args.table_filter:
                selection += ['--table-filter', value]
            raw = args.rawtochar if args.rawtochar is not None else opts.get('raw_to_char', False)
            if raw not in (True, False, 'Y', 'N'):
                raise MigrationError('raw_to_char deve ser booleano ou Y/N.')
            selection += ['--rawtochar', 'Y' if raw is True or raw == 'Y' else 'N']
            if opts.get('preserve_case', True) is False:
                selection.append('--allow-case-folding')
            elif opts.get('preserve_case', True) is not True:
                raise MigrationError('preserve_case deve ser booleano.')
            if args.profile:
                selection.append('--profile')
            mode = args.lob_mode or opts.get('lob_mode', 'bounded')
            selection += ['--lob-mode', str(mode)]
            for field, default in [('lob_chunk_bytes', 65536), ('lob_max_bytes', 256*1024*1024)]:
                value = getattr(args, field)
                selection += ['--' + field.replace('_', '-'), str(value if value is not None else opts.get(field, default))]
        elif args.lob_mode or args.lob_chunk_bytes is not None or args.lob_max_bytes is not None:
            raise MigrationError('Politica LOB somente no assess; use plano original para carga/retomada.')
        elif args.tables or args.exclude or args.delta_column or args.delta_from or args.delta_to or args.table_filter or args.rawtochar:
            raise MigrationError('Mude seleção/filtros/UUID somente em --phase assess; gere novo plano antes da carga.')
        sequence = ['assess', 'plan', 'generate', 'run', 'validate'] if args.phase == 'all' else [('run' if args.phase == 'migrate' else args.phase)]
        for command in sequence:
            parameters = [command] + common
            if command in ('assess', 'compare'):
                parameters += selection
            if command == 'assess':
                if args.inventory_owners:
                    parameters += ['--inventory-owners', ','.join(args.inventory_owners)]
                if args.inventory_limit is not None:
                    parameters += ['--inventory-limit', str(args.inventory_limit)]
            if command == 'validate':
                if args.diagnose_differences:
                    parameters += ['--diagnose-differences']
                if args.diagnostic_show_keys:
                    parameters += ['--diagnostic-show-keys']
                for field in ('diagnostic_max_rows', 'diagnostic_samples', 'diagnostic_max_disk_bytes'):
                    value = getattr(args, field)
                    if value is not None:
                        parameters += ['--' + field.replace('_', '-'), str(value)]
            if command == 'run':
                if args.offline_confirmed:
                    parameters.append('--offline-confirmed')
                if args.resume:
                    parameters.append('--resume')
            code = migrate(parameters)
            if code:
                return code
        return 0
    except MigrationError as exc:
        print('Bloqueado: ' + str(exc), file=sys.stderr)
        return 2
    except (TypeError, ValueError, KeyError):
        print('Bloqueado: configuração inválida. Revise tipos e campos do YAML.', file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
