"""Offline SQL conversion previews. Never connects, applies DDL, or approves semantics."""
import argparse
import hashlib
from pathlib import Path
import sys
import logging
from contextlib import contextmanager

from migration_core import MigrationError, write_json


@contextmanager
def quiet_parser():
    # SQLGlot warnings can echo the input SQL; the offline CLI records safe diagnostics instead.
    logger = logging.getLogger('sqlglot')
    old = logger.disabled
    logger.disabled = True
    try:
        yield
    finally:
        logger.disabled = old


def preview_sql(text):
    try:
        import sqlglot
        from sqlglot import exp
    except ImportError as exc:
        raise MigrationError('Instale requirements-sql.lock no ambiente da ferramenta para converter SQL.') from exc
    if len(text.encode('utf-8')) > 1024*1024:
        raise MigrationError('SQL de entrada limitado a 1 MiB por arquivo.')
    report = dict(format=1, converter='sqlglot', converter_version=sqlglot.__version__,
                  source_dialect='oracle', target_dialect='mysql', status='review_required',
                  input_sha256=hashlib.sha256(text.encode()).hexdigest(), statements=[], automatically_applied=False,
                  note='Previa sintatica, nao homologacao funcional. Nenhuma conexao ou DDL executado.')
    try:
        with quiet_parser():
            expressions = sqlglot.parse(text, read='oracle', error_level=sqlglot.ErrorLevel.RAISE)
    except Exception as exc:
        report.update(status='blocked', error_type=type(exc).__name__, reason='parse_error')
        return report
    if not expressions or all(node is None for node in expressions):
        report.update(status='blocked', reason='empty_input')
        return report
    for node in expressions:
        if node is None:
            continue
        entry = dict(index=len(report['statements']) + 1, status='review_required')
        # Preview SELECT and CREATE VIEW only; no DML, procedural commands or engine settings.
        allowed = isinstance(node, exp.Select) or (isinstance(node, exp.Create) and
                    str(node.args.get('kind', '')).upper() == 'VIEW' and isinstance(node.expression, exp.Select))
        unsafe = any(isinstance(child, (exp.Command, exp.Into, exp.Anonymous)) for child in node.walk())
        if not allowed or unsafe:
            entry.update(status='blocked', reason='outside_preview_subset')
        else:
            try:
                with quiet_parser():
                    generated = node.sql(dialect='mysql', pretty=True, unsupported_level=sqlglot.ErrorLevel.RAISE)
                # Reparse output strictly; this still cannot prove result equivalence.
                sqlglot.parse_one(generated, read='mysql', error_level=sqlglot.ErrorLevel.RAISE)
                entry['mysql_sql'] = generated
                entry['review_items'] = ['NULL/string vazia, tipos, datas, collation e funcoes exigem testes nos dois bancos.',
                                         'Revisar nomes/schema/definer e dependencias antes de qualquer aplicacao.']
            except Exception as exc:
                entry.update(status='blocked', error_type=type(exc).__name__, reason='conversion_not_supported')
        report['statements'].append(entry)
    if any(x['status'] == 'blocked' for x in report['statements']):
        report['status'] = 'blocked'
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', type=Path, required=True)
    parser.add_argument('--output-dir', type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.input.stat().st_size > 1024*1024:
            raise MigrationError('Entrada limitada a 1 MiB.')
        if args.output_dir.exists():
            raise MigrationError('Use uma nova pasta de saida; arquivos anteriores nao serao substituidos.')
        text = args.input.read_text(encoding='utf-8-sig')
        result = preview_sql(text)
        args.output_dir.mkdir(parents=True)
        # SQL definitions may be sensitive; owner-only directory on POSIX.
        args.output_dir.chmod(0o700)
        (args.output_dir / 'oracle_original.sql').write_text(text, encoding='utf-8')
        write_json(args.output_dir / 'conversion.json', result)
        if result['status'] != 'blocked':
            sql = '-- PREVIA NAO HOMOLOGADA: revisar e testar; nao aplicada automaticamente.\n\n'
            sql += ';\n\n'.join(x['mysql_sql'] for x in result['statements']) + ';\n'
            (args.output_dir / 'mysql_preview.sql').write_text(sql, encoding='utf-8')
        print(result['status'] + ': ' + str(args.output_dir / 'conversion.json'))
        return 2 if result['status'] == 'blocked' else 0
    except (MigrationError, OSError, UnicodeError) as exc:
        # No source SQL or raw driver/library exceptions printed.
        print('Bloqueado: ' + (str(exc) if isinstance(exc, MigrationError) else type(exc).__name__), file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
