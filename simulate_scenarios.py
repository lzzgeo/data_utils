#!/usr/bin/env python3
"""Execute named offline scenarios with network disabled and local evidence."""
import argparse
import datetime as dt
import io
from pathlib import Path
import socket
import time
import unittest
from contextlib import redirect_stdout, redirect_stderr
from unittest.mock import patch

from migration_core import write_json
from migration_reports import html_report

SCENARIOS = [
    ('S01', 'Fluxo com falha e retomada', 'test_reliability.ReliableTests.test_orchestrator_failure_resume_and_validation_reports', 'Falhar, retomar com mesmo SCN e aprovar validacao.'),
    ('S02', 'Queda na origem', 'test_reliability.ReliableTests.test_source_disconnect_resumes_at_durable_key_same_scn_no_duplicates', 'Conservar 2 linhas; retomar ate 7 sem duplicacao.'),
    ('S03', 'Falha antes do commit', 'test_reliability.ReliableTests.test_checkpoint_failure_before_commit_rolls_back_rows_too', 'Desfazer linhas e checkpoint do bloco nao confirmado.'),
    ('S04', 'Resposta do commit perdida', 'test_reliability.ReliableTests.test_unknown_commit_outcome_reconciles_destination_journal', 'Reconhecer 4 linhas confirmadas e completar 7 sem repetir.'),
    ('S05', 'Interrupcao pelo operador', 'test_reliability.ReliableTests.test_operator_interrupt_rolls_back_uncommitted_rows', 'Desfazer INSERT ainda sem checkpoint/commit e permitir retomada.'),
    ('S06', 'Chave duplicada', 'test_reliability.ReliableTests.test_duplicate_key_is_not_ignored_or_counted_as_success', 'Rejeitar duplicata; nao contar bloco rejeitado como sucesso.'),
    ('S07', 'Destino adulterado', 'test_reliability.ReliableTests.test_target_tampering_blocks_resume_before_inserting', 'Bloquear retomada antes de novos INSERTs.'),
    ('S08', 'Estrutura adulterada', 'test_simulated_data.SyntheticDataTests.test_destination_schema_change_is_detected', 'Bloquear DDL divergente, conservando as 7 linhas.'),
    ('S09', 'Snapshot expirado', 'test_simulated_data.SyntheticDataTests.test_expired_snapshot_does_not_get_replaced_on_resume', 'Interromper por erro injetado 1555, preservando o SCN original.'),
    ('S10', 'Tabela sem PK numerica', 'test_reliability.ReliableTests.test_no_numeric_key_rolls_back_whole_table_on_failure', 'Desfazer a tabela atual; retomar entre tabelas.'),
    ('S11', 'Mil linhas com retomada', 'test_simulated_data.SyntheticDataTests.test_thousand_rows_resume_without_duplicates', 'Terminar com 1000 linhas e 1000 chaves distintas.'),
    ('S12', 'Tipos e conteudo sintetico', 'test_simulated_data.SyntheticDataTests.test_roundtrip_decimal_unicode_null_datetime_binary_uuid', 'Preservar decimal de 38 digitos, Unicode, NULL, microssegundos, binario e UUID.'),
    ('S13', 'LOB grande e limite em bytes', 'test_reliability.PlannerTests.test_limits_are_by_bytes_not_only_rows', 'Recusar LOB antes de ler o valor integral e limitar lotes por bytes.'),
    ('S14', 'Filtro SQL malicioso', 'test_tool_features.FeatureTests.test_arbitrary_sql_and_unbalanced_literals_are_rejected', 'Recusar SQL livre, OR, subconsulta e literais desequilibrados.'),
    ('S15', 'Filtros com retomada', 'test_tool_features.FeatureTests.test_filters_are_binds_combined_with_resume_key', 'Combinar filtros e chave de retomada usando binds.'),
    ('S16', 'Delta temporal', 'test_tool_features.FeatureTests.test_delta_half_open_interval_and_absent_column_fail_closed', 'Usar intervalo semiaberto; bloquear coluna ausente ou periodo invalido.'),
    ('S17', 'Outro ambiente', 'test_reliability.PlannerTests.test_endpoint_change_is_blocked_even_with_same_schema_and_version', 'Recusar banco diferente, mesmo com mesmo nome de schema/versao.'),
    ('S18', 'DDL com resultado incerto', 'test_reliability.ReliableTests.test_schema_operation_with_uncertain_ddl_blocks_reexecution', 'Exigir conciliacao manual; nao repetir DDL cegamente.'),
    ('S19', 'PK e indice com nomes diferentes', 'test_reliability.PlannerTests.test_pk_index_name_can_differ_from_constraint', 'Usar a associacao real e nao gerar indice duplicado.'),
    ('S20', 'Memoria e capacidade', 'test_reliability.PlannerTests.test_capacity_is_explicit_estimate_and_insufficient_space_blocks', 'Bloquear espaco informado abaixo da estimativa.'),
    ('S21', 'Configuracao YAML maliciosa', 'test_tool_features.FeatureTests.test_yaml_object_construction_is_rejected', 'Recusar construcao de objetos Python no YAML.'),
    ('S22', 'HTML com conteudo especial', 'test_tool_features.FeatureTests.test_html_escapes_values_and_has_no_import_side_effect', 'Escapar texto; nao transformar conteudo em script HTML.'),
    ('S23', 'Workers isolados e SCN comum', 'test_parallel.ParallelTests.test_workers_use_distinct_connections_same_scn_and_coordinator_writes_reports', 'Conexoes por thread, SCN unico e somente coordenador grava relatorios.'),
    ('S24', 'Um worker falha, outro conclui', 'test_parallel.ParallelTests.test_one_failure_allows_inflight_table_to_finish_but_does_not_start_pending', 'Aguardar carga em voo e nao despachar nova tabela apos erro.'),
    ('S25', 'Duas falhas simultaneas', 'test_parallel.ParallelTests.test_two_failures_are_aggregated_and_resume_has_no_duplicates', 'Agregar as duas falhas e retomar sem duplicacao.'),
    ('S26', 'Tabela ja concluida na retomada', 'test_parallel.ParallelTests.test_resume_revalidates_completed_table_without_reloading_it', 'Revalidar conteudo sem reler origem; permitir retomada com um worker.'),
    ('S27', 'Barreira de indices e FKs', 'test_parallel.ParallelTests.test_indexes_and_foreign_keys_wait_for_all_tables', 'Iniciar indices/FKs apenas com todas as tabelas carregadas.'),
    ('S28', 'Cancelamento paralelo', 'test_parallel.ParallelTests.test_cancellation_waits_for_workers_and_releases_locks', 'Aguardar encerramento dos workers e liberar conexoes/locks.'),
    ('S29', 'Dois donos da mesma tabela', 'test_parallel.ParallelTests.test_same_table_cannot_be_owned_by_two_connections', 'Recusar o segundo writer da tabela.'),
    ('S30', 'Lock do coordenador perdido', 'test_parallel.ParallelTests.test_lost_coordinator_lock_is_detected', 'Recusar novo bloco quando o coordenador perde a posse do schema.'),
    ('S31', 'Tabelas vazias em paralelo', 'test_parallel.ParallelTests.test_empty_tables_succeed_in_parallel', 'Concluir e validar tabelas com zero linhas.'),
    ('S32', 'Worker em ambiente incorreto', 'test_parallel.ParallelTests.test_foreign_environment_worker_is_rejected_before_copy', 'Bloquear antes de copiar dados.'),
    ('S33', 'PK textual em paralelo', 'test_parallel.ParallelTests.test_text_primary_key_uses_table_transaction_and_resumes', 'Transacao por tabela, rollback integral da tabela atual e retomada.'),
    ('S34', 'PK composta em paralelo', 'test_parallel.ParallelTests.test_composite_primary_key_retains_both_columns_without_partial_checkpoint', 'Preservar ambas as colunas e retomar entre tabelas.'),
    ('S35', 'UUID como chave', 'test_parallel.ParallelTests.test_uuid_key_is_copied_in_parallel_without_numeric_checkpoint', 'Converter/copiar UUID; nao inventar checkpoint numerico.'),
    ('S36', 'Origem muda apos o SCN', 'test_parallel.ParallelTests.test_new_source_rows_do_not_change_the_shared_snapshot', 'Modelo conserva o retrato original para workers iniciados depois.'),
    ('S37', 'Dependencia circular de FK', 'test_parallel.ParallelTests.test_circular_fk_sql_is_delayed_until_all_data_is_loaded', 'Gerar o SQL circular somente depois da barreira; execucao MySQL ainda nao testada.'),
    ('S38', 'Fila de grandes e pequenas', 'test_parallel.SchedulingTests.test_fair_lanes_start_one_large_and_one_small_table', 'Uma faixa prefere tabelas grandes; outras preferem pequenas.'),
    ('S39', 'Limites globais', 'test_parallel.SchedulingTests.test_global_connection_and_payload_limits', 'Respeitar teto de conexoes e orcamento estimado de buffers.'),
    ('S40', 'Workers em nos RAC distintos', 'test_parallel.SchedulingTests.test_rac_nodes_can_differ_but_database_cannot', 'Aceitar host diferente, preservando identidade de banco/PDB.'),
    ('S41', 'Resposta do commit perdida em paralelo', 'test_parallel.ParallelTests.test_parallel_commit_reply_loss_is_reconciled_on_resume', 'Retomar depois do bloco confirmado sem resposta, sem duplicar.'),
    ('S42', 'Muitas tabelas pequenas', 'test_parallel.ParallelTests.test_many_small_tables_keep_connection_usage_bounded', 'Concluir fila maior que o pool, respeitando conexoes simultaneas.'),
    ('S43', 'LOBs em paralelo', 'test_parallel.ParallelTests.test_lob_tables_use_smaller_batches_with_global_payload_budget', 'Reduzir lote LOB e respeitar o orcamento global estimado de buffers.'),
]


def cases(suite):
    for entry in suite:
        if isinstance(entry, unittest.TestSuite):
            yield from cases(entry)
        else:
            yield entry


def simulate(output):
    output = Path(output)
    if (output / 'summary.json').exists():
        raise ValueError('Diretorio ja possui simulacao; escolha uma nova pasta para preservar a evidencia.')
    output.mkdir(parents=True, exist_ok=True)
    results = []
    for code, title, test_name, expected in SCENARIOS:
        folder = output / code
        folder.mkdir(exist_ok=True)
        suite = unittest.defaultTestLoader.loadTestsFromName(test_name)
        entries = list(cases(suite))
        stream = io.StringIO()
        started = time.monotonic()
        with patch.dict('os.environ', {'MIGRATOR_SIMULATION_DIR': str(folder)}), \
                patch.object(socket, 'create_connection', side_effect=AssertionError('Network disabled during simulation')), \
                patch.object(socket.socket, 'connect', side_effect=AssertionError('Network disabled during simulation')), \
                redirect_stdout(stream), redirect_stderr(stream):
            result = unittest.TextTestRunner(stream=stream, verbosity=2).run(suite)
        observed = [getattr(entry, 'evidence') for entry in entries if hasattr(entry, 'evidence')]
        passed = result.wasSuccessful() and result.testsRun > 0 and not result.skipped
        record = dict(id=code, scenario=title, test=test_name, expected=expected, passed=passed,
                      seconds=round(time.monotonic()-started, 4), tests=result.testsRun,
                      errors=len(result.errors), failures=len(result.failures), observed=observed)
        (folder / 'test.txt').write_text(stream.getvalue(), encoding='utf-8')
        write_json(folder / 'result.json', record)
        results.append(record)
    summary = dict(at=dt.datetime.now(dt.timezone.utc).isoformat(), mode='offline_simulation',
        backend='Controlled Oracle source and SQLite transactional adapter; not Oracle/MySQL engines',
        external_database_connections=False, real_database_homologation=False,
        passed=sum(x['passed'] for x in results), failed=sum(not x['passed'] for x in results),
        scenarios=results, limitations=[
            'Driver protocols, Oracle SQL/UNDO/Flashback and MySQL implicit DDL commits are not reproduced by SQLite.',
            'Filters and generated indexes/FKs are checked as rules/SQL; full execution still needs real engines.',
            'Synthetic decimal/timestamp storage uses text plus explicit conversion in the adapter.',
            'Passing a blocking scenario means the expected rejection occurred.'])
    write_json(output / 'summary.json', summary)
    rows = [[r['id'], r['scenario'], r['expected'], 'PASSOU' if r['passed'] else 'FALHOU'] for r in results]
    (output / 'summary.html').write_text(html_report('Cenarios simulados de migracao',
        ['ID', 'Cenario', 'Comportamento esperado', 'Resultado'], rows,
        f'{summary["passed"]}/{len(results)} cenarios passaram. Origem controlada e SQLite local, rede desabilitada. '
        'Bloqueios esperados contam como sucesso do teste. Nao equivale a homologacao Oracle/MySQL.'), encoding='utf-8')
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=Path('lab-results') / ('simulation-' + dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')))
    args = parser.parse_args(argv)
    try:
        result = simulate(args.output)
    except ValueError as exc:
        print(str(exc))
        return 2
    print(f'{result["passed"]} passaram; {result["failed"]} falharam. Relatorio: {args.output / "summary.html"}')
    return 0 if not result['failed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
