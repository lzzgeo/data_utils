# Carga paralela por tabelas

Implementada para Oracle → MySQL. O padrão do CLI é 2 workers; use 1 para execução sequencial ou até 8 conforme os limites do ambiente. Por padrao nao ha divisao da tabela; o modo experimental `--segments-per-table 4` divide PK NUMBER inteira simples em faixas persistidas, sem LOBs. Veja MELHORIAS_V3.md para limites e retomada. Não há implementação MySQL → Oracle.

```text
python ora2mysql.py run --work-dir trabalho --offline-confirmed --parallel 2 --max-connections 6 --max-total-batch-bytes 33554432
python ora2mysql.py run --work-dir trabalho --offline-confirmed --resume --parallel 1
```

Na interface YAML:

```yaml
options:
  parallel_tables: 2
  max_connections: 6
  max_batch_bytes: 8388608
  max_total_batch_bytes: 33554432
  db_call_timeout_ms: 60000
```

## Execução

- O coordenador conserva o lock do schema, SCN original, fila e arquivos de relatório. Workers não escrevem run.json/events.jsonl diretamente: enviam eventos à fila do coordenador.
- Cada tarefa abre seu próprio par de conexões Oracle/MySQL, valida a identidade e o vínculo do journal e fecha ambas ao terminar. Cursores e conexões não são compartilhados entre threads.
- Todos os workers consultam AS OF SCN com o SCN persistido da execução original. O host Oracle pode variar entre nós RAC, mas DBID/DB_UNIQUE_NAME/container e identidade MySQL devem coincidir.
- Uma faixa da fila prefere tabelas grandes; as demais preferem pequenas, usando estatísticas do assessment. Estatísticas ausentes/antigas não garantem distribuição ideal ou estimativa de duração.
- Cada worker possui um lock da sua tabela e verifica a posse do lock do coordenador antes dos blocos/commits. Uma segunda conexão não pode assumir a mesma tabela enquanto a primeira detém o lock.
- Dados e checkpoint são confirmados na mesma transação MySQL. Na retomada, conteúdo/DDL são revalidados; tabelas concluídas não são recarregadas. Concorrência e orçamento podem mudar entre tentativas, mantendo plano, journal, identidades e SCN.

## Falhas e cancelamento

Uma falha observada interrompe novos despachos; tarefas já em voo são aguardadas e podem concluir sua tabela. Todas as falhas em voo são reunidas em table_errors. pending_tables mostra o que ainda não começou. Índices e FKs só são aplicados depois que todas as cargas passam: primeiro índices/UNIQUE, depois FKs. Isso permite organizar o SQL de dependências circulares; não elimina a validação referencial dos dados no MySQL.

Ctrl+C sinaliza cancelamento cooperativo. Workers param nos limites de bloco e desfazem transações ainda não confirmadas; o coordenador aguarda seu encerramento antes de finalizar os arquivos/liberar o lock. Uma chamada de driver em execução só retorna ao concluir ou atingir timeout. Oracle call_timeout usa db_call_timeout_ms (60 s por padrão); sockets MySQL mantêm read/write timeout de 60 s. Não há cancelamento instantâneo de uma instrução no servidor.

PK simples NUMBER permite checkpoint por bloco. PK textual, composta ou UUID, e ausência de PK numérica simples, usam transação integral por tabela, com retomada entre tabelas. Um DDL com resultado incerto continua exigindo conciliação manual; não é repetido automaticamente nem desfeito por DROP/TRUNCATE.

## Recursos e limites

Com W workers ativos, são no máximo 2+2W conexões simultâneas (um par do coordenador e um por worker). Quando só há uma tabela/worker, usa apenas o par do coordenador. O teto considera esta ferramenta, não outras aplicações. Cada tarefa abre e fecha suas conexões; o limite não é a quantidade acumulada de conexões abertas durante toda a migração.

O payload por worker é o menor entre max_batch_bytes, um quarto do max_allowed_packet e max_total_batch_bytes/(2W). O fator 2 reserva espaço estimado para lote/transformação; isso **não é um limite rígido de RSS**. Objetos Python, serialização, drivers, LOBs e filas adicionam overhead. Se o orçamento mínimo ou conexões forem insuficientes, a carga é bloqueada. Confira resources em run.json.

GET_LOCK é cooperativo e local a um servidor MySQL; não bloqueia outras aplicações que ignoram esse protocolo. As identidades devem apontar todos os workers para o mesmo destino. Failover que altere a identidade/locks interrompe a execução; não há failover transparente nem coordenação entre múltiplos coordenadores distribuídos.

## Testes

```text
python -m unittest -v test_parallel
python lab.py selftest --output lab-results/parallel-offline
python simulate_scenarios.py --output lab-results/parallel-scenarios
```

O simulador usa threads reais, conexões SQLite distintas e journal compartilhado em arquivo, com verificações de thread proprietária e barreiras para assegurar sobreposição. Exercita falhas simultâneas, perda da resposta de commit, cancelamento, limites, tabelas vazias, PKs textual/composta/UUID, LOBs e snapshot controlado. O comportamento de protocolo, DDL, locking e UNDO de Oracle/MySQL reais continua pendente de homologação em laboratório. Os testes de FK circular verificam geração/barreira, não executam ALTER FOREIGN KEY MySQL no SQLite.


## Modo experimental por faixas

Com `--segments-per-table > 1`, as tabelas sao processadas uma de cada vez; `--parallel` limita os workers globais das faixas da tabela corrente. Nao se multiplica paralelismo entre tabelas por paralelismo entre faixas. O numero de faixas pode superar o numero de workers; a fila e limitada. Limites de conexoes e memoria continuam globais. Somente PK simples NUMBER com escala 0, sem LOBs. Todas as tabelas selecionadas precisam satisfazer esse requisito. As faixas sao contiguas/disjuntas e podem ter distribuicao desigual; nao ha balanceamento dinamico. Na retomada preserve modo, numero de faixas, plano e SCN; pode reduzir workers.
