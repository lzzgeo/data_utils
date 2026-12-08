# Alterações — incremento local v2

- Identidade Oracle/MySQL vinculada ao plano, à retomada e à validação.
- SCN original persistido e consultas AS OF SCN nas cargas.
- Journal InnoDB com dados e checkpoint no mesmo COMMIT, reconciliação após resultado incerto e verificação de conteúdo antes de retomar.
- Retomada de blocos limitada a PK NUMBER simples; fallback transacional por tabela nos demais casos.
- Limites por bytes e linhas, proteção de tamanho de LOB antes da leitura e respeito conservador a max_allowed_packet.
- PK ligada ao índice por INDEX_OWNER/INDEX_NAME, índices normais ascendentes, UNIQUE e FKs no conjunto selecionado; defaults literais simples.
- Assessment de charset, estatísticas, orçamento aproximado e profiling opt-in de contagem/LOBs/datas.
- Locks por pasta/schema, erros sanitizados com código numérico quando disponível, relatório de recuperação, eventos estruturados e comparação de DDL final.
- Fixture e teste de integração opt-in para laboratórios Oracle/MySQL reais; não executados neste desenvolvimento por falta de ambiente conectado.
- Permanecem fora do escopo: identity automática, CHECK complexo, tipos e índices especiais, conversão procedural, migração reversa, CDC e políticas físicas de tablespaces.

A versão 2 foi publicada na branch `improve/assessment-safe-batches` de `genivas/data_utils`, com PR em rascunho no projeto original. Não houve execução nos ambientes Dataprev.

## Integração migration_tool.py

- Interface YAML/fases sobre o mesmo motor de assessment, sem executar o motor destrutivo do arquivo de referência.
- Inclusão/exclusão com erro em nomes ausentes/ambíguos; delta temporal com intervalo semiaberto; predicados por tabela parametrizados e vinculados ao plano.
- RAW(16)→UUID opt-in aplicado a dados/DDL/hash; limite por linhas menor em tabelas LOB; política explícita de case.
- Comparação somente leitura de contagem/colunas e inventário de views; relatórios HTML locais com escaping.
- Senhas em YAML ignoradas, preservando leitura por ambiente; exemplo sem credenciais reais.
- SQL livre, truncate/delete de limpeza, INSERT IGNORE e paralelismo não homologado não foram herdados.
- O arquivo original na pasta oramover permaneceu inalterado, conforme escolha do usuário.

## Preparação para laboratório

- Instaladores para .venv, lock de dependências e instruções de instalação por wheelhouse offline.
- Doctor sem bancos ou conectado em modo somente leitura: configuração, drivers, decimais, identidade, metadados, SCN e destino vazio.
- Verificação explícita do cipher TLS negociado no MySQL e timeouts de conexão/socket.
- Executor separado de selftests e de integração real com confirmação de laboratório, leitura oculta de senhas e evidências preservadas.
- Fixtures com PK/índice de nomes distintos, CLOB/BLOB, RAW(16), decimal exato e horários/microssegundos; scripts de privilégios para revisão/execução manual.
- Bancos reais, instalação Linux e recuperação operacional no cliente não foram homologados por estes testes locais.

## Cenários sem laboratório externo

- Simulador de 22 cenários dirigidos com rede desabilitada, origem controlada, journal transacional SQLite e relatório HTML/JSON.
- Corpus sintético com decimal de 38 dígitos, Unicode, NULL, timestamp com microssegundos, binário e RAW→UUID; retomada de 1000 linhas sem duplicação.
- Testes de estrutura adulterada e erro de snapshot expirado injetado, preservando o SCN original.
- Correção de interrupção do operador: rollback do bloco não confirmado, status interrupted e código de saída 130 no CLI.
- A bateria offline ampliada passou em 62 testes. Os 22 cenários usam parte dessa bateria; não são 84 testes independentes.
- Somente Oracle→MySQL está implementado; MySQL→Oracle e homologação em engines reais permanecem pendentes.

## Carga paralela por tabela

- Executor com 2 workers por padrão (1..8 configuráveis), conexões próprias por tarefa, SCN original e journal separado por tabela.
- Fila com uma faixa para tabelas grandes e outras para pequenas; limites globais de conexões e orçamento estimado de buffers, com timeouts de chamadas Oracle.
- Relatórios gravados só pelo coordenador, locks por tabela e verificação do lock do coordenador nos limites de bloco.
- Falhas em voo agregadas; novos despachos interrompidos após erro observado; índices/FKs aguardam a conclusão de todas as cargas.
- Retomada valida tabelas já concluídas e pode mudar concorrência mantendo plano/SCN. PK textual, composta e UUID usam transação integral por tabela.
- Casos offline ampliados para workers isolados, falhas simultâneas, resposta de commit perdida, cancelamento, filas maiores que o pool, LOBs, origem alterada e FK circular (geração/barreira).
- Homologação real e divisão de uma mesma tabela em faixas permanecem pendentes. Não foi adicionada a direção MySQL→Oracle.
- Verificação local: 83 testes offline aprovados, 43 cenários dirigidos aprovados e repetição de 9 testes críticos de concorrência sem falhas. As baterias se sobrepõem; não somar como testes independentes.


## 2026-12-08 - Incrementos para laboratorio

- Inventario visivel por owner, dependencias, grants e Scheduler jobs, acoes por objeto e cobertura explicita em JSON/HTML/CSV.
- Diagnostico opcional de diferencas por PK/coluna com hashes HMAC efemeros, limites de disco/linhas e sem reparo.
- Carga experimental por faixas persistidas para PK NUMBER inteira simples, sem LOBs; journal por faixa, SCN compartilhado, limites globais e barreira antes do DDL final.
- Previa offline de SELECT/CREATE VIEW Oracle->MySQL com SQLGlot fixado; nenhum SQL aplicado automaticamente.
- Workflow de testes Linux/Windows (execucao remota pendente); pacote inclui wheels para os dois sistemas.
- CDC, streaming de LOB grande, conversao procedural completa e homologacao com bancos reais permanecem pendentes.


## 2026-12-08 - Streaming LOB opt-in

- BLOB/CLOB/NCLOB em partes, offsets UCS-2/UTF-8 estritos, NULL/vazio preservados.
- Adaptador Connector/Python puro fixado em 26.10.0; dados e journal usam a mesma conexao/transacao.
- Hash/tamanho e escalares conferidos no destino antes do commit por registro; validacao/retomada/diagnostico tambem incrementais.
- Profiling inclui distribuicao/unidades dos LOBs; limites configurados e packet continuam obrigatorios.
- Restrito a PK NUMBER simples, sem retomada dentro do LOB nem combinacao com faixas. Modo bounded continua padrao; bancos reais ainda nao homologados.
