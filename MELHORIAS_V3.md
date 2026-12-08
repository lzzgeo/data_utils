# Assessment, diagnostico, faixas e previa SQL

Entrega de laboratorio de 08/12/2026. O motor continua Oracle → MySQL, um owner por carga. Os comandos abaixo usam Linux; no Windows substitua `./.venv/bin/python` por `.\.venv\Scripts\python.exe`.

## Instalar e verificar

O ZIP inclui wheels para CPython 3.12, Windows x64 e Linux x86_64/glibc 2.28+. Os instaladores de laboratorio agora incluem SQLGlot 30.38.0, usado somente na previa SQL. O motor de carga nao depende desse parser. Para atualizar um ambiente existente a partir do novo pacote:

```sh
./.venv/bin/python -m pip install --no-index --find-links ./wheelhouse-linux-x86_64-py312 -r requirements-lab.lock
./.venv/bin/python -m pip check
./.venv/bin/python lab.py selftest --output ./lab-results/v3-offline-001
./.venv/bin/python simulate_scenarios.py --output ./lab-results/v3-cenarios-001
```

Para criar ambiente novo siga LINUX.md ou COMECE_AQUI.txt. O workflow `.github/workflows/offline.yml` prepara CI Linux e Windows com Python 3.12. Um arquivo de workflow nao significa que o CI ja executou/passou. Nenhum segredo ou endpoint de cliente e usado no CI offline.

## 1. Inventario e acoes por objeto

`assess` agora gera `inventory.json`, `inventory.html` e `inventory.csv` automaticamente, alem do assessment existente.

```sh
./.venv/bin/python migration_tool.py -c config.local.yaml --phase assess --tables CLIENTES PEDIDOS --inventory-owners APP APP_AUX --inventory-limit 10000
```

`migration.oracle_schema` permanece o unico owner da carga. `--inventory-owners` acrescenta owners **apenas ao inventario**. `--inventory-limit` limita linhas por consulta/owner, entre 1 e 100000. Sem o argumento, inventaria o owner da carga.

Coleta objetos de `ALL_OBJECTS`, dependencias em `ALL_DEPENDENCIES`, privilegios de objeto visiveis em `ALL_TAB_PRIVS` e Scheduler jobs em `ALL_SCHEDULER_JOBS`. Assim inclui nomes de views, materialized views, sequences, triggers, procedures, functions, packages, types, synonyms e database links visiveis. Nao coleta codigo nem credenciais/destinos de links ou usuarios dos grants.

Cada objeto recebe ID estavel, tipo, status, codigo de acao e orientacao. Objetos invalidos sao bloqueados para revisao. Tabela marcada suportada significa que o subconjunto selecionado passou o plano atual; nao significa que todos os objetos da aplicacao foram convertidos. O inventario nao aplica objetos adicionais.

`coverage` informa consultas indisponiveis/truncadas. `instance_inventory_complete` permanece falso: ALL_* limita visibilidade. Ausencia no relatorio nao comprova inexistencia. DBMS_JOB legado, grants de colunas/roles e objetos PUBLIC estao fora dessa coleta. O inventario nao e um backup de definicoes nem coleta completa de instancia.

## 2. Localizar diferencas sem reparar dados

```sh
./.venv/bin/python migration_tool.py -c config.local.yaml --phase validate --diagnose-differences --diagnostic-max-rows 100000 --diagnostic-samples 20 --diagnostic-max-disk-bytes 67108864
```

Quando o digest divergir e o DDL continuar igual ao journal, o diagnostico compara linhas por PK, usando o SCN original e as transformacoes/filtros da carga. Funciona com PK numerica, textual ou composta e nao pressupoe ordenacao/collation igual entre bancos. Nao altera a estrategia de checkpoint da carga textual/composta.

O JSON/HTML distingue `missing_source`, `missing_target` e `column_difference` e lista colunas alteradas. Por padrao a chave e representada por HMAC efemero: nao revela valores e muda entre rodadas. `--diagnostic-show-keys` revela somente as chaves das amostras por solicitacao explicita; trate o relatorio como sensivel nesse modo. Valores das demais colunas nao sao incluidos.

Os indices de comparacao ficam em SQLite temporario, com hashes por coluna, sem valores brutos por padrao, e sao removidos ao finalizar. Padrao: ate 100000 linhas por lado, 64 MiB de banco temporario e 20 amostras por tabela. Memoria inclui um row por cursor, hashes e cache; nao e uma promessa de RSS fixo. Limites nao evitam todo I/O do banco: a consulta de origem e a verificacao por digest podem fazer scans.

Limite atingido gera `complete:false`; ausencia de PK ou DDL alterado gera diagnostico nao suportado; erro de snapshot/conexao gera erro de diagnostico. Nenhum desses casos vira igualdade/sucesso. A validacao continua falhando se divergir do journal, mesmo que o diagnostico encontre origem e destino iguais: ambos podem ter divergido do estado da carga. Nenhum reparo e executado.

## 3. Carga experimental por faixas

Use uma nova carga/novo destino de laboratorio. Todas as tabelas selecionadas devem ter PK simples NUMBER com escala 0 e nao conter LOBs:

```sh
./.venv/bin/python migration_tool.py -c config.local.yaml --phase migrate --offline-confirmed --segments-per-table 4 --parallel 2 --max-connections 6
```

O coordenador calcula MIN/MAX no SCN original, gera limites inteiros exatos, persiste as faixas no journal e cria a tabela uma vez. Cada faixa usa paginacao por chave e confirma dados/checkpoint atomicamente. Workers possuem conexoes isoladas, identidade/journal verificados e lock da faixa. O coordenador mantem locks de schema/tabela. As leituras usam o mesmo SCN. Faixas externas sao abertas, sem lacuna entre limites; estatisticas de distribuicao nao garantem balanceamento.

O total de faixas fica entre 1 e o numero solicitado (2..32), conforme intervalo/vazio. `--parallel` limita workers globais, ate 8: no modo segmentado, uma tabela e processada por vez. Com 2 workers sao ate 6 conexoes totais; com 1 usa somente o par do coordenador. Nao ha paralelismo aninhado tabelas x faixas. PK com escala fracionaria, textual/composta e tabelas com LOB continuam usando o caminho padrao sem segmentacao; se selecionar uma delas com a opcao de faixas, o preflight bloqueia antes de iniciar a carga.

Falha observada interrompe novos despachos; workers em andamento podem concluir. Todos os segmentos precisam concluir e o digest global da tabela precisa coincidir antes do DDL final de indices/FKs. Estados e limites das faixas ficam no journal, e eventos `segment_*` no events.jsonl. DDL com resultado incerto ainda exige conciliacao manual.

Retome com o mesmo plano, SCN, modo e numero solicitado de faixas. Pode reduzir workers:

```sh
./.venv/bin/python migration_tool.py -c config.local.yaml --phase migrate --offline-confirmed --resume --segments-per-table 4 --parallel 1 --max-connections 2
```

Nao edite journals/faixas para forcar retomada. Faixas desbalanceadas, scans de validacao, UNDO e overhead do destino devem ser medidos em laboratorio real. Opcao desativada por padrao; nao homologada em Oracle/MySQL reais.

## 4. Previa SQL local, sem aplicar no banco

```sh
./.venv/bin/python sql_conversion.py --input ./views_oracle.sql --output-dir ./sql-review-001
```

Aceita SELECT e CREATE VIEW cujo corpo e SELECT. Procedural/DML/comandos e funcoes desconhecidas pelo parser sao bloqueados. Usa parsing estrito e erro para incompatibilidades que o SQLGlot detectar. Ainda assim SQL traduzido nao e garantia de equivalencia semantica.

Gera `oracle_original.sql`, `conversion.json` e, somente se o arquivo inteiro passar a etapa de previa, `mysql_preview.sql`. Toda saida convertida fica `review_required`, nunca aprovada/aplicada automaticamente. Um arquivo com qualquer instrucao bloqueada nao gera arquivo SQL final parcial. Nova execucao exige outra pasta. Entrada limitada a 1 MiB; SQL pode conter detalhes sensiveis, por isso a pasta recebe permissao de dono no Linux.

Revisar nomes/schema/definer, dependencias, NULL/string vazia, concatenacao, datas, precisao e collation. Testar os resultados nos dois bancos. Nao e conversao de packages, procedures ou aplicacao completa.

## Ainda pendente

- Instalacao no servidor de origem/destino e homologacao com Oracle/MySQL reais.
- Streaming de LOB muito grande com escrita MySQL validada e recuperacao transacional.
- CDC com captura, transporte, sink MySQL, ordem transacional, replay e cutover.
- Conversao procedural funcional, carga multi-owner e MySQL → Oracle.
- Retomada por blocos para PK textual/composta e balanceamento dinamico de faixas.

O uso de SQLGlot e registrado em requirements-sql.lock; o wheel original traz a licenca do projeto. As outras ferramentas da pesquisa foram referencias de arquitetura, nao codigo incorporado nem binarios distribuidos.


Evidencia posterior de CI: testes offline em Ubuntu e Windows aprovados para o codigo `7aa971d`. Execucao: https://github.com/genivas/data_utils/actions/runs/48062102132. Isso nao comprova migracao com bancos reais nem instalacao no servidor do cliente.
