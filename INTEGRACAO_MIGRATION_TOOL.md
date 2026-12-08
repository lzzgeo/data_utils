# Integração de migration_tool.py

O arquivo fornecido pelo usuário foi examinado como referência para esta integração. Seu SHA-256 é `06efd33fb0d9a04ef5f8379eb259a4887af8fed65fa3e36cc9765098ff98738e`. O original da pasta oramover não foi alterado. O `migration_tool.py` deste repositório é uma interface adaptada ao motor com assessment, não uma cópia executável do motor legado.

## Recursos incorporados

| Recurso da referência | Integração |
|---|---|
| YAML e fases | Nova interface migration_tool.py, usando o mesmo motor de ora2mysql.py |
| Seleção/exclusão de tabelas | --tables/--exclude; nomes ausentes ou ambíguos bloqueiam em vez de serem ignorados |
| Delta por coluna temporal | Recorte da origem com binds, limite inicial inclusivo e final exclusivo |
| Filtro por tabela | Um predicado simples por --table-filter, com operador validado e valores parametrizados |
| RAW para UUID | Opt-in --rawtochar Y somente em RAW(16); valores não nulos com tamanho diferente são recusados |
| Lotes menores para LOB/RAW grande | --blob-batch-size respeitando também o limite de bytes |
| Comparação | compare: contagem e colunas de tabelas selecionadas, com inventário de nomes de views |
| Relatórios HTML | assessment.html, plan.html, run.html, validation.html e comparison.html; texto escapado e sem JavaScript externo |
| Case de nomes | Preservação exige lower_case_table_names=0; aceitação de normalização deve ser explícita |

## Uso com YAML

Instale `requirements-migration.txt`, copie `config.example.yaml` fora do Git, adapte os campos e forneça as senhas por variáveis de ambiente. ORA_PASSWORD e MYSQL_PASSWORD são as variáveis padrão; ORACLE_PASSWORD/ORACLE_USER são aliases aceitos. Senhas declaradas no YAML antigo são ignoradas. Variáveis de ambiente prevalecem sobre os valores padrão do YAML; --database prevalece sobre MYSQL_DATABASE.

```text
python migration_tool.py -c config.yaml --phase compare --tables CLIENTES PEDIDOS
python migration_tool.py -c config.yaml --phase assess --tables PEDIDOS --delta-column UPDATED_AT --delta-from 2026-12-01 --delta-to 2026-12-02
python migration_tool.py -c config.yaml --phase plan
python migration_tool.py -c config.yaml --phase generate
python migration_tool.py -c config.yaml --phase migrate --offline-confirmed
python migration_tool.py -c config.yaml --phase migrate --resume --offline-confirmed
python migration_tool.py -c config.yaml --phase validate
python migration_tool.py -c config.yaml --phase report
```

Sem --tables, a interface YAML descobre as tabelas acessíveis do owner. No CLI principal isso requer `--tables "*"`. As exclusões precisam existir: erros de digitação são bloqueados. A seleção final fica no assessment e não muda durante run/resume.

`--phase all --offline-confirmed` executa assess → plan → generate → run → validate, interrompendo no primeiro erro. Use somente em diretório novo. Para retomar, use --phase migrate --resume, preservando plano e SCN. `--phase all --dry-run` mostra somente a sequência, sem conectar/gravar.

## Filtros: contrato explícito

```text
python ora2mysql.py assess --owner APP --tables PEDIDOS --table-filter "PEDIDOS:ID >= 100" --work-dir trabalho
python ora2mysql.py assess --owner APP --tables PEDIDOS --table-filter "PEDIDOS:STATUS = 'ABERTO'" --work-dir trabalho
```

Cada ocorrência aceita TABELA:COLUNA OPERADOR VALOR; operadores: =, !=, <>, >, >=, <, <=. Valores são números, datas ISO ou texto entre aspas simples (duplique aspas internas). DATE/TIMESTAMP literais simples são reconhecidos, mas o valor é convertido em bind. Funções, OR, subqueries, listas IN, SQL livre e expressões arbitrárias não são aceitos. Predicados repetidos são combinados com AND.

O delta global e os filtros por tabela também são combinados com AND. Uma tabela sem a coluna de delta gera erro: não há fallback para cópia integral. O intervalo `2026-12-01` até `2026-12-02` inclui o dia 01 e exclui o início do dia 02, evitando sobreposição entre intervalos adjacentes. Datas com fuso não são automaticamente convertidas.

Este delta é **seleção temporal para uma carga em destino vazio**, não CDC, upsert ou sincronização de registros existentes. --no-truncate é aceito como compatibilidade com a política já existente; não habilita append. As FKs continuam sendo aplicadas e validadas: recortes que deixem referências ausentes podem falhar na etapa final. Não há DELETE/TRUNCATE de limpeza ou INSERT IGNORE.

Profiling e estimativas de capacidade continuam cobrindo a tabela completa, mesmo quando a carga é filtrada. `compare` compara a origem filtrada com a tabela inteira do destino, exibindo essa limitação. O relatório de comparação não comprova igualdade de conteúdo, equivalência de views, índices ou FKs; `validate` mantém a conferência de conteúdo e DDL vinculada ao journal de uma carga concluída.

## RAW(16) e nomes

`--rawtochar Y` interpreta exatamente 16 bytes em ordem de rede, emitindo UUID canônico minúsculo (xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx). Isso não detecta automaticamente endianness de GUID de uma aplicação. RAW menor/maior permanece VARBINARY; um valor curto numa coluna RAW(16) é recusado. A transformação é aplicada tanto ao INSERT quanto ao hash esperado. NULL permanece NULL. A opção faz parte do assessment e exige novo plano se mudar.

Por padrão, novos assessments exigem preservação de nomes. Se aceitar normalização pelo MySQL, configure `options.preserve_case: false` ou use --allow-case-folding no assess. A ferramenta não muda lower_case_table_names globalmente.

## Limites preservados

- Paralelismo por tabela foi incorporado com conexões isoladas, journal por tabela e recursos limitados. Configure parallel_tables de 1 a 8; padrão 2. Veja PARALLEL.md. Homologação real permanece pendente.
- apply/post-apply isolados são recusados: migrate usa a ordem do plano e seu journal, sem aplicar DDL arbitrário por split de ponto e vírgula.
- Não são herdadas alterações globais de FOREIGN_KEY_CHECKS/UNIQUE_CHECKS, desativação de binlog, limpeza automática ou contagem de linhas rejeitadas como migradas.
- Relatórios existentes são locais. Filtros podem conter valores de negócio no assessment; proteja o diretório de trabalho. Nenhuma configuração real ou senha é enviada ao GitHub.
- Testes de integração Oracle/MySQL reais continuam pendentes de laboratório. As novas funções têm testes locais de seleção, parametrização, conversão, YAML, HTML e interrupção por falha.

## Testes

```text
python -m unittest -v test_tool_features test_migration test_reliability test_integration
```
