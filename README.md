# ora2mysql — versão 2: assessment, retomada e relatórios

Atualização: interface `migration_tool.py` com YAML, comparação e HTML, filtros parametrizados, exclusões e RAW(16)→UUID. Veja [Integração migration_tool](INTEGRACAO_MIGRATION_TOOL.md) e [configuração de exemplo](config.example.yaml). A integração foi feita neste repositório; o arquivo original fornecido não foi alterado.

**Comece pelo [roteiro de laboratório](LAB.md)**: instaladores Windows/Linux, dependências fixadas, `lab.py doctor`, `lab.py selftest`, fixtures ampliadas e teste de integração com evidências persistentes. A preparação local foi testada em ambiente isolado; homologação com bancos reais permanece pendente.

**Sem laboratório?** Execute os [cenários simulados](SIMULATION.md): 43 casos dirigidos com origem controlada, transações SQLite, rede desabilitada e relatórios locais por cenário.

**Paralelismo por tabela implementado:** padrão de 2 workers, conexões isoladas, SCN comum, fila para grandes/pequenas e limites de recursos. Veja [uso e limites](PARALLEL.md). Ainda precisa de homologação com Oracle/MySQL reais.

Incremento local sobre `lzzgeo/data_utils`, em Python 3.11+, com referência conceitual ao projeto `e-dot/oracle2mysql`. Faz **cópia offline de tabelas selecionadas Oracle → MySQL**. Não implementa todo o prompt de migração bidirecional. Nenhuma migração real foi executada durante o desenvolvimento desta versão.

## Entregue

- CLI `assess → plan → generate → run → validate`, com wrappers PowerShell e shell.
- Identidade vinculada ao plano e checkpoint: Oracle DBID, DB_UNIQUE_NAME, container e host; MySQL server_uuid e database. Troca de ambiente bloqueia execução, retomada e validação.
- Assessment de versões, charset, colunas, constraints, índices e triggers; linhas/comprimento médio/estatísticas disponíveis, estimativa de capacidade e profiling opcional de contagem, LOBs e datas anteriores ao ano 1000.
- Mapeamentos conservadores: NUMBER → DECIMAL sem float; DATE → DATETIME com horário; TIMESTAMP sem fuso até microssegundos; texto, RAW e LOBs limitados por bytes.
- PK associada pelo INDEX_OWNER/INDEX_NAME real. Índices normais ascendentes, UNIQUE e FKs internas ao conjunto selecionado são criados após a carga, em duas etapas: índices/UNIQUE primeiro, FKs depois. Defaults numéricos/textuais literais e NULL em coluna anulável são suportados.
- Retomada por blocos para **PK simples NUMBER**, usando paginação por chave e journal InnoDB. Dados e checkpoint são confirmados na mesma transação do destino. Uma resposta de COMMIT perdida exige reconciliação do journal, sem repetir cegamente o bloco.
- Todas as leituras de carga usam **AS OF SCN**, com SCN persistido na primeira execução. A retomada não troca silenciosamente o snapshot.
- Antes de retomar uma tabela, compara DDL e conteúdo já carregado com o journal. Conteúdo alterado externamente bloqueia a retomada.
- Limites por linhas e bytes, verificação do tamanho do LOB antes da materialização e redução automática do orçamento conforme max_allowed_packet. LOBs acima do limite são recusados, não truncados.
- Exclusão mútua por pasta de trabalho e advisory lock por schema MySQL. Locks não impedem escritas de outras aplicações.
- `events.jsonl`, `run.json`, `run_report.md` e `validation.json` registram fases, tabelas, linhas, blocos, bytes estimados, duração de INSERTs e falhas sem valores de linhas ou mensagens brutas do driver.

## Instalação

```text
python -m venv .venv
python -m pip install -r requirements-migration.txt
python ora2mysql.py --help
```

Ative o ambiente virtual antes de instalar/usar. Configure variáveis pelo mecanismo de segredos local, sem salvá-las no Git:

| Oracle | MySQL |
|---|---|
| ORA_DSN | MYSQL_HOST |
| ORA_USER | MYSQL_PORT (padrão 3306) |
| ORA_PASSWORD | MYSQL_DATABASE |
| | MYSQL_USER |
| | MYSQL_PASSWORD |
| | MYSQL_SSL_CA (arquivo CA obrigatório) |

O certificado e a identidade TLS do servidor MySQL são verificados. Configure também a proteção Oracle Net adequada no DSN/ambiente. Alvo de desenvolvimento: Oracle 19c+ e MySQL 8.0+/8.4. O driver Oracle precisa fornecer `defaults.fetch_decimals`; a conexão recusa versões sem esse atributo.

Oracle: SELECT das tabelas e dos metadados ALL_*, NLS_DATABASE_PARAMETERS, V$VERSION e V$DATABASE, além dos privilégios FLASHBACK necessários para consultar as tabelas AS OF SCN. Não usar SYSDBA. Verifique retenção de UNDO e retenção de versões de LOB: obter um SCN não garante que o snapshot continuará disponível. Uma falha de snapshot interrompe a carga.

MySQL: schema de destino dedicado e vazio para os nomes selecionados; permissões de leitura, CREATE, INSERT, UPDATE, ALTER, INDEX e REFERENCES compatíveis com os objetos usados. O migrador cria um journal `MIGRATOR_J_<id>` no mesmo schema. Não remove objetos automaticamente.

## Fluxo

Suspenda escritas da aplicação e alterações de estrutura durante assessment final, carga, retomada e validação. A opção `--offline-confirmed` registra a confirmação operacional; ela não suspende a aplicação por conta própria.

```text
python ora2mysql.py assess --owner APP --tables CLIENTES,PRODUTOS --profile --work-dir trabalho
python ora2mysql.py plan --work-dir trabalho
python ora2mysql.py generate --work-dir trabalho
python ora2mysql.py run --work-dir trabalho --dry-run
python ora2mysql.py run --work-dir trabalho --offline-confirmed --batch-size 500 --max-batch-bytes 8388608
python ora2mysql.py run --work-dir trabalho --resume --offline-confirmed
python ora2mysql.py validate --work-dir trabalho
```

`--profile` faz scans e pode custar tempo/I/O. `--target-free-bytes N` em `assess` recebe espaço livre conferido pelo operador no host MySQL: não mede remotamente o filesystem. A estimativa de planejamento usa 3x o payload aproximado de heap; não inclui de forma completa LOBs, índices, binlog, UNDO, temporários ou outras cargas. Estatísticas ausentes/antigas ficam explícitas. Espaço informado abaixo dessa margem bloqueia o plano, mas estar acima dela não garante capacidade suficiente.

Windows: `./migrate.ps1 <comando> ...`. Linux/macOS: `sh ./migrate.sh <comando> ...`. Os wrappers usam o Python do PATH. Use nomes Oracle na grafia exata do dicionário, normalmente maiúsculas.

`generate` entrega DDL de tabelas em `scripts/02_schema/` e índices/FKs em `scripts/04_postcheck/`. São scripts revisáveis; **run reconstrói o SQL do assessment e não aplica edições manuais nesses arquivos**. Não aplique os arquivos à mão antes da carga.

`--dry-run` não conecta nem grava arquivos. Em comandos posteriores a assess, lê e mostra o plano já existente; não é ensaio de carga nem homologação. Sem assessment concluído/plano liberado, a execução é bloqueada.

## Recuperação e limites importantes

1. **Com PK simples NUMBER:** blocos confirmados ficam no destino; `--resume` verifica o conteúdo e continua depois da última chave confirmada. O cursor/chave fica no journal MySQL, não no relatório local. Proteja esse journal com as mesmas regras de acesso aos dados.
2. **Sem PK numérica simples:** a tabela usa uma transação integral, mesmo com INSERTs em lotes. Retoma entre tabelas; uma falha desfaz os dados não confirmados da tabela atual. Não há checkpoint intermediário confiável nessa modalidade.
3. **DDL não é rollback de dados:** CREATE/ALTER no MySQL pode confirmar implicitamente. Se uma queda ocorrer entre o DDL e seu registro, o estado fica incerto e o programa exige conciliação manual. Não repete DDL cegamente, não emite DROP/TRUNCATE automático e não garante rollback integral da migração.
4. Se o SCN original ou versões antigas de LOB não puderem mais ser lidos, interrompa e planeje uma nova execução em destino vazio revisado. Não altere o SCN de um checkpoint.
5. O journal MySQL é a fonte da posição confirmada. `run.json` resume o progresso e pode ficar atrás do último bloco em uma queda. Preserve o diretório de trabalho, plano e journal juntos. Não edite esses estados manualmente sem conciliação.
6. Locks impedem execuções concorrentes desta ferramenta no mesmo schema/pasta. Eles não isolam o destino contra outra aplicação. O destino deve ficar exclusivo para a migração.
7. Validação compara contagem e duas impressões digitais multiconjunto derivadas de SHA-256, preservando duplicatas e independência de ordem. Também confere o DDL final registrado após índices/FKs. Não substitui teste funcional da aplicação nem é prova matemática de ausência de colisões.
8. Grande LOB é recusado antes de sua leitura completa na origem. **Não há transporte de LOB arbitrariamente grande por streaming até o destino.** O orçamento limita o payload estimado, não todo o RSS do processo; buffers dos drivers, tokens/hash e overhead Python também consomem memória.
9. Identifiers complexos, NUMBER não representável, TIMESTAMP com fuso, índices descendentes/funcionais, CHECK complexo, constraints deferrable, particionamento/IOT/temporárias, triggers e identity continuam exigindo revisão. Isso aparece como bloqueio, sem descartar objetos silenciosamente.
10. MySQL → Oracle, CDC, conversão procedural, preservação de tablespaces e backup automático não estão implementados. `flatten`/file-per-table é a política desta versão.
11. Assessment/planos da versão anterior exigem nova coleta: não possuem as identidades e metadados necessários à retomada v2. O journal não é um formato intercambiável entre versões.

## Testes locais e homologação real

```text
python -m unittest -v test_tool_features test_migration test_reliability test_integration
```

A suíte padrão testa falhas antes/depois do commit, reconciliação, retomada, binding do ambiente, drift de dados/DDL, limites por bytes, PK/índices, defaults, FKs e relatórios. Os testes transacionais usam SQLite por trás de um adaptador e fontes simuladas. Não equivalem a transações/DDL em Oracle/MySQL reais.

O teste `test_integration` fica **ignorado por padrão**, com motivo explícito. Para homologar em laboratório descartável:

1. Prepare manualmente as tabelas de `lab_fixture_oracle.sql` em um schema Oracle vazio e exclusivo.
2. Prepare um database MySQL vazio cujo nome comece com `migrator_lab`, configure TLS/credenciais e privilégios acima. Não use dados ou schemas de produção.
3. Configure `MIGRATOR_LAB_OWNER` e `MIGRATOR_LAB_TABLES=M2M_PARENT,M2M_CHILD`, além das variáveis de conexão. Configure `MIGRATOR_LAB=I_ACCEPT_LAB_WRITES` somente nessa sessão de laboratório.
4. Execute `python -m unittest -v test_integration`. O teste provoca uma interrupção após um bloco confirmado, retoma com o mesmo SCN e valida conteúdo/DDL, incluindo aplicação de FK/índice/default.
5. Os objetos do destino são deixados para inspeção; a ferramenta não executa limpeza automática. Repetições exigem outro database de laboratório vazio ou limpeza manual revisada.

A homologação real permanece pendente até esse teste passar nos bancos/versionamentos escolhidos. Veja [REFERENCIAS.md](REFERENCIAS.md) e [CHANGELOG.md](CHANGELOG.md).


## Executar no servidor Linux

Veja [LINUX.md](LINUX.md) para instalação offline, configuração e testes no servidor Oracle, MySQL ou em um host auxiliar. O pacote inclui wheels Linux x86_64/CPython 3.12/glibc 2.28+ e Windows x64/CPython 3.12 em pastas separadas. Testes offline Linux/Windows passaram no GitHub Actions; homologação com bancos reais permanece pendente.


## Incrementos de assessment, validacao e carga por faixas

Veja [MELHORIAS_V3.md](MELHORIAS_V3.md): inventario com acoes por objeto, diagnostico protegido por PK/coluna, carga experimental por faixas de PK inteira, previa SQL Oracle/MySQL e workflow de testes Linux/Windows. O novo inventario nao amplia a carga para varios owners nem implementa CDC ou conversao completa de aplicacao.


Evidencia posterior de CI: testes offline em Ubuntu e Windows aprovados para o codigo `7aa971d`. Execucao: https://github.com/genivas/data_utils/actions/runs/48062102132. Isso nao comprova migracao com bancos reais nem instalacao no servidor do cliente.


## LOBs em partes (opt-in)

A nova opcao `lob_mode: stream` usa Connector/Python puro, uma linha por transacao e verificacao SHA-256 incremental antes do commit. Suporta BLOB/CLOB/NCLOB com PK NUMBER simples, preserva NULL/vazio e respeita limites de packet/politica. O modo bounded permanece padrao. Veja [LOBS.md](LOBS.md), incluindo a fixture opcional e homologacao real pendente.
