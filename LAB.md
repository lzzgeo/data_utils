# Laboratório: instalação, diagnóstico e teste de migração

Este roteiro prepara um teste **Oracle 19c+ → MySQL 8.0+/8.4**, offline e com bancos descartáveis. A instalação e os testes locais foram exercitados com Windows x64/Python 3.12. A conexão e a homologação Oracle/MySQL reais ainda dependem de endpoints, TLS e contas de laboratório fornecidos pelo operador. Para executar no servidor de origem, destino ou auxiliar Linux, siga LINUX.md. Os testes offline Linux/Windows passaram no GitHub Actions; execução com bancos reais ainda precisa de homologação.

## 1. Instalar em ambiente isolado

Windows PowerShell, dentro do repositório:

```powershell
.\setup_lab.ps1
# Se python nao estiver no PATH:
.\setup_lab.ps1 -Python 'C:\caminho\python.exe'
```

Linux, com Python 3.11+ e módulo venv disponíveis (wheels offline incluídos para CPython 3.12/x86_64/glibc 2.28+):

```sh
sh ./setup_lab.sh
```

Os instaladores criam `.venv`, instalam `requirements-lab.lock` e executam diagnóstico de runtime sem conectar aos bancos. Não instalam bancos, Oracle Instant Client nem fazem alterações globais no sistema. O driver Oracle opera em Thin nesta preparação. As versões fixadas incluem dependências transitivas; wheels são específicas do SO/arquitetura/Python. O ambiente verificado é Python 3.12/Windows x64, não uma homologação de todos os SOs.

Para um host sem internet, em uma máquina conectada **compatível com a plataforma/Python do laboratório**:

```text
python -m pip download --only-binary=:all: -r requirements-lab.lock -d wheelhouse
```

Transfira código e wheelhouse e use `./setup_lab.ps1 -Wheelhouse C:\transferencia\wheelhouse` ou `sh ./setup_lab.sh /transferencia/wheelhouse`. Não transfira `.venv` entre máquinas. Senhas/configurações reais não acompanham o pacote.

## 2. Testar o programa sem bancos

```powershell
.\.venv\Scripts\python.exe lab.py selftest --output lab-results\offline
.\.venv\Scripts\python.exe lab.py doctor --output lab-results\runtime.json
```

No Linux, troque `.venv\Scripts\python.exe` por `.venv/bin/python` e use `/` nos caminhos. O selftest não importa o teste de integração real, mesmo que MIGRATOR_LAB esteja definido no ambiente. Resultados: `tests.txt` e `tests.json`. Sucesso aqui significa teste de software local, não migração homologada.

## 3. Preparar origem e destino descartáveis

Peça ao DBA um usuário Oracle `MIGRATOR_SRC` em uma PDB de laboratório, com quota no tablespace adequado, e uma conta MySQL `migrator_writer` com database vazio `migrator_lab_001` e TLS configurado. Os nomes são exemplos; ajuste antes de executar scripts.

- `lab_prereqs_oracle.sql`: permissões mínimas de preparação e leitura das views utilizadas, com quota limitada; revisar tablespace/owner e executar manualmente como DBA na PDB correta.
- `lab_fixture_oracle.sql`: executar manualmente como dono do schema vazio (por exemplo, SQL*Plus: `@lab_fixture_oracle.sql`). Interrompe em erro; não apaga tabelas existentes.
- `lab_prereqs_mysql.sql`: criar database e conceder privilégios a uma conta **já existente**, ajustando o host da conta. Executar manualmente como administrador do laboratório.

Não são necessários SYSDBA na aplicação nem mudanças globais de FOREIGN_KEY_CHECKS, UNIQUE_CHECKS ou binlog. O default de preservação de nomes exige lower_case_table_names=0. Se aceitar normalização de case no laboratório, registre `options.preserve_case: false`; não altere a configuração global automaticamente.

Origem: três registros em M2M_PARENT e três em M2M_CHILD, cobrindo FK, índice comum, índice de PK com nome diferente da constraint, default textual, NULL, DECIMAL de 20 dígitos, negativo, DATE com horário, TIMESTAMP com microssegundos, CLOB, BLOB e RAW(16). Certifique-se de executar o SQL com charset cliente compatível com os acentos. O owner consulta as próprias tabelas; uma conta leitora separada precisa de SELECT e FLASHBACK apropriados sobre cada tabela.

O teste precisa manter o mesmo SCN entre execução interrompida e retomada. UNDO e versões de LOB devem permanecer disponíveis; o preflight valida apenas uma leitura no SCN corrente, sem garantir retenção futura.

## 4. Configurar sem gravar senhas

Copie `config.lab.example.yaml` para `config.local.yaml` e ajuste host, serviço/PDB, usuários, database e CA MySQL. `config.local.yaml` é ignorado pelo Git. `lab.tables` define as fixtures; `options.raw_to_char: true` inclui RAW(16)→UUID no teste real.

```powershell
Copy-Item config.lab.example.yaml config.local.yaml
.\.venv\Scripts\python.exe lab.py doctor --config config.local.yaml --connect --prompt-passwords --output lab-results\connected.json
```

`--prompt-passwords` solicita ORA_PASSWORD e MYSQL_PASSWORD sem eco em terminal interativo; os valores ficam apenas no processo. Alternativamente, forneça essas variáveis no ambiente pelo mecanismo de segredos do laboratório. Não passe senhas na linha de comando e não as salve no YAML.

O diagnóstico conectado realiza somente leitura: verifica identidade, metadados/mapeamentos suportados, nomes ausentes no destino e uma consulta AS OF SCN. Confirma que a sessão MySQL negociou TLS e que a CA/identidade são verificadas. Não cria tabelas nem comprova privilégios de escrita; isso será exercitado no teste real. O JSON mostra nomes de variáveis ausentes, nunca seus valores.

## 5. Executar migração real com falha e retomada

Somente após o diagnóstico conectado passar, com a aplicação sem escritas e o database de destino vazio:

```powershell
.\.venv\Scripts\python.exe lab.py integration --config config.local.yaml --confirm-lab --prompt-passwords --output lab-results\real-001
```

O comando exige confirmação explícita de laboratório e database começando por migrator_lab. Faz assessment → plano → geração → carga em blocos de 2, provoca uma interrupção após um bloco confirmado, retoma com o **mesmo SCN** e valida conteúdo/DDL. Índices e FK são aplicados após os dados. O teste não é CDC nem limpeza de uma base existente.

Evidências ficam preservadas em:

```text
lab-results/real-001/tests.txt
lab-results/real-001/tests.json
lab-results/real-001/migration/assessment.json
lab-results/real-001/migration/plan.json
lab-results/real-001/migration/run.json
lab-results/real-001/migration/events.jsonl
lab-results/real-001/migration/run_report.md
lab-results/real-001/migration/validation.json
lab-results/real-001/migration/*.html
```

Para aprovação: `tests.json` deve indicar `real_database_integration_passed: true`; run.json deve terminar succeeded; todas as tabelas/checks de validation.json devem passar. Nas fixtures fornecidas, conferir três linhas por tabela e o horário/microssegundos, decimal, binários e UUID convertidos. Sucesso da suíte local não satisfaz esse aceite.

Os dados e o journal são deixados no destino para inspeção. Nova rodada requer outro database migrator_lab_* vazio e outra pasta de evidências, ou limpeza manual revisada. A ferramenta não executa DROP/TRUNCATE de recuperação. Se a suíte falhar numa etapa sem resposta de DDL, preserve o estado e siga run_report.md; não edite o SCN nem apague journals para forçar continuação.

## O que continua pendente

Homologação dos endpoints reais (incluindo carga paralela e instalação no servidor Linux); LOB arbitrariamente grande por streaming; migração reversa; CDC; conversão procedural e identity. O laboratório inicial testa somente o subconjunto implementado, com falhas e limites explícitos.


Evidencia posterior de CI: testes offline em Ubuntu e Windows aprovados para o codigo `7aa971d`. Execucao: https://github.com/genivas/data_utils/actions/runs/48062102132. Isso nao comprova migracao com bancos reais nem instalacao no servidor do cliente.


## Laboratorio especifico de LOBs

Veja [LOBS.md](LOBS.md), `config.lab.lobs.example.yaml` e `lab_fixture_lobs.sql`. O modo stream e opt-in, exige PK NUMBER simples e usa um registro completo por transacao. O teste real suporta essa politica pelo YAML; a fixture adicional ainda nao foi executada em Oracle real.
