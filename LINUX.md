# Executar no Linux: origem, destino ou servidor auxiliar

A ferramenta pode ser executada no servidor Oracle de origem, no servidor MySQL de destino ou em um terceiro servidor. O processo Python abre conexoes de rede com **ambos** os bancos; nao precisa ser instalado nos dois lados. Mesmo no servidor Oracle, configure host, porta e servico/PDB: esta preparacao usa o driver Thin, sem autenticacao local SYSDBA e sem exigir Instant Client ou cliente mysql.

O pacote inclui dependencias offline para **Linux x86_64, CPython 3.12, glibc 2.28 ou superior**. Python e o modulo venv/ensurepip devem estar instalados pelo administrador. Nao substitua o Python do sistema. ARM/aarch64, Alpine/musl, Python diferente de 3.12 e glibc anterior a 2.28 precisam de outro conjunto de wheels; nao use a pasta Windows.

## Conferir o servidor

```sh
uname -m
getconf GNU_LIBC_VERSION
python3.12 --version
python3.12 -m venv --help
```

Use uma conta de sistema operacional sem privilegios administrativos e uma pasta gravavel, com espaco para o pacote, ambiente virtual, planos, journal local e relatorios. O journal transacional da carga reside no MySQL. Se executar na origem ou destino, ajuste o paralelismo para nao competir excessivamente com o banco. Comece com `--parallel 1`; dimensione depois com medicoes no laboratorio.

O host precisa alcancar a porta configurada do listener Oracle e a porta configurada do MySQL (normalmente 1521 e 3306), resolver os nomes DNS e ler a CA de TLS MySQL. Use no certificado um nome compativel com o host configurado; mantenha a verificacao de identidade. O arquivo YAML usa caminhos **Linux**, por exemplo `/home/migrator/certs/ca.pem`, inclusive para diretorio de trabalho. Nao reutilize caminhos `C:\...`.

## Instalar sem internet

Extraia o ZIP em uma pasta exclusiva da ferramenta e entre nela. O uso de `sh` dispensa permissao executavel preservada pelo ZIP:

```sh
PYTHON=python3.12 sh ./setup_lab.sh ./wheelhouse-linux-x86_64-py312
```

Isso cria `.venv`, instala apenas a partir dos wheels locais e executa `lab.py doctor` sem conectar. Nao altera pacotes globais nem instala bancos. Nao copie uma `.venv` criada no Windows ou em outro servidor. Se o comando `python3` ja for Python 3.12, pode usa-lo em `PYTHON`.

Com internet e uma plataforma diferente, use `PYTHON=/caminho/python3 sh ./setup_lab.sh` para resolver as versoes fixadas. A disponibilidade dessas versoes para outra plataforma precisa ser validada; este pacote nao promete compatibilidade com todo Linux.

## Testar sem bancos

```sh
./.venv/bin/python lab.py selftest --output ./lab-results/offline-linux-001
./.venv/bin/python simulate_scenarios.py --output ./lab-results/cenarios-linux-001
```

Confira `tests.json` e `summary.json`. O HTML pode ser copiado para uma estacao com navegador. Para repetir a simulacao, use outra pasta de resultados.

## Conectar e testar em laboratorio

Leia `LAB.md` e prepare as contas e fixtures antes de continuar. Nenhuma das etapas abaixo cria automaticamente as contas de banco.

```sh
cp config.lab.linux.example.yaml config.local.yaml
chmod 600 config.local.yaml
# Edite config.local.yaml: host, servico/PDB, owner, database e caminhos Linux.
./.venv/bin/python lab.py doctor --config ./config.local.yaml --connect --prompt-passwords --output ./lab-results/connected-linux.json
```

Depois do diagnostico aprovado, usando somente o destino descartavel `migrator_lab_*` vazio e a aplicacao sem escritas:

```sh
./.venv/bin/python lab.py integration --config ./config.local.yaml --confirm-lab --prompt-passwords --output ./lab-results/real-linux-001
```

As senhas sao solicitadas no terminal sem eco. O teste grava dados, exercita interrupcao/retomada e deixa os objetos/journal para inspecao. Para outro teste, prepare outro destino vazio. Nao ha limpeza automatica.

Para operacao manual por fases com outras tabelas, configure as variaveis de senha descritas no README pelo mecanismo de segredos do ambiente e execute:

```sh
./.venv/bin/python migration_tool.py -c ./config.local.yaml --phase assess --tables TABELA1 TABELA2
./.venv/bin/python migration_tool.py -c ./config.local.yaml --phase plan
./.venv/bin/python migration_tool.py -c ./config.local.yaml --phase generate
./.venv/bin/python migration_tool.py -c ./config.local.yaml --phase migrate --offline-confirmed --parallel 1
./.venv/bin/python migration_tool.py -c ./config.local.yaml --phase validate
```

`--offline-confirmed` confirma a janela sem escritas da aplicacao; nao significa instalacao sem internet. Para retomar, use a mesma pasta/plano/SCN e `--resume` na fase migrate. O wrapper `sh ./migrate.sh --help` usa automaticamente a `.venv` Linux quando existe; ele chama a interface `ora2mysql.py`, distinta da interface YAML acima.

## Evidencia e limites

O pacote teve dependencias Linux resolvidas/baixadas para a plataforma declarada e scripts shell verificados. A maquina de preparacao e Windows: **instalacao no servidor Oracle/MySQL e migracao real ainda nao foram homologadas**. Rode primeiro as duas baterias locais no servidor Linux e preserve os resultados. Sucesso dessas baterias nao comprova conexoes, TLS, retencao de UNDO ou desempenho real.

Escopo atual: tabelas selecionadas de um owner Oracle para um database MySQL. Nao inclui MySQL para Oracle, CDC ou conversao completa de instancia/aplicacao.


Evidencia posterior de CI: testes offline em Ubuntu e Windows aprovados para o codigo `7aa971d`. Execucao: https://github.com/genivas/data_utils/actions/runs/48062102132. Isso nao comprova migracao com bancos reais nem instalacao no servidor do cliente.
