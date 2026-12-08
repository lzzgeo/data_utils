# LOBs: transporte em partes com checkpoint por registro

Implementacao de laboratorio, opt-in. O padrao continua `lob_mode: bounded`. O novo modo copia BLOB, CLOB e NCLOB usando locators Oracle e envio de parametros em partes pelo MySQL Connector/Python puro. Nenhum parametro global do banco e alterado. Nao houve homologacao em Oracle/MySQL reais nesta entrega.

## Como habilitar

Use o novo pacote e instale suas dependencias; `requirements-lab.lock` inclui `mysql-connector-python==26.10.0`. O wheel puro funciona nas duas plataformas distribuidas. O modo e definido no assessment e fica vinculado ao plano; nao pode ser trocado na retomada de uma carga anterior.

Exemplo YAML:

```yaml
options:
  lob_mode: stream
  lob_chunk_bytes: 65536
  lob_max_bytes: 67108864
  parallel_tables: 1
  max_connections: 2
```

`lob_max_bytes` limita a soma dos bytes UTF-8/binarios de todos os LOBs do registro. O limite efetivo tambem reserva margem para os escalares e protocolo dentro de `max_allowed_packet`. Nao significa permissao automatica para enviar 64 MiB caso o servidor aceite menos. O bloco e um teto; pode ser reduzido conforme orcamento por worker/packet. Comece com um worker e meca memoria/I/O/redo/tempo no laboratorio.

Linux (no Windows use `.\.venv\Scripts\python.exe`):

```sh
./.venv/bin/python migration_tool.py -c config.local.yaml --phase assess --tables DOCUMENTOS --lob-mode stream --lob-chunk-bytes 65536 --lob-max-bytes 67108864 --profile
./.venv/bin/python migration_tool.py -c config.local.yaml --phase plan
./.venv/bin/python migration_tool.py -c config.local.yaml --phase generate
./.venv/bin/python migration_tool.py -c config.local.yaml --phase migrate --offline-confirmed --parallel 1
./.venv/bin/python migration_tool.py -c config.local.yaml --phase validate --diagnose-differences
```

Nao passe novamente as opcoes LOB nas fases migrate/validate; elas sao recuperadas do assessment. Configuracoes de conexao/CA/credenciais seguem README.md. Na interface CLI direta, use `ora2mysql.py assess --owner APP --tables DOCUMENTOS --lob-mode stream ...` e as fases `plan/generate/run/validate` habituais.

`--profile` faz scans e agora informa nao nulos, vazios, total, maior comprimento e faixas de tamanho por coluna em `capacity.tables[].profile.lob_distribution`. BLOB e medido em bytes. CLOB/NCLOB usam unidades de caracteres Oracle, explicitamente diferentes de bytes UTF-8. Profiling cobre a tabela toda mesmo quando a carga sera filtrada; nao garante tempo/volume exato nem disponibilidade futura do SCN.

## Garantias do caminho novo

- Somente tabelas com PK NUMBER simples podem usar streaming nesta primeira versao. PK textual/composta e tabelas sem PK ficam no modo bounded ou exigem outro desenho. Nao existe fallback silencioso para carga parcial.
- Le uma linha Oracle por vez, com arraysize 1/prefetch 0 e AS OF SCN original. LOBs permanecem locators; a ferramenta nao cria arquivo temporario com seus conteudos.
- BLOB e transferido em bytes. CLOB/NCLOB usam offsets UCS-2 conforme o driver, avancados pelas unidades efetivamente lidas, e codificacao UTF-8 estrita. Janelas que cortam pares suplementares recebem tratamento de fronteira; sequencias invalidas sao rejeitadas, nunca substituidas silenciosamente.
- O adaptador MySQL usa conexao unica por worker para INSERT preparado, leitura de verificacao, journal e COMMIT. Nao usa uma segunda conexao para confirmar checkpoints.
- Cada registro e enviado integralmente. Antes do COMMIT, le de volta seus LOBs por `SUBSTRING(CAST(... AS BINARY),...)`, compara tamanho/SHA-256 incremental e valores escalares, e so entao atualiza o journal e confirma a mesma transacao.
- NULL e LOB vazio sao distintos. O caminho de envio trata vazio explicitamente para evitar parametro long-data sem partes. Nenhum valor e truncado para caber nos limites.
- O digest `lob-sha256-v1` representa tipo, tamanho UTF-8/binario e SHA-256 de cada LOB; nao materializa o valor para gerar JSON hexadecimal. Ao terminar a tabela, repete a verificacao global do conteudo.
- Validacao, verificacao antes de retomar e diagnostico por coluna tambem leem LOBs em partes. Resultados nunca gravam conteudo dos LOBs nos relatorios. Chaves de diagnostico continuam protegidas por padrao.

## Falhas e retomada

Falha de leitura/escrita/hash antes do COMMIT reverte a linha e seu checkpoint. Registros anteriormente confirmados permanecem. Retomada usa a mesma pasta, plano, SCN e politica:

```sh
./.venv/bin/python migration_tool.py -c config.local.yaml --phase migrate --offline-confirmed --resume --parallel 1
```

Nao retoma no meio de um LOB: reinicia o registro incompleto. Se a resposta do COMMIT se perder, consulta o journal e revalida o destino antes de decidir continuar; nao repete o INSERT cegamente. Se o conteudo/DDL de destino mudar, bloqueia. Expiracao de UNDO/versoes do LOB bloqueia o SCN antigo e pode exigir nova execucao em outro destino vazio revisado; nao muda snapshot automaticamente.

## Limites operacionais

- Streaming limita buffers do cliente, nao elimina `max_allowed_packet` nem os limites do protocolo/tipo MySQL. Limite de parametro inteiro tambem se aplica ao envio em partes. Valores acima do limite efetivo sao recusados. Nao e suporte a LOB arbitrariamente grande.
- O servidor pode acumular o parametro inteiro e gastar memoria/UNDO/redo/binlog; uma linha grande continua sendo transacao grande. `max_total_batch_bytes` nao e limite de memoria do servidor nem garantia de RSS do processo.
- A verificacao antes do commit adiciona leitura do destino; a verificacao global e a retomada tambem fazem I/O. SUBSTRING repetido pode ter custo importante. Sem promessa de aceleracao antes de benchmark real.
- Pode paralelizar tabelas distintas pelo teto global. Nao habilite `--segments-per-table > 1` em tabelas com LOB; essa combinacao permanece bloqueada.
- BFILE, XMLTYPE, JSON nativo e tipos de objeto nao sao abrangidos. Alterar armazenamento para objetos/arquivos externos requer desenho de aplicacao separado.
- Sem CDC nem escrita concorrente da aplicacao. Retencao de versoes dos LOBs deve cobrir toda carga/validacao/retomada.

## Testar agora e homologar depois

```sh
./.venv/bin/python lab.py selftest --output ./lab-results/lobs-offline-001
./.venv/bin/python -m unittest -v test_lob_streaming
```

Os testes locais usam locators sinteticos em UCS-2, transacoes SQLite e a rotina real de geracao de pacotes long-data do Connector sem rede. Cobrem Unicode/emoji, valores vazios/null, varios LOBs, limites, corrupcao de escrita, desconexao, erro de snapshot e COMMIT incerto. Um teste mede memoria do loop de envio sintetico; nao homologa consumo do servidor.

Para ambiente real descartavel, revise `lab_fixture_lobs.sql` (ainda nao executado em Oracle real), prepare contas/permissoes/CA conforme LAB.md e use `config.lab.lobs.example.yaml`. A fixture exige Oracle AL32UTF8 e quota adequada; nao limpa objetos existentes. Cria tres registros com CLOB/NCLOB/BLOB: conteudo repetido com Unicode/binario, NULL e vazio.

```sh
cp config.lab.lobs.example.yaml config.local.yaml
# Edite hosts, usuarios, PDB, owner, database migrator_lab_* vazio e CA.
./.venv/bin/python lab.py doctor --config config.local.yaml --connect --prompt-passwords --output lab-results/lobs-connected.json
./.venv/bin/python lab.py integration --config config.local.yaml --confirm-lab --prompt-passwords --output lab-results/lobs-real-001
```

O segundo comando grava no destino e exercita interrupcao/retomada. Preserve evidencias e compare tambem nulos/vazios e tamanho/hash dos tres LOBs. Confirmacao final exige testes reais com os tamanhos, versoes, rede e concorrencia esperados.

Fontes de interface: [LOB Oracle 4.0](https://python-oracledb.readthedocs.io/en/v4.0.0/api_manual/lob.html), [Connector/Python prepared/IOBase](https://dev.mysql.com/doc/connector-python/en/connector-python-api-mysqlcursorprepared.html), [limite long-data MySQL](https://dev.mysql.com/doc/c-api/8.4/en/mysql-stmt-send-long-data.html). As versoes utilizadas estao fixadas no pacote; futuras mudancas exigem nova validacao.
