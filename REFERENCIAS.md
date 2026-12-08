# Referências examinadas e escopo do incremento

## Base solicitada

- https://github.com/lzzgeo/data_utils/blob/master/ora2mysql.py
- Commit obtido: `8a39f3778fc7b742f12bd8a0256b709c893cd9f7`.
- O clone contém somente `ora2mysql.py` e `dmp2ora.py`, sem LICENSE na raiz. Não inferir licença permissiva pela publicação pública. Confirmar direitos de distribuição antes de publicar um derivado. Nenhuma licença foi atribuída ao código original nesta alteração.
- Revisão estática do script: Python 2; dependências auxiliares `utils`/`logManager` ausentes no clone; alteração de parâmetro interno via ALTER SYSTEM; DROP automático; MyISAM; NULLABLE=Y convertido incorretamente em NOT NULL; argumentos incluindo senha impressos; exceções engolidas com contagem de sucesso potencialmente enganosa.
- O novo ponto de entrada substitui esses caminhos. A migração não usa nem importa o script `dmp2ora.py`, que ficou fora do escopo.

## Referência complementar

- https://github.com/e-dot/oracle2mysql
- Commit obtido: `45590f5463c4a5d01484bd91191157b4bb9b0e7e`.
- LICENSE Apache-2.0 presente; preservar termos/avisos se houver incorporação de código no futuro. Neste incremento foi feita implementação independente em Python; nenhum trecho Node foi incorporado.
- Ideias examinadas: mapeamento explícito de owner/schema, lista de tabelas e tamanho de lote configurável.
- Caminhos rejeitados: SYSDBA na conexão, DROP por padrão, MyISAM por padrão e dependências com faixas abertas antigas. Não executar o script original em produção como adaptador automático.

## Correções que prevalecem sobre o prompt amplo

1. Migração lógica Oracle ↔ MySQL não transporta páginas/datafiles. Não exigir igualdade entre o block size Oracle e innodb_page_size. FILE_BLOCK_SIZE tem regras próprias do InnoDB, incluindo diferenças para tabelas comprimidas; verificar a versão/formato alvo.
2. Em InnoDB, índices e páginas BLOB da tabela em general tablespace ficam nesse mesmo tablespace. Não prometer preservar TS_INDICES e TS_LOB separadamente com ALTER TABLE ADD INDEX ... TABLESPACE.
3. expdp produz dump Oracle: o MySQL não o importa diretamente. mysqldump também não produz automaticamente SQL compatível com Oracle. É necessário transporte/conversão apropriado e testado.
4. Não tratar OCI Database Migration, AWS DMS, GoldenGate, DG4ODBC, DBMS_CLOUD ou DBMS_CLOUD_MIGRATION como intercambiáveis. Validar produto, direção, versão, destino e matriz de suporte na documentação vigente antes de selecionar uma estratégia.
5. Separação física por tablespace não garante backup/PITR independente por área. Não inferir intenção de negócio apenas pelo nome; pedir mapeamento explícito.
6. Não garantir ALTER TABLE com LOCK=NONE, duração, crescimento ±10%, compressão/TDE, AUTOEXTEND ilimitado ou rollback de DDL entre engines. Planejar capacidade, privilégios, licenças e recuperação conforme o ambiente real.
7. DROP IF EXISTS não é sinônimo de idempotência segura. Destino existente requer conciliação e autorização específica; repetição deve preservar o estado.
8. Fixtures sem conexão servem para testes/exemplos e não liberam execução real como se fossem assessment conectado.

Documentação de apoio:
- https://dev.mysql.com/doc/refman/8.0/en/general-tablespaces.html
- https://dev.mysql.com/doc/refman/8.0/en/create-tablespace.html
- https://python-oracledb.readthedocs.io/en/latest/api_manual/defaults.html

## Próximos incrementos do prompt amplo

Na versão 2 foram adicionados snapshot SCN, checkpoint persistente transacional, retomada com reconciliação, estimativas/profiling de capacidade e suporte conservador a FK/índices/defaults. Consulte README.md para limites e homologação pendente. Próximos incrementos: inventário completo; motor de capabilities por direção/produto; MySQL → Oracle; conversão AST; CDC homologado; mapeamento lógico de tablespaces; identity; transporte de LOB muito grande; recuperação assistida de DDL incerto. Não há rollback automático integral.
