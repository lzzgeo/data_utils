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

Não houve push/PR ou alteração remota no GitHub. Não houve execução nos ambientes Dataprev.
