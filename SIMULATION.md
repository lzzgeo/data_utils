# Validação sem laboratório externo

```powershell
.\.venv\Scripts\python.exe simulate_scenarios.py --output lab-results\simulation-001
.\.venv\Scripts\python.exe lab.py selftest --output lab-results\offline
```

O primeiro comando executa 43 cenários dirigidos, com rede desabilitada por guarda no processo. Usa uma origem Oracle controlada e adaptadores transacionais SQLite em memória e arquivo, com threads reais nos cenários paralelos. Não exige hosts, contas ou bancos Oracle/MySQL. O segundo executa a bateria offline completa. As duas baterias se sobrepõem e seus totais não devem ser somados como testes independentes.

## Evidências

- summary.html: resultado por cenário; bloqueios esperados contam como sucesso do teste.
- summary.json: matriz de cenários, expectativas, testes executados, tempos e resultados.
- Sxx/test.txt e Sxx/result.json: saída e resultado do teste dirigido.
- Alguns cenários de dados também salvam observed.json e synthetic-destination.sqlite para inspeção do conteúdo fictício e journal.

O diretório não é sobrescrito quando já contém summary.json: escolha uma nova pasta para outra rodada.

## O que é exercitado

Carga/validação/relatórios, falhas antes e depois do commit, retomada sem duplicação, rejeição de chave duplicada, interrupção por operador, tabelas sem PK numérica, adulteração de dados/DDL, identidade do ambiente, SCN expirado por injeção de erro, decimal/Unicode/NULL/timestamps/binário/UUID, limites por bytes/LOBs, filtros e delta, PK/índice com nomes diferentes, espaço insuficiente, YAML e HTML.

Há uma transação SQLite real por bloco para testar o estado do journal junto aos dados. A origem e os erros de rede/Oracle são simulados. Decimais/timestamps de alta precisão são persistidos como texto e reconvertidos explicitamente pelo adaptador para conferir conteúdo sem arredondamento do SQLite. Isso não comprova armazenamento DECIMAL/DATETIME no MySQL real.

## Limites

Não reproduz o protocolo dos drivers, autenticação/TLS real, SQL/otimizador Oracle/MySQL, retenção de UNDO/LOB, commit implícito de DDL MySQL, performance em rede nem concorrência em produção. As regras de filtros e o DDL gerado têm testes locais; sua execução completa nos engines reais ainda exige o roteiro LAB.md. Um resultado aprovado aqui é validação da lógica sob as condições simuladas, não homologação Oracle/MySQL.
