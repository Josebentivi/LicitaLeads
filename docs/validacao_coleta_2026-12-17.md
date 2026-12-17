# Validação das correções na coleta

17 de dezembro de 2026 · [Auditoria original](auditoria_coleta_2026-12-16.md) · [Operação e retomada](coletas_incrementais.md)

Os cenários abaixo usam dados sintéticos, bancos temporários e respostas controladas.
As correções valem para o processamento a partir desta versão. Os testes não
corrigem registros históricos, não consomem pendências do operador e não mudam
a pausa do agendador real.

## Resultado dos testes

Foram verificados **1.671 casos distintos**. A cobertura com medição de ramos
foi de **84,17%** nos grupos locais, acima do mínimo de 80%. Ruff, formatação,
análise de tipos dos 194 arquivos da aplicação e `git diff --check` passaram.

| Grupo | Casos aprovados |
|---|---:|
| Unitários | 872 |
| Integração | 772 |
| Navegador | 14 |
| Sistema | 4 |
| OCR em português | 1 |
| Formatos dos conectores, com respostas salvas | 6 |
| Consultas públicas ao PNCP e ao Compras.gov.br | 2 |
| **Total** | **1.671** |

Na primeira execução, a contagem de documentos do painel perdeu o uso do
índice de cobertura. A consulta corrigida desconta as versões antigas
separadamente. Dois testes de rechecagem passaram a verificar tanto o hash
histórico quanto o da versão aceita. O teste de mudança de fornecedor
passou a conferir a alteração pelo ID do participante anterior.

A validação final local dividiu a suíte em quatro grupos com bases temporárias
independentes. Dos 1.669 casos locais, 1.665 passaram na primeira tentativa
dessa rodada. Três testes de navegador e um de isolamento de subprocesso
excederam o tempo durante a execução concorrente. Todos os quatro passaram
em sequência com os mesmos limites, sem alterações adicionais. O cálculo de
cobertura combina os quatro grupos e a repetição. A contagem de casos
foi conferida contra a lista do pytest, desconsiderando somente os horários
embutidos nos parâmetros de quatro arquivos ZIP sintéticos.

Os dois testes públicos passaram na execução separada com
`RUN_LIVE_CONTRACT_TESTS=true` e `pytest tests/contract -m live --no-cov`.
Eles verificam consultas de descoberta com até duas páginas por conector.
Os testes de HTTP 404, conflito entre anexos e retificações usam respostas
simuladas. O resultado não garante a disponibilidade futura dos portais.

## Cinco falhas críticas

| ID | Resultado exigido | Teste de regressão |
|---|---|---|
| C1 | Recusar cabeçalhos e itens de outra compra, preservar a resposta e sinalizar a falha. | [Compras.gov.br](../tests/integration/test_collection_audit_regressions.py) |
| C2 | Bloquear arquivo oficial de outra compra antes do download e da geração de fatos. | [Identidade do catálogo](../tests/integration/test_document_catalog_identity.py) |
| C3 | Retificar a adjudicação no mesmo sequencial, encaminhar derivados para revisão e recusar vencedores incompatíveis. | [Resultados](../tests/integration/test_procurement_revisions.py) |
| C4 | Impedir que itens, anexos e resultados atrasados substituam fatos mais recentes, inclusive após a troca de arquivo. | [Versões da compra](../tests/integration/test_procurement_revisions.py) e [do documento](../tests/integration/test_document_revisions.py) |
| C5 | Ao corrigir o fornecedor, excluir o pagamento incompatível da soma e guardar a origem e a revisão. | [Conciliação](../tests/integration/test_recuperacao_pagamentos.py) |

## Oito falhas de prioridade alta

| ID | Resultado exigido | Teste de regressão |
|---|---|---|
| A1 | Após uma lista vazia e uma reconsulta com HTTP 404, consultar novamente os filhos e recuperar o anexo. | [Comprovação de versão](../tests/integration/test_procurement_revisions.py) |
| A2 | Manter o documento retirado quando o estado é omitido e conferir a versão antes de reativar os fatos. | [Atividade](../tests/integration/test_document_revisions.py) |
| A3 | Preservar trechos anteriores, aguardar a extração da substituição e atualizar os fatos e a fase do processo. | [Substituição](../tests/integration/test_document_revisions.py) |
| A4 | Recusar listas contraditórias, duplicadas, truncadas ou incompatíveis com a operação. | [Paginação](../tests/unit/test_connector_integrity.py) |
| A5 | Separar atas e contratos de unidades ou compras distintas. Uma chave local incompleta não serve para identificar a entidade. | [Identidade alternativa](../tests/unit/test_connector_integrity.py) |
| A6 | Manter as três parcelas confirmadas de R$ 10 durante a reimportação limitada, até a troca em uma transação. | [Parcelas](../tests/integration/test_recuperacao_pagamentos.py) |
| A7 | Recusar lote manual, suspenso ou alterado desde o planejamento automático, sem avançar a cobertura. | [Agendamento](../tests/integration/test_collection_audit_regressions.py) |
| A8 | Exigir a recuperação da página federal com falha, mesmo após consumir registros já salvos. | [Continuação federal](../tests/integration/test_recuperacao_pagamentos.py) |

## Sete falhas de prioridade média

| ID | Resultado exigido | Teste de regressão |
|---|---|---|
| M1 | Atualizar o diagnóstico quando a fonte se recupera sem paginação e preservar o cursor na releitura local. | [Descoberta](../tests/integration/test_collection_audit_regressions.py) e [pagamentos](../tests/integration/test_recuperacao_pagamentos.py) |
| M2 | Preservar operação, página e código HTTP de uma falha em detalhes, inclusive após uma primeira página válida. | [Falha HTTP](../tests/unit/test_connector_integrity.py) |
| M3 | Aceitar 204 ou primeira lista vazia de contratos do Compras.gov.br e preservar a resposta. | [Contratos vazios](../tests/unit/test_connector_integrity.py) |
| M4 | Recusar a linha municipal sem CNPJ nem fornecedor e manter a origem auditável. | [Identificação](../tests/integration/test_recuperacao_pagamentos.py) |
| M5 | Recusar a continuação antes de criar uma execução quando o processamento documental necessário está ocupado. | [Admissão](../tests/integration/test_collection_audit_regressions.py) |
| M6 | Retirar a barra final apenas do download PNCP identificado e compatível, mantendo a URL original. | [URL efetiva](../tests/unit/test_connector_integrity.py) |
| M7 | Salvar o vínculo do órgão com a coleta geral na criação da execução e recuperar vínculos antigos pela filha. | [Plano de contratos](../tests/integration/test_contract_plan.py) |

## Desempenho e cobertura por rodada

| Cenário | Antes | Depois |
|---|---|---|
| [Leitura da fila](../tests/integration/test_collection_batch_staging.py) com 500 contratos em 50 respostas e orçamento de 10 | 51 consultas SQL e mediana de 294,9 ms | 2 consultas SQL e 19,8 ms para 10 registros mais 1 de controle |
| [Documentos](../tests/integration/test_collection_audit_regressions.py) com 674 antigos, 207 da coleta e 100 vagas | 100 antigos e nenhum da coleta, seleção em 2,40 ms | 20 antigos e 80 da coleta, seleção em 5,72 ms |
| [Contratos](../tests/integration/test_contract_plan.py) de três órgãos em duas fontes, interrupção após concluir um órgão sem registros | Reiniciar os três órgãos exigiria seis consultas | A continuação executou quatro consultas para os dois órgãos pendentes. Quando só uma fonte falhou, apenas ela foi consultada novamente. |

As medições de fila comparam a implementação anterior e a atual no mesmo SQLite
temporário, com aquecimento e quatro repetições alternadas. Sem limite, a versão
atual leu os 500 registros em duas consultas, com mediana de 104,2 ms. Na seleção
documental foram oito repetições por estratégia depois do aquecimento. O custo
adicional inclui a separação e contagem dos dois grupos. Não houve download nem
extração nesse ensaio. Tempos locais variam com a carga da máquina. Não se pode
extrapolá-los para a duração da coleta completa ou para a latência dos portais.

A retomada de contratos usa somente a cobertura confirmada do plano original.
Uma nova coleta mantém as revisões periódicas e volta a consultar órgãos sem
registros. Nenhuma fonte ganhou concorrência adicional.
