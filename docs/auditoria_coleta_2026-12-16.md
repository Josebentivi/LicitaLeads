# Auditoria do fluxo de coleta do LicitaLead

16 de dezembro de 2026 · Código presente no espaço de trabalho, incluindo alterações locais.

## Conclusão

O risco mais importante é registrar uma conclusão plausível com a evidência errada. Em testes isolados, houve troca de compra, manutenção de vencedores superados e atribuição de pagamento ao fornecedor errado. Antes de aumentar a concorrência, convém corrigir a validação de identidade, a ordenação das versões e a confirmação de cada lote.

A auditoria percorreu a entrada pela interface, API, CLI e agendador, a descoberta no PNCP e Compras.gov.br, a ingestão de documentos e resultados, as atas, os contratos, os pagamentos, a continuação e o diagnóstico. Não foram feitas correções, reparos ou coletas externas.

## Situação do acervo local

O diagnóstico do inicializador apontou o SQLite local na revisão `0037_dashboard_indexes`. A leitura usou `mode=ro` e `PRAGMA query_only=ON`. Os números descrevem o histórico encontrado nessa instalação, com datas conforme o registro em UTC. Execuções técnicas incluem etapas filhas e continuações.

| Medida | Resultado observado |
|---|---|
| Execuções em `crawl_runs` | 394, sendo 384 concluídas, 3 parciais e 7 com falha. |
| Coletas gerais | Duas interrompidas na etapa de contratos e uma parcial. Nenhuma das três terminou com todas as etapas bem-sucedidas. O registro de recuperação indica interrupção do processo. A causa da interrupção não foi determinada. |
| Último lote de contratos interrompido, iniciado em 01/12 | 98 registros encontrados no PNCP, 37 confirmados e 61 ainda pendentes. As 61 linhas possuem referências a duas respostas brutas preservadas. São registros a processar, possivelmente já conhecidos no acervo. |
| Portais municipais | As três tentativas em São Luís registraram HTTP 403. O histórico sugere exportação manual. A disponibilidade atual do portal não foi consultada. |
| Documentos | 881 de 1.182 documentos principais ativos e canônicos estavam pendentes. As duas filas automáticas, coletas e IA, estavam pausadas. O inventário também contém dez documentos ativos com OCR necessário. |
| Escopo do processamento | Em 26/11 e 01/12, todos os 100 arquivos selecionados em cada execução tinham sido criados antes do início daquela coleta. Em 01/12 foram criados 207 documentos principais que continuavam pendentes. |
| Contratos concluídos | Entre 364 execuções concluídas, 181 retornaram zero registros. Essas 181 somaram 36,6 dos 187,7 minutos de duração acumulada. Só em 27/11 foram 116 vazias em 184 execuções, somando 29,6 dos 70,5 minutos. |

O tempo de falhas reconciliadas após reinício inclui o intervalo com o aplicativo fechado. Por isso as durações acima consideram apenas execuções concluídas. Uma resposta vazia válida é necessária para confirmar cobertura.

### O que foi possível conferir nos dados existentes

- Nas 1.182 URLs de documentos principais ativos examinadas, órgão, ano e compra do caminho PNCP coincidiam com a listagem associada. O exame não atesta o conteúdo dos arquivos.
- Entre 43.459 pagamentos vigentes, 71 tinham contrato vinculado. Nesses 71, a comparação não encontrou CNPJ ou empresa divergente. Nenhuma das 43.459 linhas estava simultaneamente sem nome e sem CNPJ. Ausência de vínculo não comprova falta de pagamento.
- Os 5.579 contratos armazenados tinham número de controle PNCP. Não apareceu item identificado com mais de uma empresa distinta marcada como adjudicatária pelo PNCP. Esse recorte não atesta a atualidade individual de cada resultado.
- Não havia estado de sincronização incremental registrado em `collection_sync_states`. Os casos de corrida do agendador abaixo foram simulados.
- A existência de uma falha reproduzida não estabelece que ela tenha alterado o acervo real.

## Achados priorizados

As referências de linha correspondem à versão auditada. Cada cenário descreve o resultado observado e o comportamento a exigir no teste de regressão. Os exemplos com compras e fornecedores são sintéticos.

### Críticos · associação e validade dos fatos

**C1. Detalhe de outra compra aceito no Compras.gov.br.** A descoberta anunciou a compra 1, o detalhe devolveu a compra 2 e o item declarava a compra 1. A execução terminou `completed`, gravou a compra 2 com o item da compra 1 e marcou o trabalho como bem-sucedido. O conector também aceitou filhos com identificador divergente. Exigir detalhe único compatível com a consulta e conferir os identificadores declarados em cada filho. Preservar a resposta conflitante, sinalizar coleta parcial e impedir sua incorporação.

Referências em `app/connectors/compras_gov.py:394–453,477–527` e `app/services/ingestion/pipeline.py:1591–1624`.

**C2. Anexo oficial atribuído à compra errada.** A listagem da compra 3 indicou um arquivo cujo caminho identificava a compra 103. A validação de identidade devolveu o mesmo resultado usado para URLs desconhecidas. O download prosseguiu e o texto de teste gerou duas oportunidades na compra 3. Conferir órgão, ano, compra e sequencial quando publicados, distinguir conflito de identidade de formato desconhecido e impedir que um conflito gere evidências ou uma verificação reutilizável.

Referências em `app/connectors/pncp.py:481–500,1577–1578`, `app/services/documents/pncp_urls.py:56–80` e `app/services/ingestion/documents.py:209–216`.

**C3. Resultado retificado mantém o vencedor anterior.** Uma nova versão completa do mesmo resultado mudou de “Homologado” para “Não homologado”. A empresa continuou marcada como adjudicatária. Em outro teste, trocar o CNPJ no mesmo sequencial manteve duas empresas adjudicatárias. Reconciliar o resultado pela identidade oficial, registrar a retificação e submeter as conclusões dependentes à revisão. Exigir informação oficial inequívoca e resposta completa para retirar uma conclusão. Uma omissão isolada não comprova cancelamento.

Referências em `app/connectors/pncp.py:562–580` e `app/services/ingestion/pipeline.py:2841–2930`.

**C4. Resposta mais antiga sobrescreve itens, anexos e resultados.** Após a versão das 11h, uma resposta das 10h com datas oficiais explícitas preservou o horário do cabeçalho, mas substituiu o item, cancelou a empresa e inativou o anexo. A sequência 11h → 10h → 11h terminou com essas alterações indevidas por reutilização da verificação anterior. Registrar os horários dos filhos e rejeitar, na mesma transação, a regressão dos fatos dependentes. Manter a observação atrasada para auditoria.

Referências em `app/connectors/pncp.py:1331–1416` e `app/services/ingestion/pipeline.py:2474–2535,2841–2930`.

**C5. Pagamento de outro fornecedor continua compondo o total do contrato.** Após uma correção oficial do CNPJ do fornecedor de um contrato, o pagamento de R$ 100 do fornecedor anterior continuou vinculado, sem revisão, e o contrato apareceu como pago. Ao mudar uma identidade relevante, revalidar os vínculos, separar divergências da soma e preservar o histórico. O teste deve verificar também o estado de revisão.

Referências em `app/services/ingestion/pipeline.py:1705–1762,1831–1842` e `app/repositories/contracts.py:183–215`.

### Altos · perda de cobertura e alterações indevidas

**A1. Verificação antiga mascara falha posterior no PNCP.** Com o mesmo cabeçalho, uma primeira consulta de anexos recebeu 204. A reconsulta forçada recebeu 404, registrou o erro e ficou parcial, mas alterou um item. Na terceira coleta, o serviço simulado já oferecia o item corrigido e um edital. A aplicação fez apenas a descoberta, registrou reutilização e concluiu sem buscar nenhum dos dois. Tornar a aprovação antiga inelegível após tentativa posterior parcial ou conflitante que comprometa a versão. Manter a prova anterior no histórico. Cobrir a sequência inteira, inclusive a recuperação após o 404.

Referências em `app/services/ingestion/verified_versions.py:82–119,144–151` e `app/services/ingestion/pipeline.py:1246–1253,1532–1535`.

**A2. Ausência de situação reativa um documento retirado.** Na sequência ativo → inativo → campo `statusAtivo` ausente, o documento e duas oportunidades voltaram a ficar ativos sem novo download. Diferenciar situação ausente de reativação explícita. Só reabilitar os fatos derivados após confirmar a versão correspondente.

Referências em `app/connectors/pncp.py:1371` e `app/services/ingestion/pipeline.py:2734,2764–2796`.

**A3. Substituição de ata deixa evidências antigas vigentes.** Para uma URL sem identidade PNCP reconhecível, a rechecagem substituiu o texto e apagou os trechos anteriores. O evento, o prazo e a oportunidade permaneceram atuais, com a referência ao trecho ausente, mesmo após recálculo. Versionar também pela identidade local e pelo hash. Preservar os trechos antigos e só retirar fatos após a extração completa da substituição. Em documentos canônicos, atualizar também a fase quando o novo texto não gerar eventos.

Referências em `app/services/documents/identity.py:86–103,179–192`, `app/services/ingestion/processor.py:1027–1037,1173–1198,1277–1295` e `app/repositories/current_evidence.py:13–50`.

**A4. Páginas inconsistentes aceitas como coleção completa.** A página 1 anunciou duas linhas em duas páginas. A página 2 devolveu 204. Tanto anexos do PNCP como itens do Compras.gov.br foram dados como completos com uma linha. Também houve aceitação de totais decrescentes e de linhas repetidas com metadados de página diferentes. Validar os totais iniciais, a sequência, as identidades e as chaves de coleção esperadas para a operação. Impedir confirmação e retirada de fatos quando a resposta for contraditória. Preservar o 204 inicial legítimo.

Referências em `app/connectors/_common.py:329–354`, `app/connectors/pncp.py:1418–1523` e `app/connectors/compras_gov.py:1736–1803`.

**A5. Fusão de atas e contratos sem controle oficial.** Em três fluxos, dois cabeçalhos de mesmo número e período, com unidades 111 e 222 e compras distintas, geraram uma linha criada e uma atualizada. O contador indicava conflito, mas a coleta terminou concluída. Também foram geradas chaves contendo `None`. Exigir uma identidade substituta completa e específica da entidade. Preservar casos ambíguos para revisão e nunca enviar chaves internas a rotas que exigem controle PNCP.

Referências em `app/connectors/pncp.py:720–722,1287–1293`, `app/connectors/compras_gov.py:792–803,850–857,1061–1064,1586–1592,1808–1821` e `app/services/ingestion/pipeline.py:1686–1695,1946–1957`.

**A6. Limite de pagamentos reduz temporariamente o total vigente.** Um empenho com três parcelas de R$ 10 foi reimportado com limite de uma linha. O total vigente passou de R$ 30 para R$ 20, depois R$ 10 e só no fim voltou a R$ 30. Manter a versão já confirmada até que todo o novo grupo esteja disponível. Preparar o novo grupo na fila e trocar as versões em uma única transação.

Referências em `app/services/ingestion/collection_batches.py:700–740`, `app/services/ingestion/municipal_payments.py:656–705` e `app/services/ingestion/payments.py:654–689`.

**A7. Agendador assume lote manual ou retoma lote suspenso.** Com três compras e limite de uma por execução, um lote manual limitado foi escolhido pela primeira execução automática de filtros iguais. Após preparar a próxima continuação, um operador suspendeu o lote. Um plano novo respeitou a suspensão, mas executar o plano já preparado gravou o último registro e avançou a cobertura. Separar a origem manual da automática e revalidar origem, última execução, estado e versão do lote na transação de admissão, após adquirir a autorização da fonte.

Referências em `app/services/ingestion/collection_batches.py:45–60,101–125,793–805`, `scheduled_collections.py:69–82,134–157,161–175` e `pipeline.py:404–435,468–476`, todos sob `app/services/ingestion/`.

**A8. Continuação de pagamentos declara sucesso com uma página pendente.** Na coleta federal por empresa, a primeira página trouxe duas linhas, o limite era um e a segunda página falhou com HTTP 503. A continuação consumiu a linha salva e registrou execução concluída, sem diagnóstico, enquanto o lote permaneceu falho. A segunda página não foi recuperada. Exigir consistência entre o estado do lote e o da execução e repetir a página pendente mediante continuação válida.

Referências em `app/services/ingestion/payments.py:279–281,321–324,350–375`.

### Médios · retomada, diagnóstico e operação

**M1. Falha antiga persiste após recuperação sem paginação.** Em Imperatriz, um HTTP 503 seguido de HTTP 200 com dados manteve o lote falho. Em uma consulta de três compras por identificador, uma falha inicial foi seguida de duas continuações sem erro de registro. O lote continuou marcado como falho, inclusive quando restaram zero registros a processar. Distinguir a releitura de respostas salvas de uma nova resposta sem metadados de paginação. Atualizar o cursor da nova resposta sem perder o histórico anterior.

Referências em `app/services/ingestion/collection_batches.py:456–519,545–566` e `app/services/ingestion/pipeline.py:703–776,788–844`.

**M2. Erro HTTP em detalhes confundido com limite.** Em termos de contrato PNCP, um 404 na página 1 virou um diagnóstico genérico de termos incompletos. Na página 2, após um termo válido, o lote ficou limitado e elegível à continuação automática. No Compras.gov.br também houve perda do código HTTP em respostas parciais. Propagar código, operação e página, diferenciar falha técnica de orçamento esgotado e preservar a regra específica de exclusão confirmada por 410.

Referências em `app/connectors/pncp.py:990–1047,1522`, `app/connectors/compras_gov.py:427–466,477–527` e `app/services/ingestion/pipeline.py:155–170,2233–2266`.

**M3. Consulta vazia de contratos no Compras.gov.br gera exceção.** Um 204 ou 200 com lista vazia na primeira página, em consulta com CNPJ de órgão, provocou `AttributeError` ao acessar `.get()` em uma lista. Usar o leitor de paginação compatível com o formato recebido. Uma consulta suportada e integralmente vazia deve retornar `EMPTY`, com o registro bruto associado.

Referência em `app/connectors/compras_gov.py:642–666`.

**M4. Pagamento municipal aceito sem fornecedor identificável.** Uma resposta simulada do Fiorilli originou um registro vigente de R$ 20 sem nome nem CNPJ. Validar os dois campos antes da gravação de domínio, preservar a origem e apontar a linha recusada. Quando há nome e falta CNPJ, manter a linha sem vínculo para revisão.

Referências em `app/connectors/municipal_payments/fiorilli.py:391–420` e `app/services/ingestion/payments.py:610–618`.

**M5. Continuação aceita apesar de processamento documental ocupado.** Com a autorização `documents:processing` ocupada, a admissão de uma coleta que exigia documentos criou uma execução pendente. A execução falhou imediatamente ao tentar obter a mesma autorização. Usar a mesma lista de recursos na admissão e na execução. Recusar antecipadamente com 409 ou aguardar de forma explícita e cancelável, mantendo a proteção transacional.

Referências em `app/services/ingestion/continuation.py:52–77`, `app/api/routes/crawls.py:314–343` e `app/services/ingestion/pipeline.py:415–432,2941–2950`.

**M6. Barra final na URL de download do PNCP.** Quando o catálogo indicou um arquivo terminado em `/arquivos/1/`, o reconhecimento da identidade falhou e a requisição conservou a barra. Um servidor simulado que exigia `/arquivos/1` devolveu 404. Esse caminho é diferente da listagem de anexos. Normalizar somente caminhos PNCP identificados e conferidos com o catálogo. Conservar a URL recebida e a efetivamente consultada. O teste não comprova o comportamento atual do servidor público.

Referências em `app/services/documents/pncp_urls.py:7–33` e `app/services/ingestion/documents.py:209–216`.

**M7. Interrupção deixa a etapa geral sem referência aos contratos já iniciados.** A lista de execuções filhas só é devolvida após percorrer todos os órgãos. No histórico de 23/11, a etapa falhou com zero identificadores na lista, apesar de quatro execuções de contratos apontarem para a coleta geral. Em 01/12, a lista também ficou vazia, com uma execução filha e seus 61 registros pendentes. A tela monta o detalhe pelos identificadores dessa lista. Salvar a associação na criação da filha, congelar os órgãos do período e guardar a posição concluída por órgão. Recuperar a visualização pelo vínculo da filha quando a lista estiver incompleta.

Referências em `app/services/ingestion/complete_collection.py:230–244,382–425,548–587` e `app/services/complete_collection_views.py:65–97,178–191`.

## Melhorias de desempenho e uso

1. **Limitar a leitura da fila antes de reconstruir os objetos.** Em licitações e contratos, a consulta recupera todos os pendentes e só depois corta a lista. A reconstrução busca cada resposta bruta distinta separadamente. Em SQLite temporário com 500 linhas em 50 respostas, quatro medições deram mediana de 84,8 ms e 51 consultas para a leitura sem limite. Com limite de dez linhas, todas na primeira resposta, a mediana foi de 9,3 ms e duas consultas. É uma medição isolada de `pending_result`. O ganho total depende da distribuição das páginas e da rede. Aplicar o limite no SQL, carregar as referências em conjunto e consultar se ainda há trabalho. Não consumir orçamento de páginas novas com respostas salvas.

   Ver `app/services/ingestion/collection_batches.py:456–519,633–639` e `app/services/ingestion/pipeline.py:791–851,1120–1162`.

2. **Separar documentos da coleta e pendências gerais.** Hoje a coleta de licitações usa a fila global ordenada por criação. Os 100 arquivos examinados podem ser de coletas anteriores. Mostrar quantos documentos pertencem à seleção atual, quantos foram processados e quantos ficaram na fila. Reservar capacidade para as pendências antigas e exibir a pausa do agendador. O fim do lote documental não significa que todos os anexos da compra foram examinados.

   Ver `app/services/ingestion/pipeline.py:558–629`, `app/services/ingestion/processor.py:516–559` e `app/jobs/scheduler.py:68–78,265–266,394–400`.

3. **Evitar a repetição integral da etapa de contratos.** Registrar órgãos planejados, consultados, vazios, pendentes e com erro. Na continuação, começar pelos pendentes da mesma janela. Medir a latência de cada fonte e avaliar o uso incremental quando houver cobertura confirmada. Manter revisões periódicas, consultas vazias legítimas e limites de concorrência. Os 36,6 minutos de execuções vazias não representam economia garantida.

   Ver `app/services/ingestion/complete_collection.py:548–587` e `app/services/ingestion/scheduled_collections.py:54–133`.

## Ordem de trabalho sugerida

1. Criar regressões para C1 a C5, A1 e A4. Bloquear a associação de dados conflitantes antes que produzam conclusões ou sejam reutilizados.
2. Proteger a transição entre versões documentais, financeiras e de identidade nos cenários A2, A3, A5 e A6. Confirmar que uma falha deixa o último conjunto válido consultável e auditável.
3. Alinhar os estados da execução, do lote e do agendador. Cobrir A7, A8 e M1 a M7, inclusive cancelamento e reinício em pontos diferentes.
4. Comparar o tempo por fase, as consultas SQL, os acessos HTTP e as contagens finais com os mesmos dados. Separar a otimização do código de qualquer decisão sobre dados históricos. Fazer reconciliação inicialmente em modo de relatório, com revisão humana de ambiguidades e backup verificado antes de aplicar reparos.

## Validação e limites

- Python 3.12.10. A seleção de 53 arquivos de testes de unidade, integração e contratos offline passou com **554 testes em 374,11 segundos**, usando `--no-cov` e `-m "not live"`. Houve avisos do SQLAlchemy em migrações antigas sobre reflexão de índice baseado em expressão.
- Os casos adicionais usaram bancos temporários, respostas simuladas, conectores, serviços e consultas de leitura. M7 combina inspeção do código e histórico da instalação. As reproduções adicionais não integram a contagem da suíte nem foram adicionadas como testes permanentes.
- Não foi executada a suíte inteira da aplicação. Não houve teste de disponibilidade das fontes públicas, acionamento de IA, envio de mensagens, retomada das filas ou alteração do banco operacional.
