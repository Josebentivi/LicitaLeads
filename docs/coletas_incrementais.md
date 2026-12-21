# Coletas incrementais e histórico

## Janelas automáticas e versões verificadas

Licitações, atas e contratos conservam uma cobertura separada por fonte,
modalidade de coleta, filtros normalizados e endereços das APIs. A primeira
carga usa a janela configurada; as próximas rodadas partem do dia anterior ao
último dia confirmado (dois dias de sobreposição). A cada sete dias, uma
revisão percorre novamente a janela configurada. Pagamentos e importações
mantêm o comportamento anterior.

O marco só avança pelo fim do período consultado depois de confirmar todas
as páginas e registros, inclusive quando a resposta completa é vazia. Um
limite mantém o lote e seu período congelados. Falhas e cancelamentos precisam
de continuação explícita. Coletas manuais não avançam o marco automático.
Antes de confirmar a carga inicial ou a revisão do PNCP por publicação ou
vigência, o coletor também busca as atualizações ocorridas no período da carga.

O PNCP usa os feeds de atualização de licitações, atas e contratos. No
Compras.gov.br, a descoberta conserva os filtros oficiais de publicação ou
vigência: essas datas não comprovam atualização. Além da descoberta, cada
rodada revisita até `COMPRAS_RECHECK_BATCH_SIZE=100` identidades conhecidas,
priorizando as menos recentemente consultadas. A rotação dos documentos de
sessão permanece independente.

Uma comprovação de versão só nasce junto da gravação confirmada. Ela registra
fonte, identidade oficial, operação, data oficial e origem, hash do cabeçalho,
versão do adaptador e referências às respostas brutas. Em licitações PNCP,
`dataAtualizacaoGlobal` permite reutilizar detalhes, itens, resultados e catálogo
documental completos. Uma única consulta de detalhe, após ler os filhos,
completa os campos e confirma que a versão não mudou durante a leitura. Ela
continua exigindo uma resposta atual da fonte, mesmo em uma continuação;
não há uma consulta inicial de detalhe duplicada para cada registro descoberto
no feed com versão global. Versão ausente, anterior, divergente, evidência removida ou
adaptador alterado exige nova consulta.

Uma tentativa posterior incompleta ou com identidade conflitante impede a
reutilização da comprovação anterior. O histórico continua disponível. Isso
vale, por exemplo, para um 404 na listagem de anexos depois de uma primeira
consulta vazia. Uma página vazia no meio de uma lista anunciada como maior,
linhas com identidade repetida e totais incompatíveis exigem nova verificação.
Uma resposta 204 inicial continua válida para uma operação que admite lista vazia.

Quando a resposta HTTP já foi guardada para permitir a continuação do lote,
a validação atualiza a classificação daquele `SourceRecord`. A referência,
o corpo, o hash e o horário da resposta são preservados. Assim, a validação
não grava uma segunda cópia do mesmo corpo.

Na rotação automática dos processos ativos, o PNCP é consultado por número
de controle. A resposta atual permite reaproveitar itens, arquivos e resultados
quando `dataAtualizacaoGlobal`, o cabeçalho e a comprovação anterior conferem.
Uma versão alterada ou sem comprovação completa exige a consulta dos detalhes.
A rechecagem dos documentos de sessão continua independente.

Datas apenas de cabeçalho de atas, contratos e Compras.gov.br não dispensam
itens, termos, saldos, empenhos ou adesões. Quando a fonte fornece validadores
HTTP, uma resposta `304` pode confirmar o reaproveitamento da resposta completa
original; suas datas históricas são preservadas. `/crawls` mostra a estratégia,
o período efetivo e os contadores de registros e operações reaproveitados.
Execuções antigas deixam esses contadores indisponíveis.

API e serviço aceitam `force_refresh=true`; a CLI oferece `--force-refresh`
e os formulários, **Reconsultar detalhes já verificados**. Essa opção força as
consultas do período e permanece nas continuações, sem alterar as opções de
download ou extração. Os estados começam vazios após a migração: nenhuma
comprovação é inferida retroativamente.

**Repetir coleta** e **Tentar fonte novamente** criam uma nova execução com
reaproveitamento habilitado por padrão, mesmo quando a anterior usou consulta
completa. Os formulários oferecem a opção desmarcada **Reconsultar detalhes já
verificados** para forçar novamente. Os demais filtros e opções documentais são
preservados. **Continuar coleta** retoma o lote congelado com sua escolha
original de `force_refresh`; ela não é alterada na continuação.

## Endereços de documentos PNCP

Uma URL interna oficial como `https://pncp.gov.br:48707/pncp-api/v1/...`
só pode ser reconstruída como `https://pncp.gov.br/api/pncp/v1/...` quando
a resposta oficial armazenada identifica exatamente o mesmo órgão, compra e
arquivo. O resolvedor não remove portas de outros hosts nem interpreta caminhos
ambíguos. O download e cada redirecionamento continuam sujeitos a HTTPS,
DNS/IP público, host permitido, tamanho, assinatura e proteção de arquivos
compactados.

Para arquivos identificados no catálogo do PNCP, o endereço efetivo dispensa
a barra final. Um conflito de órgão, ano, compra ou sequencial impede associar
o arquivo à compra. A troca de conteúdo conserva os trechos e as evidências
anteriores, inclusive em documentos identificados localmente. A substituição
só passa a sustentar fatos depois de extraída. A ausência do campo de atividade
não reativa um arquivo retirado.

`Document.original_url` e o payload recebido permanecem intactos.
`Document.resolved_url` só é gravado após download bem-sucedido e confirmação
de que a versão e a atividade do documento continuam válidas. Novas evidências
usam esse endereço efetivo. Falhas históricas não são apagadas para abrir novas
tentativas; a retomada seletiva respeita o limite e o prazo existentes.

Repetir uma coleta conserva os cadastros reconhecidos por identidade oficial.
Os novos contadores distinguem **novos**, **alterados** e **sem alteração**.
Alterações somente na data da consulta ou na referência de origem não contam
como mudança de negócio. Uma alteração em item ou outro detalhe conta no
registro principal processado. Os contadores são por registro de cada fonte,
não uma contagem de empresas ou processos exclusivos entre fontes.

`records_updated` e `updated` continuam significando registros existentes
reprocessados, para compatibilidade. As respostas acrescentam `records_changed`,
`records_unchanged`, `records_stale_ignored` e `records_conflicted` nas coletas;
os resumos de pagamentos usam `changed`, `unchanged`, `stale_ignored` e
`conflicted`. Nas execuções legadas, os novos contadores ficam indisponíveis.

## Atualização de campos

Cada campo conserva sua origem e, quando publicada, a data oficial de
atualização. Datas de assinatura, publicação, vigência, empenho e pagamento
não são usadas como datas de atualização. Uma versão comprovadamente anterior
é guardada como observação rejeitada, sem substituir o valor aceito.

Quando datas não permitem ordenar versões, prevalece a última consulta e a
divergência fica destacada para revisão. Uma consulta iniciada/recebida antes
não ganha prioridade só porque sua transação terminou depois.

Campos ausentes, nulos ou vazios não apagam informação conhecida. Zero e
“não” continuam sendo valores válidos. Remoção exige indicação explícita do
adaptador e resposta completa. Desativação de documentos e cancelamento de
resultados continuam exigindo confirmação oficial completa.

O histórico aparece nos detalhes de contratações, atas e contratos, e pode ser
expandido na lista de pagamentos. Ele mostra antes/depois, decisão, fonte,
data da consulta, data oficial de atualização e data de processamento.
`GET /api/history/{entity_type}/{id}` aceita `procurement`, `price_registry`,
`contract` ou `payment`, com `page` e `page_size` (máximo 200).

O diário é transacional e preserva A → B → A. Seu início não reconstrói um
histórico anterior: os dados legados e seus registros brutos são preservados;
eventual reparo continua restrito ao `reconcile-data`, com backup.

## Continuar uma coleta

Os limites de páginas/registros passam a ser orçamentos de uma execução.
As respostas já recebidas e os registros ainda pendentes são guardados no
banco. Uma continuação mantém o período e os filtros originais, mesmo quando
ocorre em outro dia. Alterar filtros ou ampliar o período inicia outro lote.

Na tela Coletas, **Continuar coleta** cria uma nova execução do mesmo lote.
Também existem `POST /api/crawls/{id}/continue` (202, 404 ou 409) e
`python -m app.cli continue-crawl ID`. Uma segunda continuação concorrente é
recusada. O ponto de confirmação avança na transação que grava o registro.

Uma continuação manual de contratações ou pagamentos federais pode usar
`POST /api/crawls/{id}/continue?drain_pending=true` na execução mais recente do
lote. Para contratações, a fila inclui todos os documentos elegíveis vinculados
ao lote, inclusive falhas com prazo de nova tentativa vencido. Para pagamentos
federais, a execução faz passagens limitadas enquanto há avanço em datas ou
blocos pendentes. Datas que aguardam publicação conservam seu prazo.
Essa ação não habilita o agendador nem altera os filtros originais.

Ao tentar novamente um registro do PNCP que falhou, a coleta verifica a
identidade e a data global. Uma versão posterior passa a ser a referência da
tentativa, com itens, resultados e anexos consultados novamente. A conferência
final deve encontrar a mesma versão. A linha original permanece disponível para
auditoria. Falhas de detalhes contam uma vez por registro, inclusive quando o
cabeçalho foi salvo.

Para repetir uma etapa incompleta no TCE-MA, use **Consultar só o TCE-MA
novamente** em Coletas ou `POST /api/crawls/{id}/retry-tce` na coleta geral.
O histórico mantém o resultado original e o link para a nova execução.
Em caso de indisponibilidade, o diagnóstico aponta o recurso e o erro.
Se São Luís restringir o acesso ao portal, a seção **Importar CSV de São Luís**
em Pagamentos permite revisar a exportação oficial antes da gravação.

Quando o computador volta da suspensão com a API aberta, o LicitaLead acompanha
as coletas manuais iniciadas pelo painel, inclusive com o agendador pausado.
Se a tarefa antiga encerrar com a autorização vencida durante a suspensão,
o sistema confere o último lote, o vínculo da etapa e as autorizações antes de
reservar outra execução. A retomada automática cobre contratações, atas e contratos
com lote salvo. Ela conserva as etapas já encerradas da coleta geral, inclusive
eventuais falhas parciais. O histórico da execução interrompida indica a sucessora
em `cursor.resumed_by`. Cancelamentos, falhas já encerradas e desligamentos do
aplicativo exigem intervenção. Para uma coleta geral interrompida na etapa de
contratações pelo encerramento do aplicativo, use `POST /api/crawls/{id}/continue`
com o ID da coleta geral.

O PNCP consulta resultados de até quatro itens independentes em paralelo,
respeitando o limite global de conexões e o intervalo entre requisições.
A paginação de cada item continua em sequência e os resultados são reunidos
na ordem dos itens de origem.

Em licitações e contratos com limite por fonte, a leitura da fila traz no máximo
o limite mais uma linha para verificar se há trabalho seguinte. As respostas
de origem são lidas em grupos de até 500 identificadores. A repetição local
preserva a referência de origem e o orçamento de páginas novas. Uma consulta
nova bem-sucedida pode encerrar uma falha anterior mesmo sem metadados de página.

Na coleta geral, a etapa de contratos fixa os órgãos e a janela antes da
primeira consulta. A criação da execução de cada órgão e seu vínculo com o
plano são gravados juntos. Em caso de interrupção, **Continuar contratos pendentes**
abre uma execução só para essa etapa. A ação também está disponível pelo
endpoint e pelo comando acima, com o ID da coleta geral. O sistema consulta
o último estado de cada lote e pula órgãos concluídos, inclusive os que
retornaram zero contratos. Uma nova coleta geral faz sua própria revisão.
A tela mostra a contagem por situação e soma, por fonte, os tempos das
últimas execuções dos órgãos. Consultas simultâneas podem sobrepor esses tempos.
Para coletas antigas sem plano salvo, a tela procura as execuções vinculadas
pelo ID da coleta geral. É possível continuar os lotes identificados
individualmente. Não se deduz a lista de órgãos que faltava consultar.

Na coleta geral, a etapa de atas continua o mesmo lote enquanto houver trabalho
após o limite de uma execução e a fila avançar. Cada continuação usa o período e
as unidades já definidos, processa os registros salvos e grava pelas identidades
oficiais. Quando a fonte altera o total de uma paginação, a etapa pode retomar a
partição invalidada. Falhas persistentes e cancelamentos deixam o lote disponível
para continuação explícita.

O agendador retoma apenas lotes limitados de origem automática. Depois de
reservar a fonte, confere a origem, a versão, o estado e a última execução do
lote. Um plano desatualizado não avança a cobertura. A admissão da continuação
também verifica se o processamento documental está disponível quando necessário.
Importações manuais são continuadas pelo botão ou CLI, sem reenviar o arquivo.

Nas fontes paginadas, o conector reconstrói os resultados usando respostas
salvas localmente. A página de fronteira é consultada novamente antes de buscar
páginas novas. Se os totais publicados mudarem, a partição é invalidada e deve
ser reconsultada; a cobertura não é apresentada como completa. As URLs são
sempre construídas pelos adaptadores, nunca recebidas de um cursor externo.

A descoberta de atas no PNCP e Compras.gov.br usa uma fila contínua de páginas,
respeitando `HTTP_MAX_CONCURRENCY` (padrão 4) e o intervalo mínimo entre
requisições. Cada resposta libera uma vaga para a próxima página, sem esperar
o grupo inteiro. O buffer de respostas prontas é limitado a quatro vezes a
concorrência para evitar crescimento ilimitado enquanto uma página anterior
está pendente. A primeira página determina o total; as seguintes são processadas
na ordem numérica, mesmo quando chegam fora de ordem. A página de fronteira
de uma continuação é validada antes de buscar páginas posteriores. O orçamento
conta apenas páginas novas, e respostas já recebidas são preservadas inclusive
quando outra página falha. Use concorrência 1 para leitura sequencial.

HTTP 429 aplica uma pausa compartilhada pelo mesmo endereço de origem,
respeitando `Retry-After` e com espera mínima de 0,5 segundo. Requisições ainda
na fila revalidam a pausa antes de sair. O intervalo entre novas requisições
aumenta temporariamente; respostas 429 do mesmo período de pausa não multiplicam
essa redução repetidamente. A cada oito respostas bem-sucedidas posteriores à
última limitação, o intervalo volta gradualmente ao mínimo configurado. O teto
de concorrência e a configuração do operador permanecem os mesmos.

Respostas 429 de chamadas iniciadas antes de uma redução não aumentam novamente
o intervalo, mesmo se chegarem depois da pausa. Quando o ritmo se recupera, os
horários pendentes são cancelados e reagendados, respeitando o intervalo mínimo.
Isso evita manter reservas antigas de dezenas de segundos após a recuperação.

Os logs `connector_http_timing` registram espera de admissão e tempo de rede por
tentativa. `crawl_snapshot_timing` mede a gravação transacional da resposta bruta;
`connector_rate_reduced` e `connector_rate_recovered` mostram o intervalo vigente.
Esses sinais registram apenas fonte, host, página, execução, tempos e status,
sem cabeçalhos, parâmetros completos ou conteúdo das respostas. Tempos de várias
requisições simultâneas podem se sobrepor e não devem ser somados como duração
real da coleta.

Nos pagamentos municipais, um grupo de detalhes cortado pelo orçamento fica
armazenado sem substituir o agregado do empenho. Ao receber a última parte,
o sistema finaliza o grupo em uma transação, revisitando também as linhas já
preparadas. Empenhos diferentes continuam separados pela identidade oficial.
Um agregado continua sem data de pagamento, e não é somado aos seus detalhes.

## Consultar despesas municipais por função

Em **Pagamentos**, selecione o município de origem, a função orçamentária e o exercício do empenho.
**Fornecedores do recorte** agrupa os registros financeiros vigentes pelo CNPJ confirmado da empresa.
O número de registros de cada fornecedor abre a lista correspondente. O nome abre o dossiê.
Quando o portal publica somente o nome, a lista financeira, a API e o histórico preservam a
denominação de origem para conferência manual. A lista agrupada e o acesso ao dossiê exigem
um CNPJ confirmado. A coincidência entre nomes não cria vínculos.

A migração `0028_municipal_spending` lê as respostas Fiorilli/SCPI já arquivadas e cria um índice
local. Novas coletas alimentam o mesmo índice. A consulta combina a resposta de origem com
município, entidade, exercício e identificador oficial do empenho (PKEMP). A função guarda o
código e a descrição publicados. Um detalhe pode utilizar a classificação do empenho quando a
resposta do detalhe contém a chave e a resposta da mesma execução confirma o empenho.
Identidades ambíguas ficam sem classificação. Outros portais continuam pesquisáveis pela origem.

Abra **Conferir origem** para ver a identidade, o registro de fonte, o hash e o portal oficial.
As referências estruturadas PROC e NUMLICIT identificam o que o portal publicou. A conciliação
com processos e contratos segue as regras de identidade próprias. Agregados por empenho
preservam a fase e a ausência de data individual. A classificação não altera registros de
pagamento, vínculos, documentos ou histórico de auditoria.

## Identidade nos arquivos de pagamentos

CSV/JSON aceita `external_id`, `id_pagamento` ou `identificador_oficial`.
O identificador é associado ao portal informado em **Portal de origem**.
Reimportar o mesmo identificador nesse portal atualiza o pagamento; em outro
portal ele representa outra identidade. `source_updated_at`,
`data_atualizacao` ou `ultima_atualizacao` podem informar uma data oficial de
atualização, quando ela existir na exportação.

Sem identificador oficial, permanece a identidade pelo conteúdo integral da
linha e um aviso explica que uma linha alterada pode gerar outro cadastro.
Não há união automática por nome, valor ou semelhança. Linhas sem CNPJ válido
continuam sem conciliação e exigem revisão; sem CNPJ nem fornecedor, são rejeitadas.


## Atas automáticas: período, escopo e orçamento

Sem `PRICE_REGISTRY_LOOKBACK_DAYS`, a janela inicial e a revisão semanal seguem
`DEFAULT_LOOKBACK_DAYS` (30 dias por padrão). O período manual De/Até não altera
essa configuração.
As unidades conhecidas da UF e as fontes elegíveis são congeladas no lote. Sem unidades,
o scheduler registra o motivo e não consulta nacionalmente. Uma mudança no período ou no
conjunto de unidades cria outra cobertura; lotes nacionais antigos permanecem no histórico
para continuação explícita, com seus filtros intactos.

O limite de registros por fonte também reserva capacidade antes da descoberta de novas
páginas de atas, compartilhada entre unidades. Uma página final é sempre preservada inteira;
suas sobras ficam na fila. A continuação consome primeiro os registros salvos, com consulta
SQL limitada, antes de buscar mais páginas. Zero mantém a ausência desse limite. O total
informado pela fonte, cabeçalhos recebidos e registros selecionados são mostrados separadamente.
Falhas de fonte ou de registros que persistem exigem continuação explícita, inclusive
quando também existem sobras por limite.

Jobs automáticos disputam os mesmos leases por fonte/UF. Uma fonte ocupada adia o job sem
criar uma coleta falha nem avançar a rotação de rechecagem; fontes diferentes continuam
independentes. Histórico e fatos anteriores não são reparados automaticamente.

## Documentos da coleta e fila geral

O processamento limitado prioriza documentos elegíveis das compras do lote.
Em cada grupo, os mais antigos vêm primeiro. Quando há lugar para pelo menos
dois documentos, um quinto das vagas, com mínimo de uma, fica reservado para
as demais pendências. Um grupo pode usar as vagas livres do outro. Com uma
única vaga, a prioridade é da coleta. A repetição seletiva de documentos continua
restrita aos IDs solicitados.

Em **Coletas**, os totais por grupo distinguem os documentos selecionados,
os processados e os que ficaram de fora pelo limite. Os números retratam a
fila elegível no início da etapa. As falhas de processamento e a necessidade
de OCR têm diagnóstico próprio. Terminar um lote não garante que todos os
anexos de uma compra tenham sido examinados. A tela avisa quando o agendamento
das coletas está pausado ou desativado.

## Retificações e conciliação

Uma retificação oficial inequívoca de resultado pode retirar a adjudicação
anterior e encaminhar conclusões dependentes para revisão. Omissão ou paginação
incompleta não bastam. O relógio de cada item, resultado e documento impede
que uma resposta atrasada substitua a versão mais recente.

Quando muda a identidade relevante de um contrato, pagamentos incompatíveis
saem da soma e ficam disponíveis para revisão com a origem preservada.
Na importação limitada de parcelas municipais, a versão confirmada do empenho
permanece vigente até a troca do grupo inteiro em uma transação. Linhas
sem CNPJ nem nome de fornecedor são recusadas com diagnóstico. Na coleta
federal, consumir a fila salva não conclui o lote enquanto uma página com
falha continuar pendente.
