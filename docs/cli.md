# CLI e scheduler

A CLI fica em `app/cli` e também é exposta como `licita-lead` após
`pip install -e .`.

```bash
python -m app.cli --help
licita-lead --help
```

## Comandos

| Comando | O que faz |
|---|---|
| `audit-sources` | Compara os OpenAPI vivos com os contratos conhecidos e grava `docs/source_audit_AAAA-MM-DD.md` |
| `piloto-tce-ma` | Cruza até 20 pregões da Prefeitura de São Luís com o TCE-MA e o Compras.gov.br e grava a auditoria em uma pasta própria |
| `crawl <pncp\|compras-gov>` | Coleta registros estruturados sem baixar documentos |
| `crawl-atas [pncp\|compras-gov\|all]` | Coleta atas de registro de preços (ARP) e itens publicados |
| `crawl-contracts [pncp\|compras-gov]` | Coleta contratos e, por padrão, itens e termos |
| `import-payments` / `import-payments-csv` | Consulta pagamentos federais ou importa CSV/JSON de portal |
| `continue-crawl ID` | Continua o lote e período fixos de uma coleta limitada, falha ou cancelada, usando a fila persistida |
| `enqueue-llm --all-extracted` | Enfileira análises de documentos elegíveis já extraídos |
| `prepare-test-browser` | Prepara o driver local de Edge ou Chrome antes da suíte offline |
| `reconcile-data` | Relatório de reparos legados; `--apply` exige backup verificado |
| `crawl-payments-municipal` | Coleta pagamentos dos portais de Sao Luis, Imperatriz, Timon, Caxias e Bacabal |
| `backfill-fields` | Recupera SRP/amparo legal/rota de contratação de payloads brutos já coletados |
| `process-documents` | Baixa e extrai documentos pendentes, detecta eventos e cria leads |
| `detect-events` | Reprocessa a detecção determinística sobre textos já extraídos |
| `calculate-deadlines` | Recalcula status de prazos e o efeito no scoring/leads |
| `enrich-contacts` | Enriquece contatos corporativos com domínio já evidenciado |
| `create-leads` | Cria/atualiza leads idempotentemente a partir de eventos confirmados |
| `run-pipeline` | Coleta → documentos → eventos → prazos → leads em um comando |
| `export-leads <arquivo.csv>` | Exporta os leads atuais em CSV UTF-8. Aceita `--busca` e `--incluir-historico`. |

### Opções principais

- `crawl`: `--uf` (padrão `MA`), `--days` (1–365, padrão 7), `--modality`
  (repetível), `--max-pages`.
- `crawl-atas`: `--days` (1–3650, padrão 365), `--max-pages`; a janela filtra
  a vigência inicial das atas no Compras.gov.br e o período de vigência no PNCP.
  Esse padrão da CLI é independente do formulário, que usa um período De/Até
  inclusivo preenchido com até 7 dias (ou a janela automática, se menor), e da
  janela automática herdada de `DEFAULT_LOOKBACK_DAYS` (30 no exemplo).
- `crawl-contracts`: `--uf`, `--days`, `--agency-cnpj`, `--start-date`,
  `--end-date`, `--skip-details`, `--max-pages` e `--force-refresh`.
- `crawl-payments-municipal`: `--source` (`all` ou uma fonte), `--year`,
  `--details` (pagamentos individuais por empenho) e `--cnpj` (filtro).
- `backfill-fields`: `--limit` (máximo de respostas brutas examinadas);
  processa em lotes de 200 respostas, sem carregar todo o histórico em memória.
- `process-documents` e `detect-events`: `--limit`.
- `enrich-contacts`: `--force` (executa mesmo com
  `CONTACT_SEARCH_ENABLED=false`).
- `run-pipeline`: `--uf`, `--days`, `--connector` (`pncp`, `compras-gov`,
  `all`), `--modality`, `--max-pages`, `--document-batch-size`,
  `--skip-documents`.

`crawl` e `run-pipeline` aceitam `--start-date` e `--end-date` juntos no formato
`AAAA-MM-DD`. Na descoberta por publicação, as datas são inclusivas e devem
estar nos últimos dois anos. Períodos com mais de 31 dias são consultados por
mês, com a possibilidade de continuar o mesmo lote em caso de interrupção.
Use `--government-sphere F|E|M|D` para filtrar pela esfera publicada e `--object`
para buscar termos no objeto e nos itens publicados. `--object-preset material-limpeza` é um
exemplo de atalho repetível. `--object-group` aceita `bens`, `servicos`,
`engenharia` e `obras`. O grupo direciona a pesquisa textual e a modalidade é
selecionada separadamente com `--modality`.
A coleta consulta os itens quando o cabeçalho sozinho não resolve o filtro.
Uma resposta incompleta mantém pendente qualquer candidato cuja correspondência
ainda precise ser confirmada.

### Piloto de pregões do TCE-MA

```powershell
python -m app.cli piloto-tce-ma --inicio 2026-05-01 --fim 2026-07-31 --saida "$env:LOCALAPPDATA/LicitaLeads/pilotos/sao-luis"
```

Use uma pasta nova em `--saida`. A consulta seleciona até 20 pregões eletrônicos
do CNPJ municipal `06307102000130`, UASG `980921`, pela data de publicação no
PNCP e pelo número de controle em caso de empate. As datas são inclusivas e
devem estar no mesmo ano. Use `--limite` para uma amostra menor.

O SINC-Contrata fornece procedimentos, licitantes, resultados e contratos. O
conector pagina pelo filtro `enteId=2111300` e verifica o ente e a continuidade
das páginas recebidas. O vínculo ao PNCP exige o controle oficial e os campos
compatíveis de órgão, número, ano e modalidade. A partir dele, o vínculo às
linhas do TCE-MA usa o CNPJ do órgão e o identificador do procedimento. Registros
com identidade conflitante ou incompleta ficam para conferência. O relatório
mostra arquivos do PNCP, referências documentais do TCE-MA, itens do Compras.gov.br
e a comparação dos CNPJs em resultados do item 1.

Para incluir observações da página pública, passe `--origem` com um arquivo JSON
UTF-8 contendo uma lista de objetos. Cada objeto informa `controle_pncp`, `url`
oficial e `observado_em` com fuso horário. `controle_exibido` registra o controle
mostrado na página. Para o item 1, informe também `url_item` e, conforme observado,
`propostas_visiveis`, `cnpjs`, `termo_julgamento` ou `termo_homologacao`. Os dados do
item entram na comparação quando a URL e o controle conferem com o PNCP.

A execução grava `relatorio.md`, `comparativo.json` e `fontes.sqlite3`. Os IDs
de `SourceRecord` no JSON apontam para a base isolada de auditoria, com a
projeção dos campos utilizados e o hash da resposta original. A execução é
sob demanda e mantém os registros como observações para análise. Um lote
parcial fica sinalizado no relatório e retorna código `2`.

### Exemplos

```bash
python -m app.cli crawl pncp --uf MA --days 7
python -m app.cli crawl compras-gov --uf MA --days 7
python -m app.cli crawl-atas all --days 30
python -m app.cli crawl-contracts pncp --days 30 --agency-cnpj 00000000000191
python -m app.cli import-payments --cnpj 00000000000191 --year 2026
python -m app.cli import-payments-csv pagamentos.csv --fonte "Portal Municipal"
python -m app.cli import-payments-csv pagamentos.json --fonte "Portal Municipal"
python -m app.cli crawl-payments-municipal --source all --year 2026
python -m app.cli crawl-payments-municipal --source imperatriz --year 2026 --details
python -m app.cli backfill-fields
python -m app.cli run-pipeline --uf MA --days 7
python -m app.cli process-documents --limit 30
python -m app.cli export-leads leads.csv
python -m app.cli audit-sources
```

O CSV identifica empresa, órgão, processo, evento, motivo, nota e situação da oportunidade.
Quando disponíveis, inclui a fonte, o registro de origem, o documento, o trecho, a página e o
localizador da evidência. A coluna `status_prazo` considera o instante de `emissao_utc` e
`status_prazo_gravado` conserva o estado registrado no último cálculo. Datas expressas e
estimadas têm colunas próprias. Com `--incluir-historico`, confira `validade` antes de usar
cada linha. Na tela Oportunidades, **Exportar esta busca em CSV** inclui todas as páginas dos
resultados dos filtros aplicados.

Para importar pagamentos em JSON, use uma lista de objetos ou uma lista sob
`payments`, `items` ou `pagamentos`. O comando aceita uma lista vazia explícita.
Em caso de estrutura inválida, mostra o motivo e termina com código `1`.

## Scheduler

O scheduler é deliberadamente um processo separado; a API nunca o importa nem
o inicia.

```bash
python -m app.jobs.scheduler
```

Jobs (intervalos configuráveis em `SCHEDULER_*`):

| Job | Intervalo padrão | Ação |
|---|---|---|
| `discover_new_procurements` | 6 h | Coleta novas contratações (`all`) |
| `discover_price_registries` | 24 h e ciclo inicial | Atas para unidades conhecidas da UF; respeita a pausa |
| `refresh_active_procurements` | 60 min | Atualiza contratações recentes |
| `process_pending_documents` | 2 h | Baixa/extrai documentos pendentes |
| `recheck_session_documents` | 15 min quando habilitado | Reconsulta documentos de sessão |
| `detect_new_events` | 2 h | Detecção determinística |
| `process_llm_queue` | 5 s | Consome a fila de IA quando habilitada e elegível |
| `recalculate_deadlines` | 30 min | Recalcula prazos |
| `enrich_pending_companies` | 24 h | Contatos corporativos |
| `reconcile_stale_crawls` | 15 min | Marca coletas travadas como `failed` para permitir retry |
| `crawl_configured_contracts` | 24 h quando configurado | Contratos por órgão |
| `poll_configured_payments` | 24 h com a fonte federal e a chave habilitadas | Pagamentos por CNPJ ativo em **Pagamentos › Acompanhamento federal** |
| `resume_federal_coverage` | 30 min quando a fonte federal está habilitada | Continuação dos lotes federais limitados pela passagem anterior |
| `poll_municipal_payments` | 24 h quando configurado | Fontes municipais selecionadas |

Cada job roda sob um lease no banco (`JobLease`): se outra instância já detém o
lease, o job é pulado em vez de executado em duplicidade.
`SCHEDULER_ENABLED=false` desliga o processo.

### Pausar sem desligar

A página Configurações mostra o status do scheduler (Ativo/Pausado, última
atividade) e permite pausar/retomar as coletas automáticas. O estado fica no
arquivo `data/scheduler.paused` (fora do banco), que os jobs checam a cada
execução — a pausa impede novos ciclos e sobrevive ao reset de dados, mas não
encerra um trabalho já iniciado. O launcher
também grava `data/scheduler.pid` e encerra um scheduler órfão de sessão
anterior antes de iniciar outro. Após `clear-data`, as coletas automáticas são
pausadas automaticamente.
## Reparo de dados legados

```bash
python -m app.cli reconcile-data
python -m app.cli reconcile-data --apply
```

O modo padrão de `reconcile-data` produz um relatório de impacto e não altera
registros, mesmo quando a sessão é posteriormente commitada. `--apply` cria um
backup verificado antes dos reparos e grava um relatório `.impact.json` junto
a ele. A opção `--backup-dir CAMINHO` escolhe a pasta; por padrão, SQLite usa
`backups/` ao lado do banco efetivamente selecionado. O backup SQLite inclui
WAL; PostgreSQL exige `pg_dump` disponível, e uma falha impede a aplicação.
O manifesto registra backend, revisão e SHA-256, sem credenciais.
Backup e aplicação pertencem à mesma janela exclusiva de manutenção. A janela
recusa coletas/jobs ativos e bloqueia novas gravações da aplicação até o fim;
recibos de outra janela ou revisão não autorizam reparos.

Use o `DATABASE_URL` efetivo indicado por `python scripts/launcher.py --check`.
A CLI não herda automaticamente o redirecionamento do launcher em pastas
sincronizadas. Registros legados sem completude comprovada e correspondências
ambíguas permanecem para revisão humana; processos não são separados por
similaridade. Não execute a aplicação dos reparos enquanto houver coleta ativa.

### Validação limitada das fontes oficiais

```bash
python scripts/validate_sources.py --output docs/source_validation.md
```

Esse comando usa banco e armazenamento temporários e não persiste dados de
domínio. Consulta até duas páginas de descoberta, detalhes de um processo por
fonte, até dois CSVs de São Luís e alternativas HTTPS. O relatório distingue
falhas, amostras parciais, operações não suportadas e verificações sem amostra.
Falhas externas geram código de saída diferente de zero. A auditoria OpenAPI
analisa métodos, parâmetros e schemas declarados; encontrar uma rota não basta
para declarar um contrato validado.

## Reconsulta de versões verificadas

`crawl`, `crawl-atas`, `crawl-contracts` e `run-pipeline` aceitam
`--force-refresh` para consultar novamente os detalhes no período escolhido.
Sem essa opção, versões completas e comprovadas podem ser reaproveitadas.
As opções atuais de processamento de documentos continuam valendo. A flag
é preservada por `continue-crawl ID`.


### Reparar participantes, valores e aliases documentais

Confirme o banco efetivo pelo launcher antes de executar comandos diretamente. O diagnóstico de todo o acervo usa somente material oficial já armazenado:

```powershell
python -m app.cli reconcile-data --participation-integrity
python -m app.cli reconcile-data --participation-integrity --apply
python -m app.cli reconcile-data --participation-integrity --apply --resume ID
```

A aplicação exige manutenção exclusiva e cria backup verificado, relatório de impacto e relatório de resultado. Há confirmação por processo e ponto de retomada persistente. Repetir o reparo não duplica fatos ou histórico; retomar uma execução concluída apenas retorna seu resultado.

O comando não inicia coleta, download, OCR, contatos ou IA. Arquivos ausentes, hashes divergentes e atribuições ambíguas são diagnosticados. IDs, payloads, evidências, revisões e notas históricas são preservados. Sem `--participation-integrity`, permanecem os reparos legados já existentes do comando.

Se uma rotina anterior de suspensão zerou uma nota histórica, é possível
diagnosticar sua recuperação exata pelo backup SQLite vinculado a uma
reconciliação concluída:

```powershell
python -m app.cli reconcile-data --restore-suspended-state-from ID_DO_REPARO
python -m app.cli reconcile-data --restore-suspended-state-from ID_DO_REPARO --apply
```

A recuperação exige a assinatura exata do defeito, identidade e componentes
compatíveis e ausência de avaliação posterior. Ela verifica o backup de origem
e cria outro backup na manutenção atual, sem recalcular a nota ou alterar a
decisão humana. A restauração recebe histórico próprio; o bloqueio operacional
do fato inválido permanece. Casos divergentes não são sobrescritos.

O mesmo modo pode recuperar documentos desativados pela suspensão de um fato:
exige estado oficial aceito como ativo, resposta completa, identidade e hash
inalterados e verificação do arquivo armazenado. Membros de ZIP exigem também
o contêiner original completo e inalterado. Não há download ou reextração.
## Auditoria do fluxo e vínculos

`python -m app.cli reconcile-data --evidence-offsets` compara cada citação ligada
a um bloco com o texto do documento. As posições usam caracteres a partir de
zero e fim exclusivo. O modo de diagnóstico conta registros corretos, reparáveis
e pendentes de revisão. A opção `--apply` exige manutenção exclusiva e cria um
backup verificado antes do reparo. Só converte posições locais comprovadas pelo
trecho original e pelo bloco correspondente. Conserva o texto e o identificador
da evidência, registra as posições antigas e novas e conclui em uma transação.
Esse modo não aceita `--resume`. Confirme a URL efetiva com o inicializador
antes de executar em uma unidade sincronizada.

`python -m app.cli reconcile-data --flow-integrity` gera diagnóstico a partir de
respostas, arquivos e extrações armazenados. Não coleta, baixa, executa OCR ou IA.
Verifica atos de minutas/legendas, marcadores sem homologação e vínculos derivados
das identidades oficiais aceitas. Ausência de prova e conflitos exigem revisão.
Também revalida o destinatário, o marco inicial e o escopo de prazos oficiais e
recupera o texto para busca quando a resposta armazenada identifica exatamente
a contratação ou o item.

A aplicação é separada: acrescente `--apply --backup-dir CAMINHO`. Exige manutenção
exclusiva e backup verificado; `--resume ID` retoma uma execução da mesma versão.
Notas, revisões e rascunhos históricos são preservados. Confirme o banco efetivo
pelo launcher antes de usar qualquer comando diretamente neste workspace.
