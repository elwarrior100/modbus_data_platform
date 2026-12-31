
**Estado:** proposto (2026-12-24) · código implementado, testado e em `main` desde 2026-12-27 (`0bfc7f8`); **promoção à Oracle pendente** — ensaio no Lima após a rotação de 1-1-2027 (decisão de sequência de 27-12, diario entrada 45; checklist em `docs/ensaio-lima-promocao-adr-035.md`).
**Liga a:** ADR-006 (ingestão), ADR-019 (G3), ADR-017 (custo), ADR-021 (rotação), ADR-028 (restauro), ADR-034 (riscos aceites).

## 1. Contexto

A revisão de 2026-12-24 encontrou quatro classes de falha: um lote com dados deterministicamente inválidos podia
bloquear todo o writer; NULL podia transformar validações G3 em `UNKNOWN`; restauro/rotação/prune tinham caminhos
que mascaravam erros ou presumiam prova de restauro; e a exceção de `hostPath` baseada em label + ServiceAccount era
forjável por quem criasse pods em `monitoring`.

## 2. Decisões

1. **Quarentena só para erros determinísticos dos dados.** `bronze.DataError` representa falha de conversão pura
   para o contrato. O lote fica `quarantined`, terminal, com `data_error.json` no branch de autópsia; os lotes
   seguintes continuam. Erros de Postgres/lakeFS/rede e crashes continuam a propagar e o lote fica `pending`.
   As exceções de infraestrutura do Arrow (`ArrowCancelled`, `ArrowMemoryError`, `ArrowCapacityError`,
   `ArrowNotImplementedError`) também propagam: `to_table()` só converte em `DataError` `ValueError`, `TypeError`
   e `OverflowError` (onde se incluem `ArrowInvalid` e `ArrowTypeError`, pela hierarquia real do pyarrow).
   A rejeição G1 continua a ser `rejected`; não se misturam os dois significados. O trigger live regista ambos como
   `fail`. A migração SQLite→Postgres trata `quarantined` como terminal (o `TERMINAL` do spool): um lote em
   quarentena nunca volta a `pending` nem é reprocessado.
2. **NULL no G3 por coluna e condição, nos IDs existentes.** G3-01 valida chaves/contagens; G3-02 exige exatamente
   as 24 horas do dia (1440 minutos no `fact_tag_minute`), sem NULL, duplicados, horas externas ou timestamps
   desalinhados, e um anti-join contra as séries do catálogo bloqueia tabela vazia ou série removida inteira —
   casos que o `GROUP BY` sozinho não detetava; G3-03 valida colunas obrigatórias e KPIs cuja base de cálculo
   existe, incluindo `mtbf_h`/`mttr_h` com `failures > 0` e `alarms_per_24h_run` com `run_s > 0` nos ativos com o
   sinal `alarm`. Não há G3-08 aditivo. Alarmes sem o sinal, volume sem caudal, disponibilidade sem denominador,
   `mtbf_h`/`mttr_h` sem avarias, `alarms_per_24h_run` sem o sinal `alarm` e KPIs sem base podem ser NULL.
3. **Restauro e rotação fail-closed.** NotFound é diferente de campo ausente e de erro de API; `suspend` ausente
   vale `false`; patches de `automated` são merge `null` idempotentes; Jobs ativos, incluindo Pending, bloqueiam.
   O `off` falha se Applications/ApplicationSets continuarem pausados. A rotação suspende GC/backups/retention/drill
   e `delete-old` exige que **todos** os ConfigMaps `lake-repository` apontem ao novo repositório.
4. **O cost-guard continua armado durante o restauro.** Suspender o corta-custos violaria o requisito de custo zero.
   Ele não escreve nos dados restaurados; um SOFTSTOP interrompe o restauro graciosamente e exige resolução antes de
   continuar. É uma exceção de segurança documentada, não uma afirmação de que o job é read-only.
5. **Prune destrutivo recusado por confused deputy.** Os candidatos vêm de nomes/catálogos num prefixo que a VM
   pode escrever; uma prova de restaurabilidade não autentica essa metadata. `lake-backup-prune.sh` fica em
   **dry-run only** e `--apply` é recusado antes de qualquer chamada OCI, sem bypass. A expiração permanece nas
   lifecycle rules da OCI. A prova ligada a contexto/cluster/Job/owner é mantida como requisito para qualquer
   futura operação destrutiva separadamente autorizada, com proveniência autenticada fora do prefixo gravável pela VM.
6. **S5 por isolamento, não por labels.** O node-exporter move-se para `kube-system`, com RBAC restringido; o
   Prometheus seleciona ServiceMonitors/PodMonitors de `monitoring` e `kube-system`. A admission policy deixa de ter
   qualquer exceção em `monitoring`, que passa a PSS `baseline` (aviso `restricted`).

## 3. Alternativas rejeitadas

- Capturar qualquer exceção por lote e quarentenar: esconderia falhas de infraestrutura e quebraria crash/recovery.
- `IS NULL` global no G3 ou um G3-08 aditivo: trataria NULLs legítimos como erro e alteraria o contrato de findings.
- Continuar a confiar em label + ServiceAccount: ambos são escolhidos por quem cria o pod.
- Suspender o cost-guard durante o restauro: removeria a proteção contra custos exatamente quando a VM está a ser manipulada.
- Aceitar “existe outro catálogo” como prova de prune: não demonstra full completo nem restauro bem-sucedido.

## 4. Verificação e consequências

A verificação usa testes de regressão Python, `kubectl`/OCI simulados e o render real do chart; não executa rotação,
`delete-old`, prune `--apply` nem alterações na Oracle. A promoção da mudança S5 moverá DaemonSet/Service/ServiceAccount/
ServiceMonitor entre namespaces e pode causar uma janela curta de métricas; deve ser ensaiada primeiro no Lima.

Os operadores podem inspecionar candidatos em dry-run, mas não apagar através deste script: uma operação destrutiva
sem proveniência autenticada falha antes de qualquer chamada OCI. Os resultados concretos dos testes ficam registados
no `docs/diario.md` antes de qualquer commit/promotion.
