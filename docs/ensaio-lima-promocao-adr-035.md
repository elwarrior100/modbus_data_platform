# Ensaio no Lima — promoção do ADR-035

Preparado a 2026-12-27 · Liga a: ADR-035, PLAN §13, diario.md entradas 44–46 · **Estado: por executar — depois da
rotação real reagendada**. Em 01-01-2027 foi aprovado um drill de rotação endurecido ANTES da rotação real (diario
entrada 46); esse drill é distinto, não substitui este ensaio e não autoriza a promoção ADR-035.

## Âmbito: o que está em cada repositório (verificado a 27-12)

Este repositório **não tem manifests nem charts** (sem `Chart.yaml`, sem referências a node-exporter/ServiceMonitor —
verificado por pesquisa). Nele, o ADR-035 é **código Python** (ingest/pipelines) + docs, commitado em `0bfc7f8` e pushed;
a CI publica as imagens do `main`. O **S5 (node-exporter), o `restore-mode.sh`, a rotação/prune e o cost-guard vivem no
repositório de infraestrutura** (o ADR-035 referencia `platform/scripts/tests/restore-mode-test.sh`,
`envs/oracle/ops/cost-guard.yaml` e `terraform/oracle/cost-guard.tf`). O ensaio tem de cobrir os dois.

## 0. Pré-condições

- [ ] Lima a correr com o cluster local; backups válidos (ADR-013)
- [ ] **Cost-guard ARMADO do início ao fim** (ADR-035 D4 — nunca suspender; um SOFTSTOP interrompe o restauro graciosamente)
- [ ] Estado atual anotado (imagens, namespaces, versões) para permitir rollback
- [ ] Confirmar que a CI do `main` (`0bfc7f8`) publicou as imagens (digest escaneado, ADR de 23-12)

## 1. Deste repositório (código Python do `0bfc7f8`)

- [ ] Deploy das imagens do `0bfc7f8` no Lima
- [ ] Suíte ingest com `INGEST_TEST_DSN` apontada ao Postgres do Lima → esperado **41 passed** (18 skipped ambientais)
- [ ] Suíte pipelines → esperado **251 passed** (31 skipped ambientais)
- [ ] **Quarentena end-to-end:** lote com `status_code=-1` → `quarantined` + `data_error.json` no branch de autópsia;
      o lote válido seguinte exporta; uma nova passagem não reprocessa o quarentenado
- [ ] **Falha Arrow injetada** (cancelamento/memória em `pa.table`) → a exceção propaga, o lote fica `pending` e o
      retry exporta (NÃO quarentena)
- [ ] **G3:** gold adulterado (fact_tag_hour vazia; ativo sem as 24 horas; `mtbf_h` NULL com `failures > 0`) → blocker
      G3-02/G3-03 e o hook `g3_pre_merge` **recusa o merge**; gold válido passa
- [ ] `live.g1_batches` regista `quarantined`/`rejected` como `fail`

## 2. Repositório de infraestrutura (fora deste repo)

- [ ] `restore-mode.sh` fail-closed: NotFound ≠ `suspend` ausente ≠ erro de API; Jobs ativos (incl. Pending) bloqueiam;
      `off` falha se o auto-sync não for reposto — correr `platform/scripts/tests/restore-mode-test.sh`
- [ ] Drill de rotação endurecido concluído no runbook próprio (pré-requisito da rotação real, não deste ensaio); **`prune --retired` SEM prova deve recusar** (exige `--copy`, `--new-copy`,
      `--repository`, `--drill-job`; a idade de 7 dias, isoladamente, nunca é prova)
- [ ] **S5:** node-exporter para `kube-system` com RBAC restringido; Prometheus lê ServiceMonitors/PodMonitors de
      `monitoring` **e** `kube-system`; admission policy sem exceção em `monitoring` (PSS `baseline`); **medir a janela
      de métricas** durante a mudança (é o único efeito esperado)

## 3. Critérios de sucesso e rollback

- [ ] Todos os passos acima verdes; **resultados registados no `docs/diario.md`** (o ADR-035 §4 exige-o antes da promoção)
- [ ] Rollback ensaiado: repontar para as imagens/tag anteriores (Argo CD)
- [ ] Só depois promover à Oracle, **avisando da janela curta de métricas** do S5

## Não fazer (ADR-035 §4)

- Nunca executar no ensaio nem perto da Oracle: rotação com `--apply`, `delete-old`, `prune --apply`, nem qualquer
  operação destrutiva na Oracle. O ensaio é só no Lima, com `kubectl`/OCI simulados e o render real do chart.
