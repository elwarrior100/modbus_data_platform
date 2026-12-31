# Runbook — rotação do repositório lakeFS a 1-1-2027

Preparado a 2026-12-27 · **Fonte primária (autoritativa): `docs/runbook.md` do repo `platform` (`/Users/mac/platform`), secção "Yearly lakeFS repository rotation"** — este documento é um resumo operativo alinhado com ela · Liga a: ADR-021, PLAN §13, diario entradas 44–45
**Estado: agendado para 1-1-2027** · Decisão de sequência (27-12): corre com os **scripts commitados, já ensaiados** (o endurecido do ADR-035 só entra depois, com o ensaio no Lima)

> **É manual?** Sim — execução na Oracle, conduzida por ti. O script automatiza o pesado (seed, conferência, hooks, proteção, metadados); a pausa, o `--apply`, a edição do `lake.env`+commit, o resume e as verificações são conduzidos por ti. **Tudo é dry run por omissão; só `--apply` faz. Todo o comando exige `--env local|oracle` explícito** (o script nunca infere) e `KUBECONFIG=~/.kube/oracle.yaml` (o default do script aponta para um ficheiro do Lima inexistente neste Mac).
> Comandos verificados a 27-12 contra o cabeçalho de `scripts/lakefs-rotate.sh` e contra o runbook oficial.

## 0. Estado verified a 27-12 (leitura; kubectl --kubeconfig ~/.kube/oracle.yaml + repo platform)

- [x] `envs/oracle/lake/lake.env`: `LAKEFS_REPOSITORY=industrial-lake`, `LAKE_BUCKET=lake` (valores corretos pré-rotação)
- [x] `scripts/check-lake-name.sh` **passa** (exit 0): o nome só vive nos lake.env
- [x] `make test-scripts` no platform: **todos OK** (restore-mode, lakefs-rotate helper, lakefs-rotate, spool-retention quarantine, lake prune/proof) — com kubectl falso, não tocam no cluster
- [x] `restore-from-oracle.sh` com a **pasta por bucket já commitada** (`84adb0c`) — item do ADR-021 §8 feito
- [x] Cluster Oracle: ConfigMap `lake-repository` nos **5 namespaces** com a label `platform/lake-config=true`; `kubectl -n ingest exec deploy/writer -- printenv LAKEFS_REPOSITORY` → `industrial-lake`; workers do Airflow (pod_template em `airflow-config`), GC, ops (drill/freshness) e lake-sync (`LAKE_BUCKET`) todos leem do ConfigMap
- [x] Pausa: sem pods Pending; Jobs todos Complete; cost-guard a correr; Argo CD tudo Synced/Healthy com auto-sync (incl. `lake-config`); writer e scheduler a 1 réplica
- [x] Runbook oficial existe: `platform/docs/runbook.md` §"Yearly lakeFS repository rotation"

**⚠️ Atenção operacional (descoberta a 27-12):** o working tree do `platform` tem **14 ficheiros não commitados** (+790/−188) — o endurecimento do ADR-035 do lado da infra (`lakefs-rotate.sh` +384 linhas, `restore-mode.sh`, `lake-backup-prune.sh`, monitoring/S5, admission, CI). Passam em `make test-scripts`, mas **a rotação de 1-1 NÃO deve ser corrida a partir desse working tree**: correria código não commitado e não ensaiado no Lima — exatamente o risco que a decisão (a) de 27-12 queria evitar. Corre a partir de um **checkout limpo no commit `cd2b1fc`** (scripts commitados e ensaiados), ou depois de commitares, ensaiares no Lima e promoveres.

## 1. Em dezembro (uma vez, antes do dia) — por ti

```bash
cd /Users/mac/platform
export KUBECONFIG="$HOME/.kube/oracle.yaml"     # obrigatório: o default apunta para o Lima (inexistente)

# 1.1 Chave lake-reader com o bucket novo (DUAS fases; a 2.ª reinicia o SeaweedFS — não no dia):
./scripts/seaweedfs-lake-reader.sh lake lake-2027                                    # fase 1: vault (OCI CLI + terraform outputs)
KUBECONFIG="$HOME/.kube/oracle.yaml" ./scripts/seaweedfs-lake-reader.sh --apply       # fase 2: ExternalSecrets + restart SeaweedFS
# (antes da rotação a chave lê TANTO o bucket atual como o novo; depois do delete-old só o novo)

# 1.2 Dry run na Oracle (SÓ LEITURA — nada muda; poucos pedidos de leitura ao Object Storage):
KUBECONFIG="$HOME/.kube/oracle.yaml" ./scripts/lakefs-rotate.sh rotate industrial-lake industrial-lake-2027 lake-2027 --env oracle
# imprime: tamanho do main e do bucket (_lakefs/ = metadados), disco livre, data do FULL bundle mais recente da cópia
```

Guarda os outputs para o `diario.md`. Confirma no dry run: repo novo e bucket **não existem**; disco livre **≥ 2× cópia + 2 GB**; `lake.env` do cluster nomeia o antigo.

## 2. No dia 1-1 (~30 min de trabalho, ~5 min sem escritas no lake; o collector enche o spool)

```bash
cd /Users/mac/platform
export KUBECONFIG="$HOME/.kube/oracle.yaml"

# 2.1 Dry run outra vez. Se disser "REFUSED: within 2 days of a full bundle" (o FULL semanal caiu a 30/31-12):
#     esperar 1–2 dias OU seguir com --accept-full-overlap e depois podar a cópia antiga à mão (dry run primeiro):
#     ./scripts/lake-backup-prune.sh --copy lake --retired --new-copy lake-2027 \
#       --repository industrial-lake-2027 --drill-job <kept-ops-job>

# 2.2 Rotação (pausa → bucket+repo → cópia server-side €0 + _archive → hooks → release de arranque +
#     LATEST_STABLE → antigo read-only com rotation_new_head registado). Idempotente: se falhar, repete.
KUBECONFIG="$HOME/.kube/oracle.yaml" ./scripts/lakefs-rotate.sh rotate industrial-lake industrial-lake-2027 lake-2027 --apply --env oracle
# Exceção: se parou depois de criar SÓ o bucket, o script recusa para inspeção (bucket vazio: apaga ou corre lakefs-repo.sh uma vez).

# 2.3 Troca do nome (manual, git):
#     envs/oracle/lake/lake.env → LAKEFS_REPOSITORY=industrial-lake-2027, LAKE_BUCKET=lake-2027
#     commit + push + ./scripts/promote-oracle.sh

# 2.4 Resume (Argo CD volta a ligar-se, writer verificado, 1.º commit bronze no novo, reconciliação spool↔bronze
#     obrigatória, dump, 1.ª cópia FULL de lake-2027 e restore drill; CronJobs só retomam depois de tudo OK):
KUBECONFIG="$HOME/.kube/oracle.yaml" ./scripts/lakefs-rotate.sh resume industrial-lake industrial-lake-2027 --apply --env oracle
```

**Manhã seguinte:** `silver-freshness`/`pipeline-freshness` quietos; `gold_daily` 02:40 fez release no repo novo; `lake-sync` 03:00 incremental de `lake-2027`; `lake-restore-drill` 04:15 diz `industrial-lake-2027: ... OK` (e lista `industrial-lake` como "not checked"). Domingo: GC corre no novo. **Alarmes de 12/15 GB podem disparar nos 9 dias de transição — esperado.**

## 3. Se algo correr mal

- Repetir o mesmo comando (idempotente); exceção do bucket vazio ver §2.2.
- Antes do resume: `KUBECONFIG="$HOME/.kube/oracle.yaml" ./scripts/lakefs-rotate.sh undo-read-only industrial-lake --apply --env oracle` (só com todos os consumidores ainda no antigo e o main novo exatamente em `rotation_new_head`).
- Nota do ensaio de 10-12: o selfHeal do Argo CD **não tira** uma variável acrescentada com `kubectl set env` — na rotação real a variável vem do git, por isso não acontece.

## 4. ~31-01-2027 (30 dias depois): `delete-old`

```bash
KUBECONFIG="$HOME/.kube/oracle.yaml" ./scripts/lakefs-rotate.sh delete-old industrial-lake --apply --env oracle
```

Só depois dos 30 dias, se o novo passou reconciliação, restore drill e um mês de releases; **pede o nome escrito à mão**; apaga o repositório lakeFS e **depois o bucket `lake`**, verificando a ausência via S3. Recusas automáticas: `delete_not_before`, ConfigMaps a apontar ao antigo, releases/LATEST_STABLE, drill, reconciliação, bucket partilhado. **Nada disto acontece sozinho** — sem este comando o antigo fica read-only para sempre. O prune da cópia no Object Storage (`--retired`) exige prova: `--new-copy`, `--repository`, `--drill-job` (ADR-035).

## 5. Registo

- [ ] Outputs (dry run, conferência objeto a objeto, reconciliação, drill) no `docs/diario.md` do modbus
- [ ] Atualizar PLAN §13 e o estado do ADR-021; só depois agendar o ensaio no Lima + promoção do ADR-035 (checklist em `docs/ensaio-lima-promocao-adr-035.md`)
