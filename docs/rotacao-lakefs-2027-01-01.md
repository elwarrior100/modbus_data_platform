# Runbook — rotação do repositório lakeFS a 1-1-2027

Preparado a 2026-12-27 · Fonte: ADR-021 §2, §5, §7 e §8 · Liga a: ADR-015/016/019/020, PLAN §13, diario.md entrada 45
**Estado: agendado para 1-1-2027** · Decisão de sequência (27-12): corre com os **scripts atuais, já ensaiados** (o
endurecido do ADR-035 só entra depois, com o ensaio no Lima)

> **É manual?** Sim — a execução é **na Oracle e conduzida por ti** (eu não tenho acesso à Oracle a partir daqui, e o
> projeto não me deixa operar lá). O script `scripts/lakefs-rotate.sh` (+ `lakefs_rotate.py`, no repositório de
> infraestrutura/plataforma) automatiza o pesado — seed, conferência objeto a objeto, release de arranque, proteção do
> antigo, metadados — mas a pausa, o `--apply`, a edição do `lake.env` + commit, o resume e as verificações são
> conduzidos manualmente. **Tudo é ensaio por omissão; só `--apply` faz.**
> Os comandos abaixo vêm do ADR-021 §7.3 — **confirma a sintaxe exata contra o script no repo de infraestrutura** antes do dia.

## 0. Pré-requisitos — verificados por LEITURA no cluster Oracle a 27-12

Acesso de leitura confirmado a 27-12 via `kubectl --kubeconfig ~/.kube/oracle.yaml` (servidor `https://platform-oracle:6443`;
atenção: o `KUBECONFIG` por omissão aponta para um ficheiro do Lima inexistente — usar sempre `--kubeconfig` explícito).
**Leitura está permitida; qualquer escrita ou operação de produção só com autorização explícita tua, operação a operação.**

O ADR-021 (§8, 10-12) listava pendências «por fazer antes de 1-1-2027»; a leitura ao cluster mostra que a parte de
leitura da variável **já está aplicada**. Verificado sem escrita no cluster:

- [x] ConfigMap `lake-repository` existe nos **5 namespaces** (ingest, airflow, data, ops, backup), 2 chaves cada, todos a
      apontarem `industrial-lake / lake` (criados há ~16 dias, ~11-12)
- [x] **writer** (ingest): `LAKEFS_REPOSITORY` vem do ConfigMap (`configMapKeyRef lake-repository.LAKEFS_REPOSITORY`)
- [x] **Airflow workers**: o `pod_template_file.yaml` (dentro do configmap `airflow-config`) injeta `LAKEFS_REPOSITORY`
      do ConfigMap `lake-repository` (serviceAccount `airflow-worker`) — os workers do KubernetesExecutor nascem com ela
- [x] **GC** (data/lakefs-gc): `REPOSITORY` vem do ConfigMap (`lake-repository.LAKEFS_REPOSITORY`)
- [x] **ops**: `lake-restore-drill`, `silver-freshness` e `pipeline-freshness` leem `LAKEFS_REPOSITORY` do ConfigMap
- [x] **cópia** (backup/lake-sync, initContainer `bundle`): `LAKE_BUCKET` vem do ConfigMap (`lake-repository.LAKE_BUCKET`)
- [x] Estado para a pausa: **sem pods Pending**; todos os Jobs `Complete`; **cost-guard a correr** (último job há ~39 min)

Ainda **por confirmar** (não visível só por kubectl, ou fora deste repo):

- [ ] Chave `lake-reader` com o bucket novo `lake-2027` — `scripts/seaweedfs-lake-reader.sh lake lake-2027`, **feita em
      dezembro, não no dia** (mexe no cofre e reinicia o SeaweedFS); confirmar no repo de infraestrutura/SeaweedFS
- [ ] **Dry run na Oracle** com os números reais (tamanho do antigo, `_lakefs/`, disco livre ≥ 2× cópia + 2 GB)
- [ ] No **repo de infraestrutura**: git commitado e CI verde (incl. `scripts/check-lake-name.sh`) e
      `restore-from-oracle.sh` com a pasta por bucket (ADR-021 §8)
- [ ] Lembrete no calendário (além do loop agendado nesta sessão)

## 1. No dia, de manhã — números e decisão (sem `--apply`)

- [ ] Correr `status` / dry run: tamanho real do antigo (main por pasta, bucket inteiro, quanto é `_lakefs/`), disco
      livre do SeaweedFS **≥ 2× a cópia + 2 GB**, `lake.env` do cluster a nomear o antigo
- [ ] **Regra dos 2 dias vs data fixa:** se o completo semanal do antigo cair a 30 ou 31-12, decidiu-se no ensaio que se
      roda na mesma a 1-1 e se apagam à mão, depois de o novo ter o seu completo verificado, os pacotes do antigo que
      já não são precisos (nome escrito à mão, como o `lake-backup-prune.sh`). Alternativa: adiar 1–2 dias. **Decide no
      dia, com o script a mostrar os números.**

## 2. Pausa (o script conduz; tu confirmas)

- [ ] Argo CD sem auto-sync; writer e scheduler a 0; GC, backups, retention e drill suspensos; **pods Pending e Jobs
      ativos bloqueiam a pausa**; erros de API não são mascarados (ADR-035)
- [ ] O lakeFS **fica no ar**; o collector continua a encher o spool — **nada se perde** (o writer recupera o atraso ao
      retomar, lotes até 20 000 linhas)

## 3. Rotação (o passo pesado, automatizado)

```bash
scripts/lakefs-rotate.sh rotate industrial-lake industrial-lake-2027 lake-2027 --apply
```

O que o script faz (ADR-021 §7.3) — verifica no output:
- [ ] Seed a €0: S3 CopyObject do lado do servidor (nada passa pelo Mac nem pelo Object Storage), **mesmo checksum e
      tamanho** (`linkPhysicalAddress`); um commit (`rotation: state of industrial-lake main`) + merge **antes** dos hooks
- [ ] `_archive/industrial-lake/commits.jsonl` (registo do main) e `tags.json`
- [ ] **Conferência objeto a objeto** (caminho, checksum, tamanho) — no ensaio: `917/917, missing 0, extra 0, different 0`
- [ ] Hooks instalados (G2, G3, proteção de ações e tags) e **release de arranque com o mesmo nome** + `LATEST_STABLE`
      no novo (hooks `release_pre_create_tag` / `release_pointer_pre_merge` a passar)
- [ ] Antigo **só de leitura**: proteção de branch `*` + metadados `rotated_to`, `rotated_at`, `delete_not_before` (+30 dias)

## 4. Troca do nome (manual, git)

- [ ] Editar `envs/<env>/lake/lake.env`: `LAKEFS_REPOSITORY=industrial-lake-2027` e `LAKE_BUCKET=lake-2027`; commit + push
- [ ] A aplicação Argo CD **`lake-config` (onda 1)** aplica o ConfigMap `lake-repository` em todos os namespaces
- [ ] No **mesmo commit**: `lake-sync` (cópia) e `lake-restore-drill` (ensaio) passam para o bucket novo — o antigo sai
      da GC, da cópia e do ensaio **sozinho**

## 5. Retoma e verificação (manual)

```bash
scripts/lakefs-rotate.sh resume industrial-lake industrial-lake-2027 --apply
```

- [ ] Writer e scheduler sobem; **reconciliação spool ↔ bronze sem faltas** (no ensaio: 0 em falta, 0 a mais, 0 duplicados)
- [ ] Uma hora de silver passa o G2 **no novo** (branch de autópsia no novo se falhar)
- [ ] **Ensaio de restauro do novo com `OK`** (obrigatório para o `delete-old` de depois)
- [ ] Gold do dia seguinte normal; consumidores (BI) sem mudança de nome de release
- [ ] **Alarmes de 12 GB (cópia) e 15 GB (total) podem disparar nos 9 dias de transição — é esperado**, o script avisa

## 6. Se algo correr mal

- [ ] `--apply` parado a meio: **repetir o mesmo comando continua** (o seed reconhece-se pelo commit)
- [ ] Volta ao estado anterior (ensaiada a 10-12, ~6 min): writer/scheduler a 0, lotes exportados para o ensaio voltam a
      `pending` e são reescritos pelo caminho normal (G1), proteção do antigo reposta, `undo-read-only`, ConfigMaps
      repostos, auto-sync reposto, reconciliação OK no antigo
- [ ] Nota do ensaio: o selfHeal do Argo CD **não tira** uma variável acrescentada com `kubectl set env` — numa rotação
      real a variável vem do git, por isso não acontece

## 7. Depois, a ~31-01-2027 (30 dias): `delete-old`

```bash
scripts/lakefs-rotate.sh delete-old industrial-lake --apply
```

Recusas automáticas (todas têm de passar): antes de `delete_not_before`; **qualquer** ConfigMap `lake-repository` que não
nomeie o novo; sem 25 releases e `LATEST_STABLE` no novo; sem ensaio de restauro do novo com sucesso; reconciliação a
falhar; outro repositório a usar o mesmo bucket. Depois **pede o nome escrito à mão** e apaga repositório **e bucket
`lake`**. O prune da cópia no Object Storage (`--retired`/legacy) exige prova: `--new-copy`, `--repository`,
`--drill-job` — full + todos os bundles do catálogo mais recente + drill posterior com `OK` (ADR-035).

## 8. Registo

- [ ] Resultados (números do dry run, output da conferência objeto a objeto, reconciliação, restauro) no `docs/diario.md`
- [ ] Atualizar PLAN §13 e o estado do ADR-021; só depois agendar o ensaio no Lima + promoção do ADR-035
