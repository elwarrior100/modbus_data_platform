# Ensaio da rotação lakeFS endurecida

**Estado:** proposta aprovada quanto à sequência; **execução NO-GO até que os gates próprios estejam cumpridos**

**Decisão:** `docs/diario.md`, entrada 46 (01-01-2027) · **Distinto do ensaio de promoção ADR-035**

Este documento não autoriza clone, arranque de VM, commit, push, promote, contacto de rede ou qualquer `--apply`.
Cada ação dessas requer autorização explícita própria.

## 1. Objetivo e evidência

Provar contra um cluster local descartável a máquina de estados endurecida: baseline v2, pause fail-closed, rotate,
seed, hooks, release, read-only com prova, narrow sync de `lake.env`, resume, writer, primeiro bronze, reconciliação
e restauro seletiva de CronJobs com Argo OFF.

Para `delete-old`, o drill real exercita a **recusa** pelo gate de 30 dias. O apply é coberto offline com fakes e
relógio injectável. Não se alega um apply real antes do prazo nem se falsificam datas ou metadados.

## 2. Candidatos e pin final

| Componente | SHA inicial para preparação | Estado |
|---|---|---|
| platform | `abf2e9121a75cc297b8bb66e9c0a044c5747f969` | candidato, não pin de produção |
| Modbus | `07f450ed8327fad42f29b2f187d12359c7063eb2` | candidato, não pin de produção |

O SHA final será registado depois das correções documentais, do drill, da CI hosted e da revisão independente GO.
`cd2b1fc` não é o pin operativo desta proposta.

## 3. Ambiente proposto

- A VM `industrial` original permanece **Stopped durante todo o drill**.
- Clone Lima proposto: `industrial-rotation-drill-20270101`, cerca de 29 GB úteis, 8 CPU/16 GiB, `--ssh-port 0` e
  `--mount-none`. Não usar `--start` sem autorização específica.
- Clone Git descartável do platform com `--no-hardlinks`, `origin` removido e HEAD destacado no SHA candidato. O
  commit local de `lake.env` ocorre só nesse clone; assim não ficam commits órfãos nos repos partilhados.
- Modbus usado apenas através de `MODBUS_DIR` explícito, apontando ao checkout candidato limpo.
- `LAKEFS_ROTATE_STATE_DIR` num diretório novo e exclusivo do drill, nunca no estado de uma rotação real.
- KUBECONFIG explícito para o clone, com permissões 600 e sem imprimir credenciais.

## 4. Gates antes de clonar ou arrancar

- [ ] Decisão documental commitada e SHA candidato final registado.
- [ ] Autorização escrita para clone, arranque, commit local de `lake.env` e cada `--apply`.
- [ ] Política de rede aprovada para PyPI e GitHub. A janela de auto-sync do Argo no boot tem de estar resolvida;
  pausar depois do boot não impede contactos anteriores.
- [ ] Plano de logs, rollback e limpeza revisto, incluindo VM, kubeconfig, estado e clone Git.
- [ ] Revisão independente do plano final GO.

Se os contactos GitHub do Argo/Airflow não forem expressamente autorizados ou isolados, **não arrancar o clone**.

## 5. Preflight depois do boot e antes de qualquer apply

- [ ] `limactl list` prova `industrial` Stopped e apenas o clone Running.
- [ ] O kubeconfig do clone existe; contexto atual e endpoint são registados sem mostrar segredos.
- [ ] `lsof` prova que o processo que escucha na porta do endpoint pertence ao clone. O caminho do ficheiro, o UID do
  cluster e as credenciais **não** servem como prova num clone de disco.
- [ ] O kubeconfig não é `~/.kube/oracle.yaml` nem aponta para a Oracle; os marcadores Oracle estão ausentes.
- [ ] O estado do Argo no boot foi registado; qualquer reposição inesperada interrompe o drill.
- [ ] `MODBUS_DIR` passa o `preflight_modbus`; o preflight local valida SHAs e árvores limpas.
- [ ] O dry-run prova que `industrial-lake` existe com `default_branch=main`, que
  `industrial-lake-drill-2027`/`lake-drill-2027` não existem, que todos os consumidores nomeiam o antigo e que há
  disco suficiente.

## 6. Sequência somente depois de autorizações específicas

Os comandos abaixo são modelos para revisão, não uma autorização.

```bash
BASE=/Users/mac/.vibe/scratch/29b37053-c89e-4a24-b7f8-ca8dc3a5da3c/hardened-path-20270101
export KUBECONFIG="$HOME/.lima/industrial-rotation-drill-20270101/copied-from-guest/kubeconfig.yaml"
export MODBUS_DIR="$BASE/modbus-07f450e"
export LAKEFS_ROTATE_STATE_DIR="$BASE/drill-state"
export UV_FROZEN=1
cd "$BASE/drill-git/platform"

# Dry-run; contacta o cluster e lê credenciais para ambiente, sem as imprimir.
./scripts/lakefs-rotate.sh rotate industrial-lake industrial-lake-drill-2027 lake-drill-2027 --env local

# Somente com autorização de apply separada:
./scripts/lakefs-rotate.sh rotate industrial-lake industrial-lake-drill-2027 lake-drill-2027 --env local --apply
```

Depois do rotate autorizado:

1. Editar `envs/local/lake/lake.env` **apenas no clone Git descartável** para
   `LAKEFS_REPOSITORY=industrial-lake-drill-2027` e `LAKE_BUCKET=lake-drill-2027`.
2. Criar um commit somente local, sem push e sem `origin`; confirmar `git status` limpo e `cmp` byte-exact entre
   `git show HEAD:envs/local/lake/lake.env` e o ficheiro de trabalho.
3. Com autorização própria, executar:

```bash
./scripts/lakefs-rotate.sh resume industrial-lake industrial-lake-drill-2027 --env local --apply --keep-argo-paused
```

O resultado esperado é Argo OFF, CronJobs MAIN restaurados, PRE preservados, writer no repositório de drill,
primeiro bronze e reconciliação spool↔bronze OK.

4. Executar `delete-old` apenas em dry-run e registar a recusa esperada pela janela de 30 dias. **Não usar `--apply`.**

O modelo exporta `UV_FROZEN=1` para não reescrever locks (suporte confirmado no uv 0.8.17). Downloads PyPI
continuam possíveis e têm de estar cobertos pela autorização de rede; qualquer alteração de lock ou da árvore
interrompe o drill.

## 7. Critérios de sucesso

- Todos os preflights e read-backs verdes, sem recusa mascarada.
- Baseline v2 criado antes da primeira mutação e preservado para retry.
- Rotate e resume concluídos com argv, ConfigMaps, réplicas e CronJobs provados.
- Argo OFF no fim; nenhum root sync.
- Primeiro bronze e reconciliação real OK; recusa de `delete-old` registada.
- Logs e SHAs no `diario.md`; revisão independente GO antes de qualquer uso real.

## 8. Rollback e limpeza

- Qualquer dúvida sobre o endpoint impede o apply. A VM original nunca é usada para rollback do drill.
- Em falha, manter Argo/writers pausados, preservar logs e parar o clone; não improvisar resume na VM partilhada.
- A limpeza, só quando autorizada, inclui VM clone, kubeconfig, `drill-state`, clone Git e worktrees descartáveis.
- Não executar `git gc`, `clean`, `reset` ou limpeza destrutiva nos repos partilhados.

## 9. Limites da evidência

Este drill não exercita `delete-old --apply` real, a reactivação do Argo que `--keep-argo-paused` salta nem o gate de
25 releases. Essas partes têm apenas cobertura offline complementar. A primeira operação real de `delete-old` começa
por dry-run e requer autorização separada.

## 10. Custos e rede

Consome disco, CPU e RAM do Mac apenas durante o drill; a cópia seed é server-side dentro do SeaweedFS do clone.
Zero OCI/Object Storage da Oracle. PyPI e GitHub só dentro da política de rede expressamente autorizada.
