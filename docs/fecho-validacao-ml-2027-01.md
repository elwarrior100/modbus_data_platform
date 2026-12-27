# Fecho da validação ao vivo do ML (Fase 8) — ~05-01-2027

Preparado a 2026-12-27 · Liga a: ADR-027 (passo 10), PLAN §8 (Fase 8) e §13, diario.md entradas 40 e 44 · **Estado: agendado**

A validação ao vivo acumula em `ml.validation` (Postgres do BI) desde 05-12; um mês (~10 avarias por ativo) é o teste
limpo dos modelos — nada disto foi visto no treino nem na afinação (`pipelines/src/ml/validation.py`). A verdade vem do
diário do simulador (`GET /truth` no ot-edge), recolhido de hora a hora para `ml.truth`; o diário do pod vive 35 dias em
memória, por isso um reinício do ot-edge não perde o que já foi recolhido.

> **O que eu (agente) não faço:** correr comandos na Oracle. Os passos 2 e 3 correm na Oracle, por ti (Stéphane), como
> o PLAN §13 já atribuía. Eu deixo aqui os comandos exatos e as consultas de verificação.

## 1. Verificar a cobertura e as métricas (leitura, na base do BI)

Com a DSN habitual do BI/Serving:

```sql
-- quantos dias acumularam (meta: ~1 mês, desde 05-12)
SELECT count(DISTINCT day) AS dias, min(day), max(day) FROM ml.validation;

-- T1 por ativo: avarias injetadas, apanhadas, alarmes falsos (critério do ADR-027: recall com ≤ 1 falso/ativo/semana;
-- baseline: limiar de vibração)
SELECT asset_id, sum(events) AS avarias, sum(caught) AS apanhadas, sum(false_alarms) AS falsos
FROM ml.validation WHERE task = 'T1' GROUP BY asset_id;

-- T2 por ativo: MAE do modelo contra o naive (a temperatura atual) nas mesmas linhas — o modelo tem de bater o naive
SELECT asset_id, round(avg(mae_model), 4) AS mae_modelo, round(avg(mae_naive), 4) AS mae_naive, sum(rows) AS linhas
FROM ml.validation WHERE task = 'T2' GROUP BY asset_id;
```

Critérios de fecho (DoD da Fase 8, PLAN §8): o modelo **bate o baseline** na métrica declarada à partida (T1: recall com
≤ 1 falso/ativo/semana; T2: MAE abaixo do naive e das 3 baselines); a auditoria de leakage já está 0/20 355 (holdout);
as previsões aparecem no dashboard; um retrain a partir da tag registada reproduz as métricas.

## 2. Se passar: fechar a Fase 8 (neste repo)

- [ ] Atualizar o cabeçalho da Fase 8 no PLAN §8 (🟡 → ✅, com a data e os números do mês)
- [ ] Atualizar o PLAN §13 (remover a espera da validação; manter o `seal` até estar feito)
- [ ] Atualizar o estado do ADR-027 no índice `docs/adr/README.md`
- [ ] Entrada no `docs/diario.md` com os números do mês (T1/T2 por ativo)

## 3. Na Oracle (por ti): selar os modelos e remover a escape hatch

```bash
# 1) Selar as versões publicadas antes de 09-12 (cards sem model_sha256).
#    Por omissão sela T1 e T2 (as tarefas que a inferência carrega); idempotente;
#    usa Lake.from_env() — corre com as envs habituais do lakeFS na Oracle.
python -m ml.registry seal
#    saída esperada: "T1 seladas: [...]" / "T2 seladas: [...]" ou "nenhuma (já estavam)"

# 2) Confirmar o estado do registry
python -m ml.registry list
```

Notas do próprio código (`pipelines/src/ml/registry.py:71`): o `seal` **confia nos bytes de agora** (é a 1.ª vez que se
registam) — correr o quanto antes; uma versão já selada não muda (idempotente); o hook `ml_pre_merge` confere o checksum.

- [ ] Remover a escape hatch **`ML_ALLOW_UNSEALED=1`** do deployment (repositório de infraestrutura) — é temporária de
      migração; o sha256 já é obrigatório por omissão (fail-closed) desde 23-12 (`5176f41`)
- [ ] Verificar o fail-closed: um card sem `model_sha256` deixa de carregar por omissão
- [ ] Entrada no `docs/diario.md` a registar o seal e a remoção da escape hatch

## 4. Datas vizinhas a não perder

- **1-1-2027:** rotação do repositório lakeFS (ADR-021; preparado e ensaiado) — ver também a checklist do Lima
- **~31-01-2027:** `delete-old industrial-lake` (30 dias após a rotação; o script recusa antes)
- **~23-02-2027:** `SILVER_APPLY` (a silver só expira aos 92 dias, ADR-019; ligar depois de rever o 1.º relatório)
