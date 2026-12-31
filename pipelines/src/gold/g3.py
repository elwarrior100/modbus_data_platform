"""Gate G3: coerência do gold de um dia (docs/gates-contract.md, secção 6; ADR-019, D6).

Como o G2: lê os ficheiros que acabámos de gerar e devolve um relatório. Não corrige nada; só decide `pass`, `warn` ou
`fail` (alguma regra `blocker` falhou). Quem impõe é o hook do lakeFS (`quality/hooks/g3_pre_merge.lua`), que confere a
atestação `_gates/g3/dt=YYYY-MM-DD.json` com o checksum de cada ficheiro gold do dia.

O G3 lê a silver **por conta própria** (não confia nas contas do gold): a reconciliação só prova alguma coisa se as duas
contagens forem feitas por caminhos diferentes.
"""
import json
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

import duckdb

from silver.catalog import load_catalog
from silver.g2 import Finding
from silver.transform import _lit

from .build import ASSETS, GOLD_VERSION, gold_path

UTC = timezone.utc
# limiares (a calibrar, como os do G2)
MISSING_HOURS_BLOCK = 6              # G3-04: mais do que isto de horas sem silver no main → bloqueio
KWH_PER_M3 = (0.05, 2.0)             # G3-03: consumo específico plausível para uma bomba de água
COP_MAX = 12.0                       # G3-03: um chiller real fica muito abaixo do limite de Carnot (~15 nestas temperaturas)
VOLUME_TOLERANCE = 0.20              # G3-05: ±20 % das amostras contra a média dos 7 dias anteriores
VOLUME_DAYS = 7                      # G3-05: os dias anteriores com que se compara o volume
# G3-06 (ADR-027 passo 9, 05-12; substitui o PSI do ADR-025): a mediana do dia de cada sinal (nas horas a funcionar)
# está MUITO fora das medianas diárias das últimas 4 semanas (percentis 10–90)? "Muito" = mais do que a largura desse
# intervalo (com um mínimo). Mede o
# tamanho da mudança (o PSI media a forma e saturava: com a carga variável avisava quase todos os dias, e não via um ×10)
MIN_HISTORY_DAYS = 7                 # G3-06: com menos dias anteriores no gold, não se calcula (fica `info`)
ENVELOPE_FLOOR_REL = 0.02            # G3-06: a largura mínima do intervalo, 2 % da mediana típica do sinal…
ENVELOPE_FLOOR_SPAN = 0.01           # … ou 1 % do intervalo válido do catálogo, o que for maior
MIN_HOURS = 6                        # G3-06: um dia com menos horas a funcionar não tem mediana fiável
RUN_MIN_S = 3000                     # G3-06: uma hora conta se o ativo funcionou ≥ 50 min nela
ENVELOPE_Q = 0.10                    # G3-06: o intervalo normal vai do percentil 10 ao 90 das medianas diárias (não do
                                     # mín ao máx: um só dia anormal alargava-o e escondia um erro que fica)

# G3-03: a matriz de valores que não podem ser negativos, por tabela e campo (build.py passos 6 e 9: os segundos,
# kWh, m³ e contagens somam-se; os KPIs são somas das horas ou rácios dessas somas). Um `< 0` com NULL devolve
# UNKNOWN e a linha não conta — os NULLs legítimos (volume e alarmes sem o sinal, KPIs sem base de cálculo) não
# são rejeitados. availability/coverage/kwh_per_m3/efficiency/cop já têm intervalo próprio na regra: não se duplica.
_KPI_NEGATIVE = ("hours", "run_s", "fault_s", "no_data_s", "planned_stop_s", "planned_with_data_s", "run_planned_s",
                 "failures", "alarms", "energy_kwh", "energy_s", "volume_m3", "useful_kwh", "useful_basis_kwh",
                 "mtbf_h", "mttr_h", "alarms_per_24h_run")
NEGATIVE_FIELDS = {
    "fact_asset_hour": ("run_s", "starting_s", "stopped_s", "fault_s", "maintenance_s", "no_data_s",
                        "planned_stop_s", "planned_s", "planned_with_data_s", "run_planned_s",
                        "failures", "alarms", "energy_kwh", "energy_s", "volume_m3", "volume_s",
                        "useful_kwh", "useful_basis_kwh"),
    "kpi_asset_shift": _KPI_NEGATIVE,
    "kpi_asset_day": _KPI_NEGATIVE,          # as duas tabelas de KPIs têm as mesmas colunas numéricas
}


@dataclass
class Report:
    partition: str                   # o dia, YYYY-MM-DD
    rows: int                        # amostras da silver no dia (as que o gold resume)
    findings: list[Finding] = field(default_factory=list)

    @property
    def status(self) -> str:
        severities = {f.severity for f in self.findings}
        return "fail" if "blocker" in severities else "warn" if "warn" in severities else "pass"

    @property
    def summary(self) -> str:
        """Uma linha para o humano: os achados que importam (warn/blocker), até 4. Se só houver `info`, DIZ isso —
        "sem achados" só quando não existe finding nenhum (com findings `info` registados na atestação,
        dizer "sem achados" seria mentira)."""
        shown = [f for f in self.findings if f.severity != "info"][:4]
        if shown:
            return "; ".join(f"{f.id}{'/' + f.asset if f.asset else ''} {f.severity}: {f.detail}" for f in shown)
        if self.findings:
            return "só findings info (sem warn nem blocker): " + "; ".join(
                f"{f.id}{'/' + f.asset if f.asset else ''} info: {f.detail}" for f in self.findings[:4])
        return "sem achados"

    def attestation(self, files: dict[str, str], inputs: dict | None = None) -> bytes:
        """O ficheiro `_gates/g3/dt=….json`. `files`: caminho gold → checksum do lakeFS (o que o hook confere).
        `inputs`: de onde veio o gold (commit da silver, partições, commit de bronze de cada uma); o manifest da release
        copia-o daqui, para a release levar a prova consigo (ADR-019, D7 e D8)."""
        doc = {"gate": "G3", "version": 1, "status": self.status, "partition": self.partition, "files": files,
               "rows": self.rows, "rules": [asdict(f) for f in self.findings], "summary": self.summary,
               "gold_version": GOLD_VERSION, "inputs": inputs or {}}
        return json.dumps(doc, ensure_ascii=False, sort_keys=True).encode()


def _src(path) -> str:
    return f"read_parquet({_lit(path)}, hive_partitioning = false)"


def evaluate(day: date, gold_files: dict[str, Path], silver_files: list[Path], *, silver_hours: set[int],
             history: list[Path] | None = None, asset_history: list[Path] | None = None) -> Report:
    """`gold_files`: caminho gold → ficheiro local (o resultado do build). `silver_files`: os ficheiros da janela.
    `silver_hours`: as horas (0–23) do dia D que têm silver no `main` (as outras foram recusadas pelo G2 ou não correram).
    `history`: os `fact_tag_hour` dos dias anteriores que existem no gold (até 28), para o volume (só os últimos 7) e a
    deriva; `asset_history`: os `fact_asset_hour` desses dias (a deriva só conta as horas em que o ativo funcionou)."""
    history = history or []
    t0 = datetime.combine(day, time(0), UTC)
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    for table in ("fact_tag_hour", "fact_tag_minute", "fact_asset_hour", "kpi_asset_shift", "kpi_asset_day"):
        con.execute(f"CREATE VIEW {table} AS SELECT * FROM {_src(gold_files[gold_path(table, day)])}")
    one = lambda sql: con.execute(sql).fetchall()[0][0]     # noqa: E731

    # a silver do dia, contada à parte: a mesma regra do instante do evento (clock_skew → server_ts)
    if silver_files:
        files = "[" + ", ".join(_lit(f) for f in silver_files) + "]"
        con.execute(f"""CREATE VIEW silver_day AS
            SELECT asset_id, tag_name FROM read_parquet({files}, hive_partitioning = false)
            WHERE CASE WHEN list_contains(dq_flags, 'clock_skew') THEN server_ts ELSE ts_utc END
                  >= TIMESTAMPTZ '{t0.isoformat()}'
              AND CASE WHEN list_contains(dq_flags, 'clock_skew') THEN server_ts ELSE ts_utc END
                  < TIMESTAMPTZ '{(t0 + timedelta(days=1)).isoformat()}'""")
    else:
        con.execute("CREATE VIEW silver_day AS SELECT NULL::VARCHAR AS asset_id, NULL::VARCHAR AS tag_name WHERE false")
    rows = one("SELECT count(*) FROM silver_day")
    report = Report(day.isoformat(), rows)
    f = report.findings

    def null_check(rule: str, table: str, where: str, label: str) -> None:
        """Regista NULLs proibidos sem transformar NULLs legítimos em erros.

        As condições são explícitas por coluna: uma comparação SQL com NULL devolve UNKNOWN e,
        sem esta verificação, a linha poderia escapar ao gate.
        """
        count = one(f"SELECT count(*) FROM {table} WHERE {where}")
        if count:
            f.append(Finding(rule, "blocker", count, 0, f"{table}: {count} linhas com {label}"))

    def negative_check(table: str) -> None:
        """G3-03 negativos: a matriz NEGATIVE_FIELDS desta tabela. Conta por coluna (o detalhe diz quais) e,
        quando há alguma, quantas linhas têm pelo menos um negativo. `< 0` com NULL é UNKNOWN: os NULLs
        legítimos não contam."""
        columns = NEGATIVE_FIELDS[table]
        per_column = con.execute(f"SELECT {', '.join(f'count(*) FILTER (WHERE {c} < 0)' for c in columns)} "
                                 f"FROM {table}").fetchone()
        bad = [(c, n) for c, n in zip(columns, per_column) if n]
        if bad:
            rows = one(f"SELECT count(*) FROM {table} WHERE {' OR '.join(f'{c} < 0' for c in columns)}")
            f.append(Finding("G3-03", "blocker", rows, 0, f"{table}: {rows} linhas com valores negativos: "
                             + ", ".join(f"{c} < 0 em {n}" for c, n in bad)))

    catalog = load_catalog()
    def asset_in(assets) -> str:
        values = ", ".join(_lit(a) for a in sorted(assets))
        return f"asset_id IN ({values})" if values else "FALSE"

    alarm_asset = asset_in({t.asset for t in catalog if t.tag == "alarm"})
    flow_asset = asset_in({a for a, m in ASSETS.items() if m.flow_tag})
    efficiency_asset = asset_in({a for a, m in ASSETS.items() if m.asset_type in ("pump", "motor")})
    cop_asset = asset_in({a for a, m in ASSETS.items() if m.asset_type == "chiller"})

    # G3-01 reconciliação: amostras no gold = linhas da silver, por ativo e tag (e o minuto bate com a hora)
    for table, time_column in (("fact_tag_hour", "hour_utc"), ("fact_tag_minute", "minute_utc")):
        extra = "OR minutes_with_data IS NULL" if table == "fact_tag_hour" else ""
        null_check("G3-01", table,
                   f"asset_id IS NULL OR tag_name IS NULL OR {time_column} IS NULL OR samples IS NULL "
                   f"OR good_samples IS NULL OR seconds_with_data IS NULL {extra} "
                   "OR (samples > 0 AND good_ratio IS NULL)",
                   "NULL em chaves, contagens ou good_ratio obrigatório")
    diff = con.execute("""
        WITH g AS (SELECT asset_id, tag_name, sum(samples) AS n FROM fact_tag_hour GROUP BY ALL),
             s AS (SELECT asset_id, tag_name, count(*) AS n FROM silver_day GROUP BY ALL)
        SELECT coalesce(g.asset_id, s.asset_id), coalesce(g.tag_name, s.tag_name), coalesce(g.n, 0), coalesce(s.n, 0)
        FROM g FULL JOIN s ON g.asset_id = s.asset_id AND g.tag_name = s.tag_name
        WHERE coalesce(g.n, 0) <> coalesce(s.n, 0) ORDER BY 1, 2""").fetchall()
    if diff:
        a, t, g, s = diff[0]
        f.append(Finding("G3-01", "blocker", len(diff), 0, f"{len(diff)} tags com amostras diferentes da silver "
                                                         f"(ex.: {a}.{t}: gold {g}, silver {s})"))
    # G3-01 (minuto ↔ hora): os minutos de cada hora têm de somar as `samples` dessa hora no fact_tag_hour, por
    # ativo/tag/HORA (FULL JOIN: deteta grupos em falta num dos lados e somas diferentes). A comparação da soma
    # global do dia deixava passar erros compensados — uma amostra a mais numa tag (ou numa hora) e a menos noutra
    # anulavam-se na soma total. Tabelas vazias não geram grupos nenhum (quem bloqueia isso é o G3-02).
    per_hour = con.execute("""
        WITH m AS (SELECT asset_id, tag_name, date_trunc('hour', minute_utc) AS hour_utc, sum(samples) AS n
                   FROM fact_tag_minute GROUP BY ALL),
             h AS (SELECT asset_id, tag_name, hour_utc, samples AS n FROM fact_tag_hour)
        SELECT coalesce(m.asset_id, h.asset_id), coalesce(m.tag_name, h.tag_name), coalesce(m.hour_utc, h.hour_utc),
               m.n, h.n
        FROM m FULL JOIN h ON m.asset_id = h.asset_id AND m.tag_name = h.tag_name AND m.hour_utc = h.hour_utc
        WHERE m.n IS DISTINCT FROM h.n
        ORDER BY 1, 2, 3""").fetchall()
    if per_hour:
        a, t, hh, mn, hr = per_hour[0]
        when = f"{hh:%Y-%m-%d %H:%M}" if hh is not None else "?"
        if mn is None:
            case = f"hora sem minutos no fact_tag_minute (o fact_tag_hour tem {hr} amostras)"
        elif hr is None:
            case = f"minutos sem linha no fact_tag_hour (somam {mn} amostras)"
        else:
            case = f"somas diferentes (minutos {mn}, hora {hr})"
        f.append(Finding("G3-01", "blocker", len(per_hour), 0,
                         f"{len(per_hour)} grupos ativo/tag/hora por reconciliar entre fact_tag_minute e fact_tag_hour "
                         f"(ex.: {a}.{t} {when}: {case})"))

    # G3-02 buracos: a grelha completa do dia em cada série (uma hora sem dados aparece com cobertura 0, nunca
    # falta a linha). O build gera a grelha para TODO o catálogo — 24 horas por ativo no fact_asset_hour e por
    # tag no fact_tag_hour, 1440 minutos por tag no fact_tag_minute (build.py, passos 3, 6 e 7) —, por isso há
    # duas verificações por tabela: um anti-join contra as séries esperadas do catálogo (sem ele, uma tabela
    # vazia ou uma série removida inteira não gerava grupo nenhum no GROUP BY e passava despercebida) e a
    # validação da grelha de cada série presente (NULL, duplicados, instantes fora do dia ou desalinhados).
    con.execute("CREATE VIEW expected_asset AS SELECT * FROM (VALUES "
                + ", ".join(f"({_lit(a)})" for a in sorted({t.asset for t in catalog})) + ") AS v(asset_id)")
    con.execute("CREATE VIEW expected_tag AS SELECT * FROM (VALUES "
                + ", ".join(f"({_lit(a)}, {_lit(t)})" for a, t in sorted({(t.asset, t.tag) for t in catalog}))
                + ") AS v(asset_id, tag_name)")
    for table, view, keys, column, last, per_series, unit in (
            ("fact_asset_hour", "expected_asset", ("asset_id",), "hour_utc",
             t0 + timedelta(hours=23), 24, "horas"),
            ("fact_tag_hour", "expected_tag", ("asset_id", "tag_name"), "hour_utc",
             t0 + timedelta(hours=23), 24, "horas"),
            ("fact_tag_minute", "expected_tag", ("asset_id", "tag_name"), "minute_utc",
             t0 + timedelta(minutes=1439), 1440, "minutos")):
        on = " AND ".join(f"t.{k} = e.{k}" for k in keys)
        absent = con.execute(f"""SELECT {", ".join(f"e.{k}" for k in keys)} FROM {view} e
                                 WHERE NOT EXISTS (SELECT 1 FROM {table} t WHERE {on})""").fetchall()
        if absent:
            f.append(Finding("G3-02", "blocker", len(absent), 0,
                             f"{table}: {len(absent)} séries do catálogo sem uma única linha (ex.: {absent[0]})"))
        grain = "hour" if column == "hour_utc" else "minute"
        bad = con.execute(f"""
            SELECT {", ".join(keys)}, count(*) AS n_rows, count(DISTINCT {column}) AS n
            FROM {table} GROUP BY ALL
            HAVING n_rows <> {per_series} OR n <> {per_series} OR count({column}) <> n_rows
                OR min({column}) IS DISTINCT FROM TIMESTAMPTZ '{t0.isoformat()}'
                OR max({column}) IS DISTINCT FROM TIMESTAMPTZ '{last.isoformat()}'
                OR count(*) FILTER (WHERE {column} IS NULL
                    OR {column} < TIMESTAMPTZ '{t0.isoformat()}'
                    OR {column} >= TIMESTAMPTZ '{(t0 + timedelta(days=1)).isoformat()}'
                    OR {column} <> date_trunc('{grain}', {column})) > 0
                OR count(*) FILTER (WHERE {" OR ".join(f"{k} IS NULL" for k in keys)}) > 0
        """).fetchall()
        if bad:
            f.append(Finding("G3-02", "blocker", len(bad), 0,
                             f"{table}: {len(bad)} séries com grelha inválida; esperadas {per_series} {unit} "
                             f"distintas de {day} (ex.: {bad[0]})"))

    # G3-03 física: segundos, disponibilidade, energia, volume e KPIs dentro do possível
    null_check("G3-03", "fact_asset_hour", f"""
        asset_id IS NULL OR hour_utc IS NULL OR run_s IS NULL OR starting_s IS NULL OR stopped_s IS NULL
        OR fault_s IS NULL OR maintenance_s IS NULL OR no_data_s IS NULL OR planned_stop_s IS NULL
        OR planned_s IS NULL OR planned_with_data_s IS NULL OR run_planned_s IS NULL OR failures IS NULL
        OR energy_kwh IS NULL OR energy_s IS NULL OR useful_kwh IS NULL OR useful_basis_kwh IS NULL
        OR ({flow_asset} AND (volume_m3 IS NULL OR volume_s IS NULL))
        OR ({alarm_asset} AND alarms IS NULL)
    """, "NULL em colunas obrigatórias (volume só é obrigatório onde existe caudal; alarmes só onde existe o sinal)")
    seconds = one("""SELECT count(*) FROM fact_asset_hour WHERE run_s + starting_s + stopped_s + fault_s + maintenance_s
                     + no_data_s <> 3600 OR planned_s + planned_stop_s <> 3600 OR planned_with_data_s > planned_s
                     OR run_planned_s > planned_with_data_s""")
    if seconds:
        f.append(Finding("G3-03", "blocker", seconds, 0, f"{seconds} horas cujos segundos não somam 3600"))
    negative_check("fact_asset_hour")
    lo, hi = KWH_PER_M3
    for table in ("kpi_asset_shift", "kpi_asset_day"):
        null_check("G3-03", table, f"""
            asset_id IS NULL OR production_date IS NULL OR start_utc IS NULL OR end_utc IS NULL
            OR hours IS NULL OR complete IS NULL
            OR (hours > 0 AND (run_s IS NULL OR fault_s IS NULL OR no_data_s IS NULL
                OR planned_stop_s IS NULL OR planned_with_data_s IS NULL OR run_planned_s IS NULL
                OR failures IS NULL OR energy_kwh IS NULL OR energy_s IS NULL
                OR useful_kwh IS NULL OR useful_basis_kwh IS NULL OR coverage IS NULL))
            OR (planned_with_data_s > 0 AND availability IS NULL)
            OR (hours > 0 AND {flow_asset} AND volume_m3 IS NULL)
            OR (hours > 0 AND {alarm_asset} AND alarms IS NULL)
            -- build.py passo 9: mtbf_h/mttr_h só existem com failures > 0 e alarms_per_24h_run só com run_s > 0;
            -- sem o sinal alarm (alarms NULL) o alarms_per_24h_run fica NULL legítimo, daí a condição por ativo
            OR (failures > 0 AND (mtbf_h IS NULL OR mttr_h IS NULL))
            OR (run_s > 0 AND {alarm_asset} AND alarms_per_24h_run IS NULL)
            OR (volume_m3 > 0 AND energy_s > 0 AND kwh_per_m3 IS NULL)
            OR ({efficiency_asset} AND useful_basis_kwh > 0 AND efficiency IS NULL)
            OR ({cop_asset} AND useful_basis_kwh > 0 AND cop IS NULL)
        """, "NULL obrigatório ou condicional; NULLs sem base de cálculo continuam permitidos")
        negative_check(table)
        for asset, value, detail in con.execute(f"""
                SELECT asset_id, availability, 'disponibilidade fora de [0, 1]' FROM {table} WHERE availability NOT BETWEEN 0 AND 1
                UNION ALL SELECT asset_id, coverage, 'cobertura fora de [0, 1]' FROM {table} WHERE coverage NOT BETWEEN 0 AND 1
                UNION ALL SELECT asset_id, kwh_per_m3, 'kWh/m³ fora de [{lo}; {hi}]' FROM {table} WHERE kwh_per_m3 NOT BETWEEN {lo} AND {hi}
                UNION ALL SELECT asset_id, efficiency, 'rendimento fora de ]0, 1]' FROM {table} WHERE efficiency <= 0 OR efficiency > 1
                UNION ALL SELECT asset_id, cop, 'COP fora de ]0, {COP_MAX}]' FROM {table} WHERE cop <= 0 OR cop > {COP_MAX}
                ORDER BY 1, 3""").fetchall():
            f.append(Finding("G3-03", "blocker", round(value, 4), 0, f"{table}: {detail}", asset))

    # G3-07 estado desconhecido: o ativo fica "sem dados" o dia inteiro (nenhum segundo com estado), mas os seus sinais
    # têm leituras GOOD. Quase sempre é o estado inicial que falta (o gateway só escreve o `state` ao mudar), não uma
    # falha de comunicação. Foi o caso do MOTOR-01 na Oracle a 23-11: 100 % das leituras GOOD, a 30 kW e 1480 rpm, e
    # cobertura 0 nos KPIs. Aviso e não bloqueio: o gold está coerente com o que leu; quem o vê tem de saber porquê.
    for asset, good in con.execute("""
            WITH a AS (SELECT asset_id FROM fact_asset_hour GROUP BY 1 HAVING sum(no_data_s) = count(*) * 3600),
                 t AS (SELECT asset_id, sum(good_samples) AS good FROM fact_tag_hour GROUP BY 1)
            SELECT asset_id, t.good FROM a JOIN t USING (asset_id) WHERE t.good > 0 ORDER BY 1""").fetchall():
        f.append(Finding("G3-07", "warn", int(good), 0, f"o dia inteiro sem estado, mas com {good} leituras GOOD: "
                                                        "falta o estado inicial do sinal state?", asset))

    # G3-04 cobertura: horas do dia sem silver no main (recusadas pelo G2, ou que não correram)
    missing = sorted(set(range(24)) - set(silver_hours))
    if missing:
        severity = "blocker" if len(missing) > MISSING_HOURS_BLOCK else "warn"
        f.append(Finding("G3-04", severity, len(missing), MISSING_HOURS_BLOCK,
                         f"{len(missing)} horas sem silver no main: {', '.join(f'{h:02d}h' for h in missing[:8])}"))

    # G3-05 volume e G3-06 deriva: contra os dias anteriores que já estão no gold
    if history:
        con.execute("CREATE VIEW hist AS SELECT * FROM read_parquet([" + ", ".join(_lit(p) for p in history)
                    + "], hive_partitioning = false)")
        per_day = [r[0] for r in con.execute(f"""SELECT sum(samples) FROM hist WHERE hour_utc::DATE >= DATE '{day - timedelta(days=VOLUME_DAYS)}'
                                                GROUP BY hour_utc::DATE ORDER BY 1""").fetchall()]
        mean = sum(per_day) / len(per_day) if per_day else 0.0
        change = (rows - mean) / mean if mean else 0.0
        if not per_day:                          # só há histórico com mais de 7 dias (uma paragem longa)
            f.append(Finding("G3-05", "info", 0, VOLUME_TOLERANCE,
                             f"sem gold nos {VOLUME_DAYS} dias anteriores para comparar o volume"))
        elif abs(change) > VOLUME_TOLERANCE:
            f.append(Finding("G3-05", "warn", round(change, 4), VOLUME_TOLERANCE,
                             f"{rows} amostras no dia contra uma média de {mean:.0f} nos {len(per_day)} dias anteriores ({change:+.0%})"))
    else:
        f.append(Finding("G3-05", "info", 0, VOLUME_TOLERANCE, "sem dias anteriores no gold para comparar o volume"))

    days = one("SELECT count(DISTINCT hour_utc::DATE) FROM hist") if history else 0
    if days < MIN_HISTORY_DAYS:
        f.append(Finding("G3-06", "info", days, MIN_HISTORY_DAYS, f"só {days} dias anteriores no gold: a deriva ainda não se calcula"))
    else:
        skip = "('Connected', 'alarm', 'run_hours')"
        # só as horas em que o ativo FUNCIONOU (≥ RUN_MIN_S): um dia parado não é um problema de dados, e não pode
        # entrar na referência (deixava o G3-06 cego ao ativo durante 28 dias — revisão de 05-12)
        if asset_history:
            con.execute("CREATE VIEW hist_a AS SELECT asset_id, hour_utc, run_s FROM read_parquet(["
                        + ", ".join(_lit(p) for p in asset_history) + "], hive_partitioning = false)")
            ran_ref = f"JOIN hist_a a ON a.asset_id = h.asset_id AND a.hour_utc = h.hour_utc AND a.run_s >= {RUN_MIN_S}"
        else:
            ran_ref = ""
        found = con.execute(f"""
            WITH ref AS (SELECT h.asset_id, h.tag_name, h.hour_utc::DATE AS d, median(h.mean_value) AS m FROM hist h {ran_ref}
                         WHERE h.mean_value IS NOT NULL AND h.tag_name NOT IN {skip} GROUP BY ALL
                         HAVING count(*) >= {MIN_HOURS}),
                 env AS (SELECT asset_id, tag_name, quantile_cont(m, {ENVELOPE_Q}) AS lo, quantile_cont(m, {1 - ENVELOPE_Q}) AS hi,
                                median(m) AS mid, count(*) AS n FROM ref GROUP BY ALL),
                 cur AS (SELECT t.asset_id, t.tag_name, median(t.mean_value) AS m, count(*) AS n FROM fact_tag_hour t
                         JOIN fact_asset_hour a ON a.asset_id = t.asset_id AND a.hour_utc = t.hour_utc AND a.run_s >= {RUN_MIN_S}
                         WHERE t.mean_value IS NOT NULL AND t.tag_name NOT IN {skip} GROUP BY ALL)
            SELECT c.asset_id, c.tag_name, c.m, e.lo, e.hi, e.mid, coalesce(e.n, 0) FROM cur c
            LEFT JOIN env e USING (asset_id, tag_name) WHERE c.n >= {MIN_HOURS} ORDER BY 1, 2""").fetchall()
        spans = {(t.asset, t.tag): t.eu_max - t.eu_min for t in catalog if t.eu_min is not None and t.eu_max is not None}
        unchecked = []
        for asset, tag, m, lo, hi, mid, n in found:
            if n < MIN_HISTORY_DAYS:                     # uma tag nova, ou um ativo que pouco funcionou: sem referência
                unchecked.append(f"{asset}.{tag}")
                continue
            width = max(hi - lo, ENVELOPE_FLOOR_REL * abs(mid), ENVELOPE_FLOOR_SPAN * spans.get((asset, tag), 0.0))
            if m < lo - width or m > hi + width:
                edge = hi + width if m > hi else lo - width
                f.append(Finding("G3-06", "warn", round(m, 4), round(edge, 4),
                                 f"{tag}: a mediana do dia a funcionar ({m:.4g}) está fora do que é normal nas últimas "
                                 f"semanas ({lo:.4g}–{hi:.4g}, com folga {width:.3g})", asset))
        if unchecked:
            f.append(Finding("G3-06", "info", len(unchecked), MIN_HISTORY_DAYS,
                             f"sem {MIN_HISTORY_DAYS} dias de referência (não verificadas): {', '.join(unchecked[:6])}"))
    # NULLs são verificados nas regras G3-01/G3-02/G3-03 acima, com condições por coluna.
    # Não existe um G3-08 aditivo: os consumidores e os testes das atestações mantêm o contrato
    # de IDs existente, e os NULLs legitimamente sem base de cálculo não são tratados como erro.
    con.close()
    return report
