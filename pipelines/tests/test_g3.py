"""Gate G3 (ADR-019, D6; docs/gates-contract.md, secção 6): cada regra apanha o que deve, num gold verdadeiro adulterado."""
import json

import duckdb
import pyarrow
import pyarrow.compute
import pytest

from fixture_gold import SATURDAY, SUNDAY
from gold import g3
from gold.build import gold_path
from silver.g2 import Finding
from test_gold_build import build, silver_files

ALL_HOURS = set(range(24))


@pytest.fixture(scope="module")
def sunday(gold_lake, tmp_path_factory):
    lake = gold_lake[0]
    tmp = tmp_path_factory.mktemp("g3")
    saturday = build(lake, tmp, SATURDAY)
    return build(lake, tmp, SUNDAY, previous=saturday), silver_files(lake, SUNDAY, tmp), tmp


def tampered(result, tmp, table, select):
    """Uma cópia dos ficheiros do gold em que `table` passa a ser `select` (`FROM T` = a tabela verdadeira)."""
    files = dict(result.files)
    original = files[gold_path(table, SUNDAY)]
    out = tmp / f"tampered-{table}-{abs(hash(select))}.parquet"
    source = f"read_parquet('{original}', hive_partitioning = false)"
    duckdb.sql(f"COPY ({select.replace('FROM T', 'FROM ' + source)}) TO '{out}' (FORMAT PARQUET)")
    files[gold_path(table, SUNDAY)] = out
    return files


def ids(report, severity=None):
    return sorted({f.id for f in report.findings if severity is None or f.severity == severity})


def test_the_real_gold_passes_and_without_history_volume_and_drift_are_only_info(sunday):
    result, silver, _ = sunday
    report = g3.evaluate(SUNDAY, result.files, silver, silver_hours=ALL_HOURS)
    assert report.status == "pass" and ids(report) == ["G3-05", "G3-06"] and ids(report, "info") == ["G3-05", "G3-06"]
    assert report.rows > 40_000
    # só há findings info: o summary tem de o DIZER — com findings na atestação, dizer que não há nenhum é mentira
    assert report.summary != "sem achados" and report.summary.startswith("só findings info")
    assert "G3-05" in report.summary and "G3-06" in report.summary


def test_the_summary_only_says_no_findings_when_there_are_none():
    """Unidade, sem base: só com zero findings se diz que não há nenhum; com só `info` diz que só há info; com
    warn mostra o warn."""
    empty = g3.Report("2026-11-01", 0)
    assert empty.summary == "sem achados"
    info_only = g3.Report("2026-11-01", 0, [Finding("G3-05", "info", 0, 0.2, "sem histórico"),
                                            Finding("G3-06", "info", 3, 7, "só 3 dias")])
    assert info_only.summary != empty.summary
    assert info_only.summary.startswith("só findings info")
    assert "G3-05" in info_only.summary and "G3-06" in info_only.summary
    mixed = g3.Report("2026-11-01", 0, [Finding("G3-05", "info", 0, 0.2, "sem histórico"),
                                        Finding("G3-04", "warn", 2, 6, "2 horas sem silver")])
    assert "G3-04" in mixed.summary and "só findings info" not in mixed.summary


def test_g3_01_a_missing_sample_is_a_blocker(sunday):
    result, silver, tmp = sunday
    files = tampered(result, tmp, "fact_tag_hour",
                     "SELECT * REPLACE (CASE WHEN tag_name = 'power_kw' AND hour(hour_utc) = 3 THEN samples - 1 ELSE samples END AS samples) FROM T")
    report = g3.evaluate(SUNDAY, files, silver, silver_hours=ALL_HOURS)
    assert report.status == "fail" and "G3-01" in ids(report, "blocker")



def _minute_samples(result, where):
    """As `samples` de uma linha do fact_tag_minute real (pré-condição dos testes de reconciliação)."""
    src = result.files[gold_path("fact_tag_minute", SUNDAY)]
    return duckdb.connect().execute(f"SELECT samples FROM read_parquet('{src}', hive_partitioning = false) "
                                   f"WHERE {where}").fetchone()[0]


def test_g3_01_minute_vs_hour_catches_errors_compensated_across_tags(sunday):
    """Na MESMA hora, uma amostra a menos numa tag e a mais noutra: a soma global do dia (e a reconciliação com a
    silver, que lê o fact_tag_hour) não mudam — só a reconciliação minuto↔hora POR ativo/tag/hora vê o erro."""
    result, silver, tmp = sunday
    where = "asset_id = 'PUMP-01' AND tag_name = 'power_kw' AND hour(minute_utc) = 3 AND minute(minute_utc) = 0"
    assert _minute_samples(result, where) >= 2          # pré-condição: há amostra para tirar (senão o teste prova nada)
    files = tampered(result, tmp, "fact_tag_minute", f"""
        SELECT * REPLACE (
            CASE
                WHEN {where} THEN samples - 1
                WHEN asset_id = 'PUMP-01' AND tag_name = 'flow_rate'
                     AND hour(minute_utc) = 3 AND minute(minute_utc) = 0 THEN samples + 1
                ELSE samples
            END AS samples
        ) FROM T
    """)
    report = g3.evaluate(SUNDAY, files, silver, silver_hours=ALL_HOURS)
    assert ids(report, "blocker") == ["G3-01"]
    finding = next(f for f in report.findings if f.id == "G3-01")
    assert finding.value == 2                       # os dois grupos: power_kw −1 e flow_rate +1 na mesma hora
    assert "somas diferentes" in finding.detail


def test_g3_01_minute_vs_hour_catches_errors_compensated_across_hours(sunday):
    """A MESMA tag em duas horas: −1 na hora 3 e +1 na hora 4 anulam-se na soma do dia E na soma por tag — a
    reconciliação tem de ser por hora."""
    result, silver, tmp = sunday
    where = "asset_id = 'PUMP-01' AND tag_name = 'power_kw' AND hour(minute_utc) = 3 AND minute(minute_utc) = 0"
    assert _minute_samples(result, where) >= 2          # pré-condição
    files = tampered(result, tmp, "fact_tag_minute", f"""
        SELECT * REPLACE (
            CASE
                WHEN {where} THEN samples - 1
                WHEN asset_id = 'PUMP-01' AND tag_name = 'power_kw'
                     AND hour(minute_utc) = 4 AND minute(minute_utc) = 0 THEN samples + 1
                ELSE samples
            END AS samples
        ) FROM T
    """)
    report = g3.evaluate(SUNDAY, files, silver, silver_hours=ALL_HOURS)
    assert ids(report, "blocker") == ["G3-01"]


def test_g3_01_minute_vs_hour_detects_groups_missing_on_either_side(sunday):
    """FULL JOIN: uma hora sem os seus minutos (grupo só no fact_tag_hour) e minutos sem a linha de hora
    (grupo só no fact_tag_minute) têm de ser detetados e identificados no detalhe."""
    result, silver, tmp = sunday
    no_minutes = tampered(result, tmp, "fact_tag_minute",
                          "SELECT * FROM T WHERE NOT (asset_id = 'PUMP-01' AND tag_name = 'power_kw' "
                          "AND hour(minute_utc) = 3)")
    report = g3.evaluate(SUNDAY, no_minutes, silver, silver_hours=ALL_HOURS)
    assert "G3-01" in ids(report, "blocker")
    detail = "; ".join(f.detail for f in report.findings if f.id == "G3-01")
    assert "sem minutos no fact_tag_minute" in detail and "power_kw" in detail
    no_hour = tampered(result, tmp, "fact_tag_hour",
                       "SELECT * FROM T WHERE NOT (asset_id = 'PUMP-01' AND tag_name = 'power_kw' "
                       "AND hour(hour_utc) = 3)")
    report = g3.evaluate(SUNDAY, no_hour, silver, silver_hours=ALL_HOURS)
    assert "G3-01" in ids(report, "blocker")
    detail = "; ".join(f.detail for f in report.findings if f.id == "G3-01")
    assert "sem linha no fact_tag_hour" in detail


def test_g3_02_a_missing_hour_is_a_blocker(sunday):
    result, silver, tmp = sunday
    files = tampered(result, tmp, "fact_asset_hour", "SELECT * FROM T WHERE NOT (asset_id = 'MOTOR-01' AND hour(hour_utc) = 7)")
    assert ids(g3.evaluate(SUNDAY, files, silver, silver_hours=ALL_HOURS), "blocker") == ["G3-02"]


@pytest.mark.parametrize("table, select", [
    ("fact_asset_hour", "SELECT * REPLACE (run_s + 1 AS run_s) FROM T"),                    # 3601 segundos numa hora
    ("fact_asset_hour", "SELECT * REPLACE (-energy_kwh AS energy_kwh) FROM T"),
    ("kpi_asset_shift", "SELECT * REPLACE (CASE WHEN efficiency IS NOT NULL THEN 1.2 END AS efficiency) FROM T"),
    ("kpi_asset_day", "SELECT * REPLACE (CASE WHEN kwh_per_m3 IS NOT NULL THEN 3.0 END AS kwh_per_m3) FROM T"),
])
def test_g3_03_physics(sunday, table, select):
    result, silver, tmp = sunday
    assert ids(g3.evaluate(SUNDAY, tampered(result, tmp, table, select), silver, silver_hours=ALL_HOURS), "blocker") == ["G3-03"]



def test_g3_03_negative_seconds_compensated_in_the_3600_sum(sunday):
    """Segundos negativos que COMPENSAM na soma de 3600: run_s = −1 com no_data_s += run_s + 1 (e planned_stop_s = −1
    com planned_s += planned_stop_s + 1). A regra da soma continua a ver 3600 e as outras verificações não disparam —
    só a matriz de negativos apanha."""
    result, silver, tmp = sunday
    files = tampered(result, tmp, "fact_asset_hour", """
        SELECT * REPLACE (
            CASE WHEN asset_id = 'MOTOR-01' AND hour(hour_utc) = 7 THEN -1 ELSE run_s END AS run_s,
            CASE WHEN asset_id = 'MOTOR-01' AND hour(hour_utc) = 7 THEN no_data_s + run_s + 1 ELSE no_data_s END AS no_data_s,
            CASE WHEN asset_id = 'MOTOR-01' AND hour(hour_utc) = 8 THEN planned_s + planned_stop_s + 1 ELSE planned_s END AS planned_s,
            CASE WHEN asset_id = 'MOTOR-01' AND hour(hour_utc) = 8 THEN -1 ELSE planned_stop_s END AS planned_stop_s
        ) FROM T
    """)
    report = g3.evaluate(SUNDAY, files, silver, silver_hours=ALL_HOURS)
    assert ids(report, "blocker") == ["G3-03"]


@pytest.mark.parametrize("column", ["energy_s", "volume_s", "useful_kwh"])
def test_g3_03_negative_matrix_fact_asset_hour_fields(sunday, column):
    """Campos da matriz que a verificação antiga não olhava. `-(col + 1)`: NULL + 1 = NULL, por isso os NULLs
    legítimos (volume_s fora da bomba) continuam NULL e não são rejeitados."""
    result, silver, tmp = sunday
    files = tampered(result, tmp, "fact_asset_hour", f"SELECT * REPLACE (-({column} + 1) AS {column}) FROM T")
    assert ids(g3.evaluate(SUNDAY, files, silver, silver_hours=ALL_HOURS), "blocker") == ["G3-03"]


KPI_NEGATIVE_COLUMNS = ["hours", "run_s", "fault_s", "no_data_s", "planned_stop_s", "planned_with_data_s",
                        "run_planned_s", "failures", "alarms", "energy_kwh", "energy_s", "volume_m3",
                        "useful_kwh", "useful_basis_kwh", "mtbf_h", "mttr_h", "alarms_per_24h_run"]


@pytest.mark.parametrize("table", ["kpi_asset_shift", "kpi_asset_day"])
@pytest.mark.parametrize("column", KPI_NEGATIVE_COLUMNS)
def test_g3_03_negative_matrix_kpi_fields(sunday, table, column):
    """Cada campo numérico dos KPIs que não pode ser negativo (build.py passo 9: somas das horas ou rácios de
    somas). A verificação antiga não olhava a nenhum campo negativo nos KPIs. `-(col + 1)` preserva os NULLs."""
    result, silver, tmp = sunday
    files = tampered(result, tmp, table, f"SELECT * REPLACE (-({column} + 1) AS {column}) FROM T")
    assert ids(g3.evaluate(SUNDAY, files, silver, silver_hours=ALL_HOURS), "blocker") == ["G3-03"]


@pytest.mark.parametrize("table", ["kpi_asset_shift", "kpi_asset_day"])
def test_g3_03_negative_matrix_keeps_legitimate_nulls(sunday, table):
    """O contrário também tem de ser verdade: NULL < 0 é UNKNOWN, por isso os NULLs legítimos (volume sem caudal,
    alarmes sem o sinal, mtbf/mttr sem avarias, alarms_per_24h_run sem o sinal alarm) não são rejeitados."""
    result, silver, tmp = sunday
    files = tampered(result, tmp, table, """
        SELECT * REPLACE (
            CASE WHEN asset_id <> 'PUMP-01' THEN NULL ELSE volume_m3 END AS volume_m3,
            CASE WHEN asset_id = 'CHILLER-01' THEN NULL ELSE alarms END AS alarms,
            CASE WHEN failures = 0 THEN NULL ELSE mtbf_h END AS mtbf_h,
            CASE WHEN failures = 0 THEN NULL ELSE mttr_h END AS mttr_h,
            CASE WHEN asset_id = 'CHILLER-01' THEN NULL ELSE alarms_per_24h_run END AS alarms_per_24h_run
        ) FROM T
    """)
    assert "G3-03" not in ids(g3.evaluate(SUNDAY, files, silver, silver_hours=ALL_HOURS), "blocker")


@pytest.mark.parametrize("table,column,rule", [
    ("fact_tag_hour", "samples", "G3-01"),
    ("fact_asset_hour", "run_s", "G3-03"),
    ("fact_asset_hour", "energy_kwh", "G3-03"),
    ("fact_asset_hour", "useful_basis_kwh", "G3-03"),
    ("kpi_asset_shift", "coverage", "G3-03"),
    ("kpi_asset_shift", "availability", "G3-03"),
    ("kpi_asset_day", "energy_kwh", "G3-03"),
    ("kpi_asset_day", "failures", "G3-03"),
    ("kpi_asset_day", "useful_basis_kwh", "G3-03"),
])
def test_g3_required_nulls_are_blockers(sunday, table, column, rule):
    result, silver, tmp = sunday
    files = tampered(result, tmp, table, f"SELECT * REPLACE (NULL AS {column}) FROM T")
    report = g3.evaluate(SUNDAY, files, silver, silver_hours=ALL_HOURS)
    assert rule in ids(report, "blocker"), (table, column, report.summary)


def test_g3_legitimate_nulls_are_not_blockers(sunday):
    result, silver, tmp = sunday
    asset_files = tampered(result, tmp, "fact_asset_hour", """
        SELECT * REPLACE (
            CASE WHEN asset_id = 'CHILLER-01' THEN NULL ELSE alarms END AS alarms,
            CASE WHEN asset_id <> 'PUMP-01' THEN NULL ELSE volume_m3 END AS volume_m3,
            CASE WHEN asset_id <> 'PUMP-01' THEN NULL ELSE volume_s END AS volume_s
        ) FROM T
    """)
    assert "G3-03" not in ids(g3.evaluate(SUNDAY, asset_files, silver, silver_hours=ALL_HOURS), "blocker")
    kpi_files = tampered(result, tmp, "kpi_asset_shift", """
        SELECT * REPLACE (
            CASE WHEN planned_with_data_s = 0 THEN NULL ELSE availability END AS availability,
            CASE WHEN volume_m3 > 0 AND energy_s > 0 THEN kwh_per_m3 ELSE NULL END AS kwh_per_m3,
            CASE WHEN useful_basis_kwh > 0 THEN efficiency ELSE NULL END AS efficiency,
            CASE WHEN useful_basis_kwh > 0 THEN cop ELSE NULL END AS cop
        ) FROM T
    """)
    assert "G3-03" not in ids(g3.evaluate(SUNDAY, kpi_files, silver, silver_hours=ALL_HOURS), "blocker")


def test_g3_conditional_kpi_null_with_a_calculation_base_is_a_blocker(sunday):
    result, silver, tmp = sunday
    files = tampered(result, tmp, "kpi_asset_day", """
        SELECT * REPLACE (CASE WHEN volume_m3 > 0 AND energy_s > 0 THEN NULL ELSE kwh_per_m3 END AS kwh_per_m3) FROM T
    """)
    assert "G3-03" in ids(g3.evaluate(SUNDAY, files, silver, silver_hours=ALL_HOURS), "blocker")


@pytest.mark.parametrize("table", ["kpi_asset_shift", "kpi_asset_day"])
@pytest.mark.parametrize("column", ["mtbf_h", "mttr_h"])
def test_g3_03_mtbf_mttr_null_with_failures_is_a_blocker(sunday, table, column):
    """build.py passo 9: com failures > 0 o mtbf_h/mttr_h têm base de cálculo e têm de existir; um NULL aí é
    adulteração (antes o G3-03 não olhava para estas colunas e a adulteração passava)."""
    result, silver, tmp = sunday
    src = result.files[gold_path(table, SUNDAY)]
    n = duckdb.connect().execute(f"SELECT count(*) FROM read_parquet('{src}') WHERE failures > 0").fetchone()[0]
    assert n > 0                       # pré-condição: sem linhas com failures > 0 o teste passa por vazio
    files = tampered(result, tmp, table,
                     f"SELECT * REPLACE (CASE WHEN failures > 0 THEN NULL ELSE {column} END AS {column}) FROM T")
    assert "G3-03" in ids(g3.evaluate(SUNDAY, files, silver, silver_hours=ALL_HOURS), "blocker")


@pytest.mark.parametrize("table", ["kpi_asset_shift", "kpi_asset_day"])
def test_g3_03_alarms_per_24h_null_with_run_and_alarm_signal_is_a_blocker(sunday, table):
    """Com run_s > 0 num ativo COM o sinal alarm (PUMP-01, MOTOR-01), o alarms_per_24h_run tem base de cálculo."""
    result, silver, tmp = sunday
    src = result.files[gold_path(table, SUNDAY)]
    n = duckdb.connect().execute(f"""SELECT count(*) FROM read_parquet('{src}')
                                     WHERE run_s > 0 AND asset_id IN ('PUMP-01', 'MOTOR-01')
                                       AND alarms_per_24h_run IS NOT NULL""").fetchone()[0]
    assert n > 0                       # pré-condição: sem base de cálculo o teste passa por vazio
    files = tampered(result, tmp, table, """
        SELECT * REPLACE (CASE WHEN run_s > 0 AND asset_id IN ('PUMP-01', 'MOTOR-01')
                               THEN NULL ELSE alarms_per_24h_run END AS alarms_per_24h_run) FROM T
    """)
    assert "G3-03" in ids(g3.evaluate(SUNDAY, files, silver, silver_hours=ALL_HOURS), "blocker")


@pytest.mark.parametrize("table", ["kpi_asset_shift", "kpi_asset_day"])
def test_g3_03_conditional_kpi_nulls_without_calculation_base_are_legitimate(sunday, table):
    """Os NULLs legítimos continuam permitidos: mtbf_h/mttr_h com failures = 0 (sem avarias não há MTBF) e
    alarms_per_24h_run no CHILLER-01, que não tem o sinal alarm (alarms NULL → sem base, mesmo com run_s > 0)."""
    result, silver, tmp = sunday
    files = tampered(result, tmp, table, """
        SELECT * REPLACE (
            CASE WHEN failures = 0 THEN NULL ELSE mtbf_h END AS mtbf_h,
            CASE WHEN failures = 0 THEN NULL ELSE mttr_h END AS mttr_h,
            CASE WHEN asset_id = 'CHILLER-01' THEN NULL ELSE alarms_per_24h_run END AS alarms_per_24h_run
        ) FROM T
    """)
    assert "G3-03" not in ids(g3.evaluate(SUNDAY, files, silver, silver_hours=ALL_HOURS), "blocker")


def test_g3_02_rejects_duplicate_outside_and_null_hours(sunday):
    result, silver, tmp = sunday
    duplicate = tampered(result, tmp, "fact_asset_hour", "SELECT * FROM T UNION ALL (SELECT * FROM T LIMIT 1)")
    assert "G3-02" in ids(g3.evaluate(SUNDAY, duplicate, silver, silver_hours=ALL_HOURS), "blocker")
    outside = tampered(result, tmp, "fact_asset_hour", """
        SELECT * REPLACE (CASE WHEN asset_id = 'MOTOR-01' AND hour(hour_utc) = 7
                               THEN hour_utc + INTERVAL 1 DAY ELSE hour_utc END AS hour_utc) FROM T
    """)
    assert "G3-02" in ids(g3.evaluate(SUNDAY, outside, silver, silver_hours=ALL_HOURS), "blocker")
    misaligned = tampered(result, tmp, "fact_asset_hour", """
        SELECT * REPLACE (CASE WHEN asset_id = 'MOTOR-01' AND hour(hour_utc) = 7
                               THEN hour_utc + INTERVAL 30 MINUTE ELSE hour_utc END AS hour_utc) FROM T
    """)
    assert "G3-02" in ids(g3.evaluate(SUNDAY, misaligned, silver, silver_hours=ALL_HOURS), "blocker")
    null_hour = tampered(result, tmp, "fact_asset_hour", """
        SELECT * REPLACE (CASE WHEN asset_id = 'MOTOR-01' AND hour(hour_utc) = 7
                               THEN NULL ELSE hour_utc END AS hour_utc) FROM T
    """)
    assert "G3-02" in ids(g3.evaluate(SUNDAY, null_hour, silver, silver_hours=ALL_HOURS), "blocker")


def test_g3_empty_tag_tables_are_not_mistaken_for_a_null_cell(sunday):
    result, _, tmp = sunday
    # tampered() starts from result.files each time; replace both inputs explicitly for this edge case.
    files = dict(result.files)
    for table in ("fact_tag_minute", "fact_tag_hour"):
        changed = tampered(result, tmp, table, "SELECT * FROM T WHERE false")
        files[gold_path(table, SUNDAY)] = changed[gold_path(table, SUNDAY)]
    report = g3.evaluate(SUNDAY, files, [], silver_hours=ALL_HOURS)
    # sum() de uma tabela vazia é NULL, não uma célula NULL: o G3-01 não dispara (uma célula NULL disparava)
    assert "G3-01" not in ids(report, "blocker")
    # mas as séries esperadas do catálogo desapareceram todas: o anti-join do G3-02 tem de bloquear
    assert "G3-02" in ids(report, "blocker")


def test_g3_02_an_empty_fact_asset_hour_is_a_blocker(sunday):
    """Tabela vazia: sem o anti-join contra o catálogo, o GROUP BY não gerava grupo nenhum e o dia passava."""
    result, silver, tmp = sunday
    files = tampered(result, tmp, "fact_asset_hour", "SELECT * FROM T WHERE false")
    assert ids(g3.evaluate(SUNDAY, files, silver, silver_hours=ALL_HOURS), "blocker") == ["G3-02"]


def test_g3_02_an_asset_without_any_of_the_24_hours_is_a_blocker(sunday):
    """Remover as 24 linhas inteiras de um ativo também não gerava grupo no GROUP BY: só o anti-join deteta."""
    result, silver, tmp = sunday
    files = tampered(result, tmp, "fact_asset_hour", "SELECT * FROM T WHERE asset_id <> 'MOTOR-01'")
    assert ids(g3.evaluate(SUNDAY, files, silver, silver_hours=ALL_HOURS), "blocker") == ["G3-02"]


@pytest.mark.parametrize("table", ["fact_tag_hour", "fact_tag_minute"])
def test_g3_02_a_tag_series_without_any_row_is_a_blocker(sunday, table):
    """O mesmo para uma série (ativo, tag) removida inteira — no fact_tag_minute o G3-02 também se aplica
    (1440 minutos por tag); o G3-01 dispara em simultâneo porque as somas deixam de bater, e bem."""
    result, silver, tmp = sunday
    files = tampered(result, tmp, table, "SELECT * FROM T WHERE NOT (asset_id = 'PUMP-01' AND tag_name = 'power_kw')")
    assert "G3-02" in ids(g3.evaluate(SUNDAY, files, silver, silver_hours=ALL_HOURS), "blocker")


def test_g3_04_hours_refused_by_g2_warn_and_more_than_six_block(sunday):
    result, silver, _ = sunday
    few = g3.evaluate(SUNDAY, result.files, silver, silver_hours=ALL_HOURS - {10, 11})
    many = g3.evaluate(SUNDAY, result.files, silver, silver_hours=set(range(17)))
    assert few.status == "warn" and ids(few, "warn") == ["G3-04"] and "10h, 11h" in few.summary
    assert many.status == "fail" and ids(many, "blocker") == ["G3-04"]


def _history(result, tmp, days, change="T.mean_value", samples="T.samples"):
    """`days` dias anteriores falsos, feitos do próprio domingo (com o volume e as médias que se quiser)."""
    out = []
    for back in range(1, days + 1):
        path = tmp / f"hist-{back}-{abs(hash((change, samples)))}.parquet"
        duckdb.sql(f"""COPY (SELECT T.* REPLACE (T.hour_utc - INTERVAL {back} DAY AS hour_utc, {change} AS mean_value,
                       {samples} AS samples) FROM read_parquet('{result.files[gold_path('fact_tag_hour', SUNDAY)]}',
                       hive_partitioning = false) T) TO '{path}' (FORMAT PARQUET)""")
        out.append(path)
    return out


def _asset_history(result, tmp, backs, run="T.run_s"):
    """O fact_asset_hour do domingo como dias anteriores (`backs`: quantos dias para trás, um a um)."""
    out = []
    for back in backs:
        path = tmp / f"ahist-{back}-{abs(hash(run))}.parquet"
        duckdb.sql(f"""COPY (SELECT T.* REPLACE (T.hour_utc - INTERVAL {back} DAY AS hour_utc, {run} AS run_s)
                       FROM read_parquet('{result.files[gold_path('fact_asset_hour', SUNDAY)]}', hive_partitioning = false) T)
                       TO '{path}' (FORMAT PARQUET)""")
        out.append(path)
    return out


def _day(result, tmp, back, change="T.mean_value"):
    return _history(result, tmp, back, change=change)[-1]


def test_g3_05_with_only_old_history_is_info_not_a_crash(sunday):
    """Revisão de 05-12: depois de uma paragem de 7+ dias só há gold com mais de 7 dias (o G3-06 lê 28): o G3-05 não
    tem com que comparar o volume, e não pode rebentar (dividia por zero e o gold_daily ficava a falhar)."""
    result, silver, tmp = sunday
    old = [_day(result, tmp, back) for back in range(9, 18)]
    report = g3.evaluate(SUNDAY, result.files, silver, silver_hours=ALL_HOURS, history=old)
    assert [f.severity for f in report.findings if f.id == "G3-05"] == ["info"] and report.status == "pass"


def test_g3_06_a_day_stopped_is_not_a_warning_and_does_not_blind_the_rule(sunday):
    """Só contam as horas a funcionar: um dia com a bomba parada na referência não entra nela, e um erro a seguir
    continua a ser visto."""
    result, silver, tmp = sunday
    backs = range(1, 10)
    hist = [_day(result, tmp, b, change="CASE WHEN T.tag_name = 'flow_rate' AND " + str(b) + " = 3 THEN 0 ELSE T.mean_value END")
            for b in backs]
    stopped = _asset_history(result, tmp, [3], run="CASE WHEN T.asset_id = 'PUMP-01' THEN 0 ELSE T.run_s END")
    assets = stopped + _asset_history(result, tmp, [b for b in backs if b != 3])
    normal = g3.evaluate(SUNDAY, result.files, silver, silver_hours=ALL_HOURS, history=hist, asset_history=assets)
    assert not [f for f in normal.findings if f.id == "G3-06" and f.severity == "warn"]
    shifted = [_day(result, tmp, b, change="CASE WHEN T.tag_name = 'flow_rate' THEN T.mean_value * 10 ELSE T.mean_value END")
               for b in backs]
    seen = g3.evaluate(SUNDAY, result.files, silver, silver_hours=ALL_HOURS, history=shifted, asset_history=assets)
    assert ("PUMP-01", "warn") in [(f.asset, f.severity) for f in seen.findings if f.id == "G3-06"]


def test_g3_06_an_error_that_stays_is_still_seen_the_next_days(sunday):
    """Percentis 10–90, não mín–máx: os primeiros dias do erro na referência não o escondem (com mín–máx avisava só
    no 1.º dia). A partir do 3.º dia na referência o erro passa a ser "o normal" — o aviso dura ~3 dias."""
    result, silver, tmp = sunday
    for bad_days in (1, 2):              # com 28 dias de referência, os 2 primeiros dias do erro não o escondem
        # os dias normais estão 20 abaixo de hoje; os `bad_days` mais recentes já têm o erro (iguais a hoje)
        hist = [_day(result, tmp, b, change="T.mean_value - 20" if b > bad_days else "T.mean_value") for b in range(1, 29)]
        moved = g3.evaluate(SUNDAY, result.files, silver, silver_hours=ALL_HOURS, history=hist)
        assert any(f.id == "G3-06" and f.severity == "warn" for f in moved.findings), bad_days


def test_g3_06_a_tag_without_history_is_reported_as_not_checked(sunday):
    result, silver, tmp = sunday
    hist = [_day(result, tmp, b, change="T.mean_value") for b in range(1, 9)]
    import pyarrow.parquet as pq
    for path in hist:                                   # a temperatura exterior ainda não existia nesses dias
        t = pq.read_table(path)
        pq.write_table(t.filter(pyarrow.compute.not_equal(t["tag_name"], "ambient_temp")), path)
    report = g3.evaluate(SUNDAY, result.files, silver, silver_hours=ALL_HOURS, history=hist)
    info = [f for f in report.findings if f.id == "G3-06" and f.severity == "info"]
    assert info and "CHILLER-01.ambient_temp" in info[0].detail


def test_g3_05_volume_against_the_previous_days(sunday):
    result, silver, tmp = sunday
    same = g3.evaluate(SUNDAY, result.files, silver, silver_hours=ALL_HOURS, history=_history(result, tmp, 3))
    assert "G3-05" not in ids(same)
    double = g3.evaluate(SUNDAY, result.files, silver, silver_hours=ALL_HOURS, history=_history(result, tmp, 3, samples="T.samples * 2"))
    assert ids(double, "warn") == ["G3-05"] and double.status == "warn"          # aviso, nunca bloqueio


def test_g3_06_drift_is_a_warning_once_there_is_history(sunday):
    result, silver, tmp = sunday
    short = g3.evaluate(SUNDAY, result.files, silver, silver_hours=ALL_HOURS, history=_history(result, tmp, 3))
    assert [f.severity for f in short.findings if f.id == "G3-06"] == ["info"]   # 3 dias não chegam (mínimo 7)
    stable = g3.evaluate(SUNDAY, result.files, silver, silver_hours=ALL_HOURS, history=_history(result, tmp, 8))
    assert "G3-06" not in ids(stable)
    moved = g3.evaluate(SUNDAY, result.files, silver, silver_hours=ALL_HOURS,
                        history=_history(result, tmp, 8, change="CASE WHEN T.tag_name = 'bearing_temp' THEN T.mean_value - 20 ELSE T.mean_value END"))
    drift = [f for f in moved.findings if f.id == "G3-06"]
    assert [(f.asset, f.severity) for f in drift] == [("PUMP-01", "warn")] and "bearing_temp" in drift[0].detail


def test_g3_06_normal_day_to_day_variation_is_not_a_warning_but_a_gross_error_is(sunday):
    """A pergunta nova (ADR-027 passo 9): o PSI avisava quase todos os dias com a carga variável. Aqui o histórico tem
    dias com a carga ±30 % (a variação normal); hoje dentro dela não avisa, e um ×10 (uma troca de unidades) avisa."""
    result, silver, tmp = sunday
    varied = []
    for back, k in enumerate((0.7, 1.3, 0.85, 1.15, 0.75, 1.25, 1.0, 0.9), start=1):
        varied += _history(result, tmp, back, change=f"CASE WHEN T.tag_name = 'flow_rate' THEN T.mean_value * {k} "
                                                      "ELSE T.mean_value END")[-1:]
    normal = g3.evaluate(SUNDAY, result.files, silver, silver_hours=ALL_HOURS, history=varied)
    assert "G3-06" not in ids(normal)
    gross = []
    for back in range(1, 9):
        gross += _history(result, tmp, back, change="CASE WHEN T.tag_name = 'flow_rate' THEN T.mean_value * 10 "
                                                    "ELSE T.mean_value END")[-1:]
    tenfold = g3.evaluate(SUNDAY, result.files, silver, silver_hours=ALL_HOURS, history=gross)
    assert [(f.asset, f.detail.split(":")[0]) for f in tenfold.findings if f.id == "G3-06"] == [("PUMP-01", "flow_rate")]


def test_the_attestation_carries_the_checksums_and_the_inputs(sunday):
    result, silver, _ = sunday
    report = g3.evaluate(SUNDAY, result.files, silver, silver_hours=ALL_HOURS)
    doc = json.loads(report.attestation({"gold/x/dt=2026-11-01/data.parquet": "abc"}, {"silver_commit": "c0ffee"}))
    assert doc["gate"] == "G3" and doc["status"] == "pass" and doc["partition"] == "2026-11-01"
    assert doc["files"] == {"gold/x/dt=2026-11-01/data.parquet": "abc"} and doc["inputs"]["silver_commit"] == "c0ffee"
    assert {r["id"] for r in doc["rules"]} == {"G3-05", "G3-06"}                    # os `info` ficam registados


def test_g3_07_an_asset_without_state_all_day_but_with_good_readings_is_a_warning(sunday):
    """O caso do MOTOR-01 na Oracle (23-11): leituras todas GOOD, mas o estado nunca conhecido, cobertura 0."""
    result, silver, tmp = sunday
    assert "G3-07" not in ids(g3.evaluate(SUNDAY, result.files, silver, silver_hours=ALL_HOURS))
    motor = "asset_id = 'MOTOR-01'"
    zero = ", ".join(f"CASE WHEN {motor} THEN 0 ELSE {c} END AS {c}" for c in
                     ("run_s", "starting_s", "stopped_s", "fault_s", "maintenance_s", "planned_with_data_s", "run_planned_s"))
    files = tampered(result, tmp, "fact_asset_hour",
                     f"SELECT * REPLACE ({zero}, CASE WHEN {motor} THEN 3600 ELSE no_data_s END AS no_data_s) FROM T")
    report = g3.evaluate(SUNDAY, files, silver, silver_hours=ALL_HOURS)
    found = [x for x in report.findings if x.id == "G3-07"]
    assert report.status == "warn" and [(x.severity, x.asset) for x in found] == [("warn", "MOTOR-01")]
    assert found[0].value > 10_000                                   # as leituras GOOD do motor nesse dia
