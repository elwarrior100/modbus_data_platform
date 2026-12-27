import pyarrow as pa
import pytest

from fake_lake import FakeLake
from helpers import NOW, sample
from ingest import bronze
from ingest.bronze import load_nodes
from ingest.spool import Spool
from ingest.writer import Writer


class Crash(Exception):
    pass


def writer(spool, lake, hook=None, **kw):
    return Writer(spool, lake, load_nodes(), max_rows=10, max_age_s=0, now=lambda: NOW, hook=hook, **kw)


def lake_event_ids(lake):
    ids = []
    for data in lake.main_files().values():
        ids += bronze.from_parquet(data).column("event_id").to_pylist()
    return ids


def exported_ids(spool):
    rows = spool.db.execute("SELECT event_id FROM events WHERE batch_id IN (SELECT batch_id FROM batches WHERE state = 'exported')")
    return {r[0] for r in rows.fetchall()}


def fresh(dsn, n=25):
    spool = Spool(dsn)
    spool.add([sample(i) for i in range(n)])
    return spool, FakeLake()


def test_a_normal_run_exports_everything_to_main(dsn):
    spool, lake = fresh(dsn)
    done = writer(spool, lake).run_once()
    assert [state for _, state in done] == ["exported"] * 3                    # 10 + 10 + 5
    ids = lake_event_ids(lake)
    assert sorted(ids) == sorted(e.event_id for b in done for e in spool.rows(b[0]))
    assert len(ids) == len(set(ids)) == 25
    assert any(path.startswith("bronze/dt=2026-11-07/hour=14/") for path in lake.main_files())
    assert not [b for b in lake.branches if b.startswith("etl-")]               # os branches exportados são apagados


def test_killing_the_writer_at_every_step_never_duplicates_or_loses(new_dsn):
    steps = []
    spool, lake = fresh(new_dsn())
    writer(spool, lake, hook=steps.append).run_once()
    assert len(steps) == 15                                                     # 5 pontos por lote x 3 lotes

    for crash_at in range(len(steps)):
        case = new_dsn()
        spool, lake = fresh(case)
        calls = {"n": 0}

        def die(step, crash_at=crash_at, calls=calls):
            calls["n"] += 1
            if calls["n"] - 1 == crash_at:
                raise Crash(step)

        with pytest.raises(Crash):
            writer(spool, lake, hook=die).run_once()
        spool.add([sample(i) for i in range(100, 103)])                        # chegam amostras enquanto está morto
        reopened = Spool(case)                                                # reinício: a base de dados é a mesma
        writer(reopened, lake).run_once()

        ids = lake_event_ids(lake)
        assert len(ids) == len(set(ids)) == 28, f"crash no passo {crash_at} ({steps[crash_at]})"
        assert reopened.counts()["batches"] == {"exported": reopened.counts()["batches"]["exported"]}
        assert set(ids) == exported_ids(reopened)


def test_a_malformed_sample_rejects_its_batch_and_never_reaches_main(dsn):
    spool, lake = fresh(dsn, n=9)
    spool.add([sample(500, node="ns=2;s=INVENTADO.x")])                        # 9 boas + 1 má = um lote de 10
    done = writer(spool, lake).run_once()
    assert [state for _, state in done] == ["rejected"]
    assert lake_event_ids(lake) == []                                          # o main não foi tocado
    branch = f"etl-{done[0][0]}"
    assert any(p.endswith("g1_report.json") for p in lake.branches[branch]["committed"])   # a autópsia está no branch
    assert ("delete_branch", branch) not in lake.calls                             # um lote recusado guarda o branch
    assert spool.batch(done[0][0]).state == "rejected"
    assert "G1-03" in spool.db.execute("SELECT detail FROM batches").fetchone()[0]


def test_a_rejected_batch_does_not_block_the_good_ones_after_it(dsn):
    spool, lake = fresh(dsn, n=9)
    spool.add([sample(500, node="ns=2;s=INVENTADO.x")])
    spool.add([sample(i) for i in range(1000, 1010)])
    states = [s for _, s in writer(spool, lake).run_once()]
    assert states == ["rejected", "exported"]
    assert len(lake_event_ids(lake)) == 10


def test_a_deterministic_data_error_quarantines_only_its_batch(dsn):
    spool, lake = fresh(dsn, n=9)
    spool.add([sample(500, status=-1)])                       # 9 boas + 1 inválida = primeiro lote de 10
    spool.add([sample(i) for i in range(1000, 1010)])          # lote válido seguinte
    done = writer(spool, lake).run_once()
    assert [state for _, state in done] == ["quarantined", "exported"]
    bad_id, good_id = done[0][0], done[1][0]
    assert spool.batch(bad_id).state == "quarantined"
    assert spool.batch(good_id).state == "exported"
    assert len(lake_event_ids(lake)) == 10                     # só o lote válido chegou ao main
    branch = f"etl-{bad_id}"
    assert any(p.endswith("data_error.json") for p in lake.branches[branch]["committed"])
    assert ("delete_branch", branch) not in lake.calls
    detail = spool.db.execute("SELECT detail FROM batches WHERE batch_id = %s", (bad_id,)).fetchone()[0]
    assert "dados incompatíveis com o esquema bronze" in detail
    # A quarentena é terminal: uma nova passagem não volta a processar nem a bloquear o lote.
    assert writer(spool, lake).run_once() == []


def test_infrastructure_errors_are_not_converted_to_quarantine(dsn, monkeypatch):
    spool, lake = fresh(dsn, n=10)
    def fail(*args, **kwargs):
        raise RuntimeError("lakeFS unavailable")
    monkeypatch.setattr(lake, "upload", fail)
    with pytest.raises(RuntimeError, match="lakeFS unavailable"):
        writer(spool, lake).run_once()
    assert spool.counts()["batches"] == {"pending": 1}


@pytest.mark.parametrize("error", [
    pa.ArrowCancelled("cancelado"),
    pa.ArrowMemoryError("sem memória"),
    pa.ArrowCapacityError("capacidade excedida"),
    pa.ArrowNotImplementedError("não implementado"),
], ids=lambda e: type(e).__name__)
def test_arrow_cancellation_memory_and_capacity_errors_propagate_and_leave_the_batch_pending(dsn, monkeypatch, error):
    """ADR-035: só erros determinísticos de dados viram DataError/quarentena. ArrowCancelled, ArrowMemoryError,
    ArrowCapacityError e ArrowNotImplementedError não são ValueError/TypeError/OverflowError (hierarquia do
    pyarrow verificada): propagam-se e o lote fica pending, em vez de ser quarentenado como "dados inválidos"."""
    spool, lake = fresh(dsn, n=10)
    spool.add([sample(i) for i in range(1000, 1010)])          # o lote válido seguinte
    def fail(*args, **kwargs):
        raise error
    monkeypatch.setattr(pa, "table", fail)                      # a falha injetada em pa.table, como na revisão
    with pytest.raises(type(error)):
        writer(spool, lake).run_once()
    assert spool.counts()["batches"] == {"pending": 1}           # não quarentenado: fica pending para retry
    assert lake_event_ids(lake) == []                            # nada chegou ao main
    assert not any(p.endswith("data_error.json") for b in lake.branches.values() for p in b["committed"])
    monkeypatch.undo()                                           # sem a falha, o lote pendente retoma e exporta
    assert [state for _, state in writer(spool, lake).run_once()] == ["exported", "exported"]
    assert len(lake_event_ids(lake)) == 20


def test_uncommitted_files_never_reach_main(tmp_path):
    """A garantia do lakeFS de que o writer depende: o que está só no staging não se junta."""
    lake = FakeLake()
    lake.ensure_branch("b")
    lake.upload("b", "bronze/x.parquet", b"x")
    assert lake.merge("b", "main", "m") is False and lake.main_files("bronze/") == {}
