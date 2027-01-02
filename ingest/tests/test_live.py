"""Caminho live (ADR-022, L1): o trigger no spool copia cada amostra nova para a hypertable, e NUNCA faz falhar a
escrita do collector. Os testes com base precisam de um Postgres com a extensão timescaledb (INGEST_TEST_DSN)."""
import psycopg
import pytest

from helpers import NOW, SEC, sample
from ingest.bronze import load_nodes
from ingest.envelope import Event
import threading
import time

from ingest.live import ensure, install, installed, keep_installed, node_rows, try_install
from ingest.spool import Spool


def test_the_node_table_is_the_nodes_yaml_without_the_clocks():
    nodes = load_nodes()
    rows = {r[0]: r for r in node_rows()}
    assert set(rows) == {n for n, k in nodes.items() if k != "datetime"}
    assert rows["ns=2;s=PUMP-01.flow_rate"] == ("ns=2;s=PUMP-01.flow_rate", "PUMP-01", "flow_rate", "number")
    assert rows["ns=2;s=MOTOR-01.alarm"][3] == "boolean"
    assert rows["ns=2;s=PUMP-01.run_hours"][3] == "number"


def delete_jobs(dsn, live):
    """Remove as policies que install/ensure recriam; as amostras antigas não são o alvo destes testes."""
    with psycopg.connect(dsn, autocommit=True) as db:
        ts = db.execute("SELECT extnamespace::regnamespace::text FROM pg_extension "
                        "WHERE extname = 'timescaledb'").fetchone()[0]
        db.execute(f"SELECT {ts}.delete_job(job_id) FROM timescaledb_information.jobs WHERE hypertable_schema = %s",
                   (live,))


@pytest.fixture
def live(dsn):
    """Um spool num esquema novo, com o live num esquema próprio ao lado (apagado no fim)."""
    with psycopg.connect(dsn, autocommit=True) as db:
        if db.execute("SELECT count(*) FROM pg_extension WHERE extname = 'timescaledb'").fetchone()[0] == 0:
            pytest.skip("a base de teste não tem a extensão timescaledb")
        schema = db.execute("SELECT current_schema()").fetchone()[0]
    name = schema + "_live"
    spool = Spool(dsn)
    install(dsn, live=name)
    # as amostras dos testes são de 7-11 (helpers.NOW): a retenção de 7 dias do Timescale, que corre em segundo plano,
    # apagava-as a meio do teste. As políticas não são o que aqui se testa, por isso saem após cada reinstalação.
    delete_jobs(dsn, name)
    yield spool, dsn, name
    spool.close()
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute(f"DROP SCHEMA IF EXISTS {name} CASCADE")


def rows(dsn, live, where="true"):
    with psycopg.connect(dsn) as db:
        return db.execute(f"SELECT asset, tag, value, status, extract(epoch from time)::numeric, clock_skew "
                          f"FROM {live}.readings WHERE {where} ORDER BY time, tag").fetchall()


def failures(dsn, live):
    with psycopg.connect(dsn) as db:
        return db.execute(f"SELECT failures, last_error FROM {live}.health").fetchone()


def test_a_new_sample_is_in_the_hypertable_at_once_and_a_repeat_is_not_copied_twice(live):
    spool, dsn, name = live
    e = sample(1)
    assert spool.add([e, e]) == 1
    assert spool.add([e]) == 0                        # reentrega (ON CONFLICT DO NOTHING): o trigger não corre
    got = rows(dsn, name)
    assert len(got) == 1
    asset, tag, value, status, t, skew = got[0]
    assert (asset, tag, value, status, skew) == ("PUMP-01", "outlet_pressure", 5.001, 0, False)
    assert t * SEC == e.source_ts                     # o instante do dispositivo, exato ao microssegundo


def test_booleans_bad_readings_clocks_and_unknown_nodes(live):
    spool, dsn, name = live
    spool.add([sample(1, node="ns=2;s=MOTOR-01.alarm", value="true"),
               sample(2, node="ns=2;s=MOTOR-01.Connected", value="false"),
               sample(3, node="ns=2;s=PUMP-01.flow_rate", status=0x80000000),        # leitura má: valor NULL
               sample(4, node="ns=2;s=PUMP-01.device_clock", value='"2026-11-07T14:30:04+00:00"'),
               sample(5, node="ns=2;s=INVENTADO.sensor", value="1.0")])
    got = {(r[1], r[2], r[3]) for r in rows(dsn, name)}
    assert got == {("alarm", 1.0, 0), ("Connected", 0.0, 0), ("flow_rate", None, 0x80000000)}
    assert failures(dsn, name)[0] == 0


def test_a_device_clock_off_by_more_than_a_minute_uses_the_gateway_time(live):
    spool, dsn, name = live
    e = sample(1, source_ts=NOW - 10 * 60 * SEC)       # dispositivo 10 min atrasado em relação ao gateway
    spool.add([e])
    (_, _, _, _, t, skew), = rows(dsn, name)
    assert skew is True and t * SEC == e.server_ts


def test_a_value_that_does_not_convert_never_fails_the_spool(live):
    spool, dsn, name = live
    bad = sample(1, value='"não é um número"')
    good = sample(2)
    assert spool.add([bad, good]) == 2                # as duas ficam no spool (o bronze recebe as duas)
    assert spool.counts()["events"] == 2
    assert [r[2] for r in rows(dsn, name)] == [5.002]  # só a boa chega ao live
    n, error = failures(dsn, name)
    assert n == 1 and "double precision" in error


def test_without_the_live_schema_the_spool_keeps_working(live):
    """Como depois de restaurar um dump (o esquema live fica de fora): o trigger está lá, a hypertable não."""
    spool, dsn, name = live
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute(f"DROP SCHEMA {name} CASCADE")
    assert spool.add([sample(1), sample(2)]) == 2
    assert spool.counts()["events"] == 2


def test_install_is_idempotent_and_follows_the_nodes_yaml(live):
    spool, dsn, name = live
    install(dsn, live=name)
    install(dsn, live=name, nodes={"ns=2;s=PUMP-01.flow_rate": "double"})   # um nodes.yaml mais pequeno
    delete_jobs(dsn, name)
    with psycopg.connect(dsn) as db:
        assert db.execute(f"SELECT node_id FROM {name}.nodes").fetchall() == [("ns=2;s=PUMP-01.flow_rate",)]
    spool.add([sample(1), sample(2, node="ns=2;s=PUMP-01.flow_rate")])
    assert [r[1] for r in rows(dsn, name)] == ["flow_rate"]


def test_try_install_without_timescale_does_not_raise():
    assert try_install("postgresql://ninguem@127.0.0.1:1/nada?connect_timeout=1") is False


def test_the_keeper_puts_back_a_live_schema_dropped_while_the_collector_runs(live):
    """Um restauro (ou um DROP à mão) apaga o live com o collector a correr: na volta seguinte o vigia repõe-no e
    as amostras novas voltam a entrar, sem reiniciar o collector."""
    spool, dsn, name = live
    assert installed(dsn, live=name) and ensure(dsn, live=name)          # inteiro: o vigia não mexe em nada
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute(f"DROP SCHEMA {name} CASCADE")
    assert not installed(dsn, live=name)
    spool.add([sample(1)])                                                 # perdida para o live, não para o spool
    assert ensure(dsn, live=name) and installed(dsn, live=name)
    delete_jobs(dsn, name)
    spool.add([sample(2)])
    assert len(rows(dsn, name)) == 1 and spool.counts()["events"] == 2


def test_the_keeper_notices_a_disabled_trigger(live):
    spool, dsn, name = live
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute("ALTER TABLE events DISABLE TRIGGER live_copy")
    assert not installed(dsn, live=name)
    assert ensure(dsn, live=name) and installed(dsn, live=name)           # o CREATE OR REPLACE volta a ativá-lo


def test_the_keeper_installs_when_the_extension_arrives_later(new_dsn, monkeypatch):
    """O caso da promoção de 23-11: o collector arranca, o live ainda não se instala (aqui finge-se a extensão em
    falta); uma volta depois instala-se sozinho, sem reinício."""
    from ingest import live as mod
    dsn = new_dsn()
    with psycopg.connect(dsn, autocommit=True) as db:
        if db.execute("SELECT count(*) FROM pg_extension WHERE extname = 'timescaledb'").fetchone()[0] == 0:
            pytest.skip("a base de teste não tem a extensão timescaledb")
        schema = db.execute("SELECT current_schema()").fetchone()[0]
    name = schema + "_live"
    spool = Spool(dsn)
    real, calls = mod.install, []

    def install_later(*a, **k):                     # 1.ª tentativa: "a extensão timescaledb não está criada"
        calls.append(1)
        if len(calls) == 1:
            raise psycopg.errors.UndefinedObject("a extensão timescaledb não está criada nesta base")
        return real(*a, **k)

    monkeypatch.setattr(mod, "install", install_later)
    stop = threading.Event()
    t = threading.Thread(target=keep_installed, args=(dsn, stop), kwargs={"every": 0.2, "live": name}, daemon=True)
    try:
        t.start()
        deadline = time.monotonic() + 10
        while not installed(dsn, live=name) and time.monotonic() < deadline:
            time.sleep(0.1)
        assert installed(dsn, live=name) and len(calls) == 2
        time.sleep(0.6)                              # as voltas seguintes só verificam: não reinstalam
        assert len(calls) == 2
        spool.add([sample(1)])
        assert len(rows(dsn, name)) == 1
    finally:
        stop.set()
        t.join(5)
        spool.close()
        with psycopg.connect(dsn, autocommit=True) as db:
            db.execute(f"DROP SCHEMA IF EXISTS {name} CASCADE")
    assert not t.is_alive()


def test_a_quarantined_batch_is_visible_as_a_failed_g1_batch(live):
    spool, dsn, name = live
    spool.add([sample(20)])
    batch = spool.assign_batch(1, 0, NOW + 10 * SEC)
    spool.set_state(batch.batch_id, "quarantined", "dados inválidos")
    with psycopg.connect(dsn) as db:
        got = db.execute(f"SELECT batch_id, status, rows, detail FROM {name}.g1_batches").fetchall()
    assert got == [(batch.batch_id, "fail", batch.rows, "dados inválidos")]


def test_ensure_without_a_database_does_not_raise():
    assert ensure("postgresql://ninguem@127.0.0.1:1/nada?connect_timeout=1") is False


def test_each_finished_batch_lands_in_g1_batches_and_the_writer_never_fails(live):
    """ADR-023 (condição 1): o resultado do G1 de cada lote fica em live.g1_batches, com o instante em que terminou;
    os estados intermédios não entram; e sem a tabela o writer continua."""
    spool, dsn, name = live
    spool.add([sample(1), sample(2), sample(3)])
    ok = spool.assign_batch(2, 0, NOW + 10 * SEC)
    bad = spool.assign_batch(2, 0, NOW + 10 * SEC)
    spool.set_state(ok.batch_id, "exported")
    spool.set_state(bad.batch_id, "rejected", '["G1-03 nó desconhecido"]')
    spool.set_state(bad.batch_id, "rejected", '["G1-03 nó desconhecido"]')      # repetido: não conta outra vez
    with psycopg.connect(dsn) as db:
        got = db.execute(f"SELECT batch_id, status, rows, detail, validated_at > now() - interval '1 minute' "
                         f"FROM {name}.g1_batches ORDER BY status DESC").fetchall()
    assert got == [(ok.batch_id, "pass", ok.rows, None, True), (bad.batch_id, "fail", bad.rows, '["G1-03 nó desconhecido"]', True)]
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute(f"DROP TABLE {name}.g1_batches")
    assert not installed(dsn, live=name)
    spool.add([sample(4)])
    third = spool.assign_batch(5, 0, NOW + 10 * SEC)
    spool.set_state(third.batch_id, "exported")                                   # sem a tabela: não falha
    assert spool.batch(third.batch_id).state == "exported"
    assert ensure(dsn, live=name) and installed(dsn, live=name)


def _fake_live(dsn, name, nodes_sql=None, nodes_rows=None):
    """Um esquema live mínimo SEM Timescale: as tabelas e os triggers que o installed() vê, com a nodes
    povoada com o nodes.yaml (salvo indicação em contrário). Devolve a ligação (autocommit) aberta."""
    db = psycopg.connect(dsn, autocommit=True)
    db.execute(f"CREATE SCHEMA {name}")
    for table in ("readings", "health", "g1_batches"):
        db.execute(f"CREATE TABLE {name}.{table} (id INT)")   # só a existência conta para estas
    db.execute(nodes_sql or f"CREATE TABLE {name}.nodes (node_id TEXT PRIMARY KEY, asset TEXT NOT NULL, "
                          f"tag TEXT NOT NULL, kind TEXT NOT NULL)")
    if nodes_rows is None:
        nodes_rows = node_rows()
    if nodes_rows:
        with db.cursor() as cur:
            cur.executemany(f"INSERT INTO {name}.nodes VALUES (%s,%s,%s,%s)", nodes_rows)
    db.execute("CREATE FUNCTION dummy_trigger() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$")
    db.execute("CREATE TRIGGER live_copy AFTER INSERT ON events FOR EACH ROW EXECUTE FUNCTION dummy_trigger()")
    db.execute("CREATE TRIGGER live_g1 AFTER UPDATE OF state ON batches FOR EACH ROW EXECUTE FUNCTION dummy_trigger()")
    return db


@pytest.fixture
def fake_live(dsn):
    """Um esquema live falso ao lado do spool do teste (apagado no fim). Não precisa de Timescale."""
    with psycopg.connect(dsn, autocommit=True) as db:
        schema = db.execute("SELECT current_schema()").fetchone()[0]
    name = schema + "_live"
    spool = Spool(dsn)
    db = _fake_live(dsn, name)
    yield spool, dsn, name, db
    db.close()
    spool.close()
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute(f"DROP SCHEMA IF EXISTS {name} CASCADE")


def _insert_nodes(db, name, rows):
    with db.cursor() as cur:
        cur.executemany(f"INSERT INTO {name}.nodes (node_id, asset, tag, kind) VALUES (%s,%s,%s,%s) "
                        f"ON CONFLICT DO NOTHING", rows)


def test_installed_notices_the_nodes_table_missing_on_its_own(fake_live):
    """A falta ISOLADA de live.nodes: as outras tabelas e os triggers continuam lá, mas cada amostra falha o
    SELECT dos nós. O installed() tem de a detetar (é o que faz o vigia repor o esquema)."""
    spool, dsn, name, db = fake_live
    assert installed(dsn, live=name)                       # tudo presente e correto
    db.execute(f"DROP TABLE {name}.nodes")                 # só a nodes desaparece
    assert not installed(dsn, live=name)                   # tem de se notar
    db.execute(f"CREATE TABLE {name}.nodes (node_id TEXT PRIMARY KEY, asset TEXT NOT NULL, "
               f"tag TEXT NOT NULL, kind TEXT NOT NULL)")
    _insert_nodes(db, name, node_rows())
    assert installed(dsn, live=name)                       # reposta: volta a estar inteiro


def test_installed_notices_an_empty_nodes_table(fake_live):
    """A tabela existe com as colunas certas mas está VAZIA: o trigger não encontra nó nenhum e ignora todas
    as amostras silenciosamente (não falha, não conta no health). O installed() tem de a detetar."""
    spool, dsn, name, db = fake_live
    db.execute(f"DELETE FROM {name}.nodes")
    assert not installed(dsn, live=name)
    _insert_nodes(db, name, node_rows())
    assert installed(dsn, live=name)


def test_installed_notices_a_partial_nodes_table(fake_live):
    """A tabela só tem alguns nós (p. ex. um nodes.yaml a meio de uma atualização): as amostras dos nós em
    falta são ignoradas pelo trigger sem erro. O installed() compara o conteúdo com o nodes.yaml."""
    spool, dsn, name, db = fake_live
    rows = node_rows()
    db.execute(f"DELETE FROM {name}.nodes WHERE node_id <> %s", (rows[0][0],))
    assert db.execute(f"SELECT COUNT(*) FROM {name}.nodes").fetchone()[0] == 1
    assert not installed(dsn, live=name)                   # parcial: falta a maior parte dos nós
    _insert_nodes(db, name, rows[1:])
    assert installed(dsn, live=name)                       # completa: volta a estar inteiro


def test_installed_notices_a_nodes_table_with_wrong_schema(fake_live):
    """A tabela existe mas com colunas erradas (p. ex. de um restauro antigo): o SELECT do trigger
    (asset, tag, kind) falharia em cada amostra. O installed() valida as colunas, não só a existência."""
    spool, dsn, name, db = fake_live
    db.execute(f"DROP TABLE {name}.nodes")
    db.execute(f"CREATE TABLE {name}.nodes (id INT)")      # schema errado: não tem node_id/asset/tag/kind
    assert not installed(dsn, live=name)
    db.execute(f"DROP TABLE {name}.nodes")
    db.execute(f"CREATE TABLE {name}.nodes (node_id TEXT PRIMARY KEY, asset TEXT NOT NULL, "
               f"tag TEXT NOT NULL, kind TEXT NOT NULL)")
    _insert_nodes(db, name, node_rows())
    assert installed(dsn, live=name)                       # schema certo e conteúdo certo: inteiro


def test_installed_notices_a_nodes_table_with_wrong_content(fake_live):
    """As colunas estão certas mas o conteúdo não corresponde ao nodes.yaml (p. ex. kind trocado): o trigger
    converteria os valores com a regra errada. O installed() compara as linhas todas, não só os node_id."""
    spool, dsn, name, db = fake_live
    db.execute(f"UPDATE {name}.nodes SET kind = 'number' WHERE node_id = 'ns=2;s=MOTOR-01.alarm'")
    assert not installed(dsn, live=name)
    db.execute(f"UPDATE {name}.nodes SET kind = 'boolean' WHERE node_id = 'ns=2;s=MOTOR-01.alarm'")
    assert installed(dsn, live=name)


def test_reconcile_nodes_recreates_a_wrong_schema_table(fake_live):
    """Reparação de ponta a ponta SEM Timescale: a live.nodes existe com schema errado (colunas/tipos/PK
    trocados). Antes o install() falhava no DELETE/ON CONFLICT e o vigia jamais repunha. Agora o
    _reconcile_nodes (usado pelo install) apaga a tabela derivada e recria-a com o schema do contrato,
    povoando-a com o nodes.yaml — tudo na mesma transação."""
    from ingest.live import _reconcile_nodes
    spool, dsn, name, db = fake_live
    db.execute(f"DROP TABLE {name}.nodes")
    db.execute(f"CREATE TABLE {name}.nodes (id INT)")        # schema errado: sem node_id/asset/tag/kind
    assert not installed(dsn, live=name)
    with db.transaction(), db.cursor() as cur:
        _reconcile_nodes(cur, name, node_rows())
    assert installed(dsn, live=name)                          # reparada: schema certo + conteúdo certo
    got = db.execute(f"SELECT node_id, asset, tag, kind FROM {name}.nodes ORDER BY node_id").fetchall()
    assert set(got) == set(node_rows())


def test_reconcile_nodes_recreates_a_table_with_wrong_types(fake_live):
    """As colunas existem mas com tipos errados (node_id INT em vez de TEXT, sem PK): o ON CONFLICT (node_id)
    do install falharia. O _reconcile_nodes deteta e recria."""
    from ingest.live import _reconcile_nodes
    spool, dsn, name, db = fake_live
    db.execute(f"DROP TABLE {name}.nodes")
    db.execute(f"CREATE TABLE {name}.nodes (node_id INT, asset TEXT, tag TEXT, kind TEXT)")  # tipos/PK errados
    assert not installed(dsn, live=name)
    with db.transaction(), db.cursor() as cur:
        _reconcile_nodes(cur, name, node_rows())
    assert installed(dsn, live=name)


def test_reconcile_nodes_fixes_partial_content_without_dropping(fake_live):
    """Schema certo mas conteúdo parcial: o _reconcile_nodes NÃO apaga a tabela (preserva o que estiver
    correto) — só faz DELETE + upsert para convergir com o nodes.yaml."""
    from ingest.live import _reconcile_nodes
    spool, dsn, name, db = fake_live
    rows = node_rows()
    db.execute(f"DELETE FROM {name}.nodes WHERE node_id <> %s", (rows[0][0],))
    assert not installed(dsn, live=name)                      # parcial: detetado
    with db.transaction(), db.cursor() as cur:
        _reconcile_nodes(cur, name, rows)
    assert installed(dsn, live=name)                          # reparada: conteúdo convergido
    got = db.execute(f"SELECT node_id FROM {name}.nodes").fetchall()
    assert len(got) == len(rows)


def test_reconcile_nodes_is_idempotent(fake_live):
    """Correr o _reconcile_nodes duas vezes sobre uma tabela já correta não muda nada nem falha."""
    from ingest.live import _reconcile_nodes
    spool, dsn, name, db = fake_live
    assert installed(dsn, live=name)
    with db.transaction(), db.cursor() as cur:
        _reconcile_nodes(cur, name, node_rows())
        _reconcile_nodes(cur, name, node_rows())
    assert installed(dsn, live=name)


def test_installed_notices_a_nodes_table_without_primary_key(fake_live):
    """As 4 colunas estão certas (nome, tipo, NOT NULL) mas SEM PK em node_id: o installed() antigo
    passava (só via nomes/tipos), mas o ON CONFLICT (node_id) do install falharia. Agora deteta."""
    from ingest.live import _reconcile_nodes
    spool, dsn, name, db = fake_live
    db.execute(f"DROP TABLE {name}.nodes")
    db.execute(f"CREATE TABLE {name}.nodes (node_id TEXT NOT NULL, asset TEXT NOT NULL, "
               f"tag TEXT NOT NULL, kind TEXT NOT NULL)")       # sem PRIMARY KEY
    _insert_nodes(db, name, node_rows())
    assert not installed(dsn, live=name)                        # sem PK: detetado
    with db.transaction(), db.cursor() as cur:
        _reconcile_nodes(cur, name, node_rows())                # repara: recria com PK
    assert installed(dsn, live=name)


def test_installed_notices_a_composite_primary_key(fake_live):
    """PK composta (node_id, asset): contém node_id, mas o ON CONFLICT (node_id) do install falharia
    ('there is no unique or exclusion constraint matching the ON CONFLICT specification'). O installed()
    e o _reconcile_nodes exigem PK de UMA coluna, exatamente node_id."""
    from ingest.live import _reconcile_nodes
    spool, dsn, name, db = fake_live
    db.execute(f"DROP TABLE {name}.nodes")
    db.execute(f"CREATE TABLE {name}.nodes (node_id TEXT NOT NULL, asset TEXT NOT NULL, "
               f"tag TEXT NOT NULL, kind TEXT NOT NULL, PRIMARY KEY (node_id, asset))")  # PK composta
    _insert_nodes(db, name, node_rows())
    assert not installed(dsn, live=name)                        # PK composta: detetado
    with db.transaction(), db.cursor() as cur:
        _reconcile_nodes(cur, name, node_rows())                # repara: recria com PK simples
    assert installed(dsn, live=name)
    pk_cols = db.execute(
        "SELECT kcu.column_name FROM information_schema.key_column_usage kcu"
        " JOIN information_schema.table_constraints tc"
        "   ON tc.constraint_schema = kcu.constraint_schema AND tc.constraint_name = kcu.constraint_name"
        " WHERE tc.table_schema = %s AND tc.table_name = 'nodes' AND tc.constraint_type = 'PRIMARY KEY'",
        (name,)).fetchall()
    assert pk_cols == [("node_id",)]                             # PK reparada: só node_id


def test_installed_notices_a_nodes_table_with_an_extra_column(fake_live):
    """Uma coluna extra (5 no total): o installed() antigo passava (as 4 certas lá estão), mas o
    INSERT INTO ... VALUES (%) sem lista de colunas falharia ('INSERT has more expressions than target
    columns'). Agora deteta e o _reconcile_nodes recria."""
    from ingest.live import _reconcile_nodes
    spool, dsn, name, db = fake_live
    db.execute(f"DROP TABLE {name}.nodes")
    db.execute(f"CREATE TABLE {name}.nodes (node_id TEXT PRIMARY KEY, asset TEXT NOT NULL, "
               f"tag TEXT NOT NULL, kind TEXT NOT NULL, extra INT)")   # coluna extra
    _insert_nodes(db, name, node_rows())
    assert not installed(dsn, live=name)                        # coluna extra: detetado
    with db.transaction(), db.cursor() as cur:
        _reconcile_nodes(cur, name, node_rows())                # repara: recria sem a extra
    assert installed(dsn, live=name)
    cols = db.execute("SELECT COUNT(*) FROM information_schema.columns "
                      "WHERE table_schema = %s AND table_name = 'nodes'", (name,)).fetchone()[0]
    assert cols == 4


def test_installed_notices_duplicate_node_ids(fake_live):
    """Sem PK, node_id duplicado: o set() do installed() antigo colapsava os duplicados e podia passar.
    Agora a comparação é com listas ordenadas — a contagem denuncia os duplicados."""
    spool, dsn, name, db = fake_live
    db.execute(f"DROP TABLE {name}.nodes")
    db.execute(f"CREATE TABLE {name}.nodes (node_id TEXT, asset TEXT, tag TEXT, kind TEXT)")  # sem PK
    rows = node_rows()
    _insert_nodes(db, name, rows)
    _insert_nodes(db, name, [rows[0]])                          # duplica o primeiro nó
    assert db.execute(f"SELECT COUNT(*) FROM {name}.nodes").fetchone()[0] == len(rows) + 1
    assert not installed(dsn, live=name)                        # duplicado: detetado pela contagem


def test_ensure_repairs_a_nodes_table_without_pk_end_to_end(live):
    """De ponta a ponta COM Timescale (CI): sem PK, o vigia deteta e o install recria a tabela."""
    spool, dsn, name = live
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute(f"DROP TABLE {name}.nodes")
        db.execute(f"CREATE TABLE {name}.nodes (node_id TEXT NOT NULL, asset TEXT NOT NULL, "
                   f"tag TEXT NOT NULL, kind TEXT NOT NULL)")   # sem PK
        with db.cursor() as cur:
            cur.executemany(f"INSERT INTO {name}.nodes (node_id, asset, tag, kind) VALUES (%s,%s,%s,%s)",
                            node_rows())
    assert not installed(dsn, live=name)
    assert ensure(dsn, live=name)
    assert installed(dsn, live=name)


def test_ensure_repairs_a_nodes_table_with_extra_column_end_to_end(live):
    """De ponta a ponta COM Timescale (CI): coluna extra, o vigia deteta e o install recria."""
    spool, dsn, name = live
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute(f"ALTER TABLE {name}.nodes ADD COLUMN extra INT")
    assert not installed(dsn, live=name)
    assert ensure(dsn, live=name)
    assert installed(dsn, live=name)
    delete_jobs(dsn, name)
    spool.add([sample(1)])
    assert len(rows(dsn, name)) == 1


def test_ensure_repairs_a_wrong_schema_nodes_table_end_to_end(live):
    """De ponta a ponta COM Timescale (CI): o vigia (ensure) deteta a live.nodes com schema errado e o
    install() a recria — installed() volta a ser verdadeiro e as amostras voltam a entrar no live."""
    spool, dsn, name = live
    assert installed(dsn, live=name)
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute(f"DROP TABLE {name}.nodes")
        db.execute(f"CREATE TABLE {name}.nodes (id INT)")     # schema errado: o install antigo falhava aqui
    assert not installed(dsn, live=name)
    assert ensure(dsn, live=name)                             # o vigia repara
    assert installed(dsn, live=name)
    delete_jobs(dsn, name)
    spool.add([sample(1)])
    assert len(rows(dsn, name)) == 1                          # o trigger voltou a copiar


def test_ensure_repairs_a_partial_nodes_table_end_to_end(live):
    """De ponta a ponta COM Timescale (CI): a live.nodes só com alguns nós — o vigia deteta e o install
    converge o conteúdo com o nodes.yaml."""
    spool, dsn, name = live
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute(f"DELETE FROM {name}.nodes WHERE node_id <> 'ns=2;s=PUMP-01.outlet_pressure'")
    assert not installed(dsn, live=name)
    assert ensure(dsn, live=name)
    assert installed(dsn, live=name)
    delete_jobs(dsn, name)
    spool.add([sample(1), sample(2, node="ns=2;s=MOTOR-01.alarm", value="true")])
    assert len(rows(dsn, name)) == 2                          # os nós em falta voltaram a copiar


@pytest.fixture
def live_sem_timescale(dsn):
    """O trigger live_copy SEM Timescale: tabelas normais com os mesmos nomes e colunas (a função não usa nada do
    Timescale), para testar o corpo do trigger numa base de teste sem a extensão."""
    from ingest.live import _live_copy_sql
    with psycopg.connect(dsn, autocommit=True) as db:
        schema = db.execute("SELECT current_schema()").fetchone()[0]
    name = schema + "_live"
    spool = Spool(dsn)
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute(f"CREATE SCHEMA {name}")
        db.execute(f"CREATE TABLE {name}.nodes (node_id TEXT PRIMARY KEY, asset TEXT NOT NULL, tag TEXT NOT NULL, kind TEXT NOT NULL)")
        db.execute(f"CREATE TABLE {name}.health (id BOOLEAN PRIMARY KEY DEFAULT true CHECK (id), failures BIGINT NOT NULL DEFAULT 0, last_error TEXT, last_at TIMESTAMPTZ)")
        db.execute(f"INSERT INTO {name}.health DEFAULT VALUES")
        db.execute(f"""CREATE TABLE {name}.readings (time TIMESTAMPTZ NOT NULL, asset TEXT NOT NULL, tag TEXT NOT NULL,
                       value DOUBLE PRECISION, status BIGINT NOT NULL, ingest_time TIMESTAMPTZ NOT NULL, clock_skew BOOLEAN NOT NULL)""")
        db.execute(f"""INSERT INTO {name}.nodes VALUES
                       ('ns=2;s=PUMP-01.outlet_pressure', 'PUMP-01', 'outlet_pressure', 'number'),
                       ('ns=2;s=MOTOR-01.alarm', 'MOTOR-01', 'alarm', 'boolean')""")
        db.execute(_live_copy_sql(name))
    yield spool, dsn, name
    spool.close()
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute(f"DROP SCHEMA IF EXISTS {name} CASCADE")


def test_a_good_value_with_null_raw_value_is_counted_and_not_copied(live_sem_timescale):
    """G1-05: Good ⇒ raw_value não nulo. Antes entrava no live como value NULL com status Good, sem contador
    nenhum (parecia uma leitura má). Agora conta no health e não se copia — a amostra fica no spool."""
    spool, dsn, name = live_sem_timescale
    good_null = Event.build("ot-gateway", "ns=2;s=PUMP-01.outlet_pressure", None, 0, NOW, NOW + 100, NOW)
    assert spool.add([good_null]) == 1                          # no spool fica (a verdade é o spool e o bronze)
    assert rows(dsn, name) == []                                # no live não entra
    n, error = failures(dsn, name)
    assert n == 1 and "raw_value NULL" in error


def test_an_invalid_boolean_is_counted_and_not_copied(live_sem_timescale):
    """Um booleano que não é true/false ('"yes"', '1') caía no CASE sem ELSE e entrava como NULL silencioso."""
    spool, dsn, name = live_sem_timescale
    spool.add([sample(1, node="ns=2;s=MOTOR-01.alarm", value='"yes"'),
               sample(2, node="ns=2;s=MOTOR-01.alarm", value="true"),
               sample(3, node="ns=2;s=MOTOR-01.alarm", value="1")])
    got = {(r[1], r[2], r[3]) for r in rows(dsn, name)}
    assert got == {("alarm", 1.0, 0)}                           # só o booleano válido entra
    n, error = failures(dsn, name)
    assert n == 2 and "booleano" in error


def test_a_bad_reading_with_null_raw_value_still_enters_as_null(live_sem_timescale):
    """O NULL legítimo (leitura Bad) continua a entrar com value NULL e status Bad — só o Good/Uncertain com
    NULL é recusado. E uma leitura boa normal continua a entrar."""
    spool, dsn, name = live_sem_timescale
    spool.add([sample(1, status=0x80000000), sample(2)])
    got = rows(dsn, name)
    assert [(r[2], r[3]) for r in got] == [(None, 0x80000000), (5.002, 0)]
    assert failures(dsn, name)[0] == 0


def test_a_bad_reading_with_a_non_null_raw_value_is_counted_and_not_copied(live_sem_timescale):
    """G1-05 também no sentido Bad ⇒ raw_value nulo: o G1 rejeita um Bad com valor (g1.py: is_bad(status) !=
    (raw is None) ⇒ violação G1-05) e o schema live espera value NULL para Bad. Antes o trigger convertia e
    copiava na mesma — um gráfico com valor "bom" de uma leitura que o OPC UA disse ser má. Agora conta no
    health e não copia; o Uncertain com valor (válido no G1-05) e o Bad com NULL legítimo continuam a entrar."""
    spool, dsn, name = live_sem_timescale
    bad_with_value = Event.build("ot-gateway", "ns=2;s=PUMP-01.outlet_pressure", "5.001", 0x80000000,
                                 NOW, NOW + 100, NOW)
    uncertain_ok = Event.build("ot-gateway", "ns=2;s=PUMP-01.outlet_pressure", "5.002", 0x40000000,
                               NOW + 1, NOW + 101, NOW + 1)     # Uncertain (01) com valor: válido no G1-05
    bad_null = Event.build("ot-gateway", "ns=2;s=PUMP-01.outlet_pressure", None, 0x80000000,
                           NOW + 2, NOW + 102, NOW + 2)          # Bad com NULL legítimo
    assert spool.add([bad_with_value, uncertain_ok, bad_null]) == 3   # as três ficam no spool (a verdade)
    got = rows(dsn, name)
    assert [(r[2], r[3]) for r in got] == [(5.002, 0x40000000), (None, 0x80000000)]  # só as válidas entram
    n, error = failures(dsn, name)
    assert n == 1 and "G1-05" in error
