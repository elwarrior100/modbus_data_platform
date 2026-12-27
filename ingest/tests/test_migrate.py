"""A migração única SQLite → Postgres (ingest/scripts/migrate_sqlite_to_postgres.py): os estados terminais
do spool novo — exported, rejected E quarantined — têm de sobreviver à migração; caso contrário um lote
quarentenado voltava a pending e o writer reprocessava-o (ADR-035)."""
import importlib.util
import sqlite3
from pathlib import Path

import pytest

from ingest.spool import Spool

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "migrate_sqlite_to_postgres.py"


def load_migrate():
    spec = importlib.util.spec_from_file_location("migrate_sqlite_to_postgres", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.migrate


def old_spool(path: Path, batches: list[tuple[str, str]]) -> None:
    """O spool SQLite antigo, com o esquema que a migração lê (seq nos events, created_us nos batches)."""
    con = sqlite3.connect(path)
    con.execute("""CREATE TABLE events (seq INTEGER PRIMARY KEY, event_id TEXT, source TEXT, opcua_node_id TEXT,
                   raw_value TEXT, opcua_status_code INTEGER, source_ts INTEGER, server_ts INTEGER,
                   ingest_ts INTEGER, batch_id TEXT)""")
    con.execute("CREATE TABLE batches (created_us INTEGER, batch_id TEXT, state TEXT, rows INTEGER, detail TEXT)")
    for i, (batch_id, state) in enumerate(batches):
        con.execute("INSERT INTO batches VALUES (?, ?, ?, ?, ?)", (i, batch_id, state, 1, None))
        con.execute("INSERT INTO events VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (i, f"ev-{batch_id}", "ot-gateway", "ns=2;s=PUMP-01.power_kw", "5.0", 0, 1, 2, 3, batch_id))
    con.commit()
    con.close()


def test_terminal_states_survive_the_migration_and_quarantine_is_not_reprocessed(dsn, tmp_path):
    migrate = load_migrate()
    old = tmp_path / "spool.db"
    old_spool(old, [("b-exported", "exported"), ("b-rejected", "rejected"), ("b-quarantined", "quarantined"),
                    ("b-writing", "writing"), ("b-pending", "pending")])

    migrate(str(old), dsn)

    spool = Spool(dsn)
    states = {b.batch_id: b.state for b in
              (spool.batch(b) for b in ("b-exported", "b-rejected", "b-quarantined", "b-writing", "b-pending"))}
    assert states == {"b-exported": "exported", "b-rejected": "rejected", "b-quarantined": "quarantined",
                      "b-writing": "pending", "b-pending": "pending"}
    # a quarentena é terminal: o writer (que retoma spool.unfinished()) nunca volta a tocá-la
    assert {b.batch_id for b in spool.unfinished()} == {"b-writing", "b-pending"}
    assert spool.counts()["events"] == 5                       # as amostras foram todas copiadas, com o lote
    assert spool.counts()["unassigned"] == 0


def test_the_migration_refuses_to_run_over_existing_data(dsn, tmp_path):
    migrate = load_migrate()
    old = tmp_path / "spool.db"
    old_spool(old, [("b-quarantined", "quarantined")])
    spool = Spool(dsn)
    spool.add([])                                              # o spool novo já existe…
    with spool._tx() as cur:
        cur.execute("INSERT INTO batches (batch_id, state, rows) VALUES ('b-existente', 'exported', 1)")
    with pytest.raises(SystemExit):
        migrate(str(old), dsn)
    assert spool.batch("b-quarantined") is None                # …e nada foi copiado por cima
