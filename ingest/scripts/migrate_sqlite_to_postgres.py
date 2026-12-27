"""Migração ÚNICA do spool SQLite antigo para o PostgreSQL (descartável depois de usada).
Corre com o volume antigo montado em /data. Recusa-se a correr se o Postgres já tiver dados.
Copia as amostras (com o lote a que pertencem) e os lotes: sem isto, o collector novo reescrevia
valores já exportados e o bronze ficava com duplicados."""
import os
import sqlite3
import sys

from ingest.spool import Spool, TERMINAL


def migrate(old_path: str, dsn: str) -> None:
    old = sqlite3.connect(f"file:{old_path}?mode=ro", uri=True)
    spool = Spool(dsn)

    with spool._tx() as cur:
        cur.execute("SELECT (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM batches)")
        if cur.fetchone() != (0, 0):
            sys.exit("o Postgres já tem dados: não migro por cima")

    events = old.execute("SELECT event_id, source, opcua_node_id, raw_value, opcua_status_code, source_ts, server_ts, ingest_ts, batch_id "
                         "FROM events ORDER BY seq").fetchall()
    batches = old.execute("SELECT batch_id, state, rows, detail FROM batches ORDER BY created_us").fetchall()
    # Só os estados terminais do spool novo (exported, rejected, quarantined — o TERMINAL do spool) se mantêm;
    # qualquer estado intermédios antigo volta a pending. Sem o `quarantined` aqui, um lote em quarentena era
    # reescrito como pending e o writer voltava a processá-lo (e a exportar dados já quarentenados).
    final = set(TERMINAL)
    batches = [(b, s if s in final else "pending", r, d) for b, s, r, d in batches]    # estados intermédios antigos = pendente

    with spool._tx() as cur:
        cur.executemany("INSERT INTO events (event_id, source, opcua_node_id, raw_value, opcua_status_code, source_ts, server_ts, "
                        "ingest_ts, batch_id) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)", events)
        cur.executemany("INSERT INTO batches (batch_id, state, rows, detail) VALUES (%s,%s,%s,%s)", batches)

    with spool._tx() as cur:
        cur.execute("SELECT COUNT(*) FROM events"); n_events = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM batches"); n_batches = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM events WHERE batch_id IS NULL"); unassigned = cur.fetchone()[0]
    print(f"antigo: {len(events)} amostras, {len(batches)} lotes | novo: {n_events} amostras, {n_batches} lotes, {unassigned} por atribuir")
    assert (n_events, n_batches) == (len(events), len(batches)), "as contagens não batem"
    print("MIGRAÇÃO OK")


if __name__ == "__main__":
    migrate("/data/spool.db", os.environ["DATABASE_URL"])
