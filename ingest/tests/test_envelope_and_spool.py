import pytest
import yaml
from pathlib import Path

from helpers import NOW, SEC, sample
from ingest.bronze import load_nodes
from ingest.envelope import Event, from_us, make_batch_id, make_event_id, to_us
from ingest.spool import Spool

GATEWAY = Path(__file__).resolve().parents[2] / "ot" / "gateway" / "src" / "ot_gateway" / "devices.yaml"


def test_event_id_is_deterministic_and_ignores_receive_times():
    a = Event.build("ot-gateway", "ns=2;s=X", "5.07", 0, NOW, NOW + 5, NOW + 10)
    b = Event.build("ot-gateway", "ns=2;s=X", "5.07", 0, NOW, NOW + 999, NOW + 999)   # reentrega depois de reconectar
    c = Event.build("ot-gateway", "ns=2;s=X", "5.08", 0, NOW, NOW + 5, NOW + 10)
    assert a.event_id == b.event_id != c.event_id
    assert a.event_id == make_event_id("ot-gateway", "ns=2;s=X", NOW, 0, "5.07")


def test_microsecond_roundtrip_is_exact():
    moment = from_us(1794063600123456)
    assert to_us(moment) == 1794063600123456 and moment.microsecond == 123456


def test_batch_id_ignores_order():
    assert make_batch_id(["b", "a", "c"]) == make_batch_id(["c", "a", "b"])


def test_nodes_yaml_matches_the_gateway_config():
    kinds = {"analog": "double", "counter": "uint32", "state": "uint16", "clock": "datetime"}
    expected = {}
    for device in yaml.safe_load(GATEWAY.read_text())["devices"]:
        expected[f"ns=2;s={device['name']}.Connected"] = "boolean"
        for signal in device["signals"]:
            expected[f"ns=2;s={device['name']}.{signal['name']}"] = kinds[signal.get("kind", "analog")]
        if device.get("alarm_coil") is not None:
            expected[f"ns=2;s={device['name']}.alarm"] = "boolean"
    assert load_nodes() == expected


def test_spool_ignores_repeated_samples(dsn):
    spool = Spool(dsn)
    events = [sample(i) for i in range(5)]
    assert spool.add(events) == 5
    assert spool.add(events + [sample(99)]) == 1            # as 5 repetidas são ignoradas
    assert spool.counts()["events"] == 6


def test_batch_forms_when_full_or_when_the_oldest_waits_too_long(dsn):
    spool = Spool(dsn)
    spool.add([sample(i) for i in range(3)])
    just_arrived = NOW - 3600 * SEC + 10 * SEC                                          # a mais antiga espera há 10 s
    assert spool.assign_batch(max_rows=10, max_age_s=60, now_us=just_arrived) is None   # nem cheio nem velho
    assert spool.assign_batch(max_rows=10, max_age_s=60, now_us=NOW + 7200 * SEC) is not None   # esperou demais
    spool.add([sample(i) for i in range(10, 20)])
    batch = spool.assign_batch(max_rows=10, max_age_s=3600, now_us=NOW)
    assert batch is not None and batch.rows == 10                                         # encheu


def test_a_frozen_batch_never_regroups(dsn):
    spool = Spool(dsn)
    spool.add([sample(i) for i in range(4)])
    batch = spool.assign_batch(10, 0, NOW + 7200 * SEC)
    before = [e.event_id for e in spool.rows(batch.batch_id)]
    spool.add([sample(i) for i in range(100, 105)])            # chegam amostras novas depois
    assert [e.event_id for e in spool.rows(batch.batch_id)] == before
    assert make_batch_id(before) == batch.batch_id


def test_spool_survives_a_restart_and_two_processes_can_share_it(dsn):
    collector, writer = Spool(dsn), Spool(dsn)                 # dois processos, a mesma base de dados
    collector.add([sample(i) for i in range(6)])
    batch = writer.assign_batch(6, 0, NOW)
    collector.add([sample(50)])                                # o collector continua a escrever
    collector.close()
    writer.close()
    reopened = Spool(dsn)                                      # "reinício"
    assert [b.batch_id for b in reopened.unfinished()] == [batch.batch_id]
    assert reopened.counts()["events"] == 7 and reopened.counts()["unassigned"] == 1


def test_set_state_refuses_transitions_outside_the_terminal_model(dsn):
    """ADR-035: exported/rejected/quarantined são terminais — de lá não se volta a pending nem se troca de
    terminal; só repetir o mesmo estado é aceite (idempotente). Estado desconhecido também é recusado, e a
    recusa não muda nada."""
    spool = Spool(dsn)
    spool.add([sample(i) for i in range(9)])
    batches = [spool.assign_batch(3, 0, NOW + 7200 * SEC) for _ in range(3)]
    assert all(b is not None for b in batches)
    exported, rejected, quarantined = (b.batch_id for b in batches)
    spool.set_state(exported, "exported")
    spool.set_state(rejected, "rejected", "g1")
    spool.set_state(quarantined, "quarantined", "dados inválidos")
    for batch_id, terminal in ((exported, "exported"), (rejected, "rejected"), (quarantined, "quarantined")):
        spool.set_state(batch_id, terminal)               # repetir o mesmo estado: idempotente, não recusa
        for target in ("pending", "exported", "rejected", "quarantined"):
            if target == terminal:
                continue
            with pytest.raises(ValueError):
                spool.set_state(batch_id, target)
            assert spool.batch(batch_id).state == terminal       # a recusa não mudou nada
    with pytest.raises(ValueError):
        spool.set_state(exported, "bogus")
    # pending → pending e pending → terminal continuam permitidos
    spool.add([sample(100)])
    b = spool.assign_batch(1, 0, NOW + 7200 * SEC)
    spool.set_state(b.batch_id, "pending")
    spool.set_state(b.batch_id, "exported")
    assert spool.batch(b.batch_id).state == "exported"


def _detail(spool, batch_id):
    return spool.db.execute("SELECT detail FROM batches WHERE batch_id = %s", (batch_id,)).fetchone()[0]


def test_set_state_on_a_terminal_batch_preserves_the_detail_evidence(dsn):
    """O detail de um estado terminal é a evidência da autópsia (G1/quarentena). Antes, repetir o estado com
    detail=None fazia UPDATE e APAGAVA-a; com um detail diferente reescrevia-a. Agora: mesmo estado com o
    mesmo detail ou com detail=None é no-op (preserva); um detail novo e diferente é recusado."""
    spool = Spool(dsn)
    spool.add([sample(i) for i in range(3)])
    batch = spool.assign_batch(3, 0, NOW + 7200 * SEC)
    spool.set_state(batch.batch_id, "rejected", '["G1-03 nó desconhecido"]')
    assert _detail(spool, batch.batch_id) == '["G1-03 nó desconhecido"]'

    spool.set_state(batch.batch_id, "rejected")                        # detail=None: no-op, não apaga
    assert _detail(spool, batch.batch_id) == '["G1-03 nó desconhecido"]'
    spool.set_state(batch.batch_id, "rejected", '["G1-03 nó desconhecido"]')   # mesmo detail: no-op
    assert _detail(spool, batch.batch_id) == '["G1-03 nó desconhecido"]'

    with pytest.raises(ValueError, match="outro detail"):
        spool.set_state(batch.batch_id, "rejected", '["G1-05 outro erro"]')     # detail diferente: recusa
    assert spool.batch(batch.batch_id).state == "rejected"             # a recusa não mudou nada
    assert _detail(spool, batch.batch_id) == '["G1-03 nó desconhecido"]'

    # o mesmo vale para exported (detail NULL de origem) e quarantined
    spool.add([sample(10), sample(11)])
    b2 = spool.assign_batch(2, 0, NOW + 7200 * SEC)
    spool.set_state(b2.batch_id, "exported")
    spool.set_state(b2.batch_id, "exported")                           # detail=None sobre NULL: no-op
    assert _detail(spool, b2.batch_id) is None
    with pytest.raises(ValueError, match="outro detail"):
        spool.set_state(b2.batch_id, "exported", "notes tardias")       # NULL → texto: recusa


def test_set_state_to_rejected_or_quarantined_requires_detail(dsn):
    """A transição de pending para rejected/quarantined EXIGE detail não nulo e não vazio: sem evidência
    o lote ficaria terminal com detail NULL permanente e um retry posterior com evidência seria recusado.
    Testa o caso None-primeiro: deve falhar, manter pending e permitir depois a gravação com evidência.
    exported pode ter detail=None."""
    spool = Spool(dsn)
    spool.add([sample(i) for i in range(9)])
    b1 = spool.assign_batch(3, 0, NOW + 7200 * SEC)
    b2 = spool.assign_batch(3, 0, NOW + 7200 * SEC)
    b3 = spool.assign_batch(3, 0, NOW + 7200 * SEC)

    # None-primeiro em rejected: falha e mantém pending
    with pytest.raises(ValueError, match="detail"):
        spool.set_state(b1.batch_id, "rejected")
    assert spool.batch(b1.batch_id).state == "pending"           # ficou pending, não terminal
    assert _detail(spool, b1.batch_id) is None
    # detail vazio também falha
    with pytest.raises(ValueError, match="detail"):
        spool.set_state(b1.batch_id, "rejected", "")
    assert spool.batch(b1.batch_id).state == "pending"
    # depois a gravação com evidência é aceite
    spool.set_state(b1.batch_id, "rejected", '["G1-03 nó desconhecido"]')
    assert spool.batch(b1.batch_id).state == "rejected"
    assert _detail(spool, b1.batch_id) == '["G1-03 nó desconhecido"]'

    # quarantined também exige detail
    with pytest.raises(ValueError, match="detail"):
        spool.set_state(b2.batch_id, "quarantined")
    assert spool.batch(b2.batch_id).state == "pending"
    spool.set_state(b2.batch_id, "quarantined", "dados inválidos")
    assert spool.batch(b2.batch_id).state == "quarantined"
    assert _detail(spool, b2.batch_id) == "dados inválidos"

    # exported PODE ter detail=None
    spool.set_state(b3.batch_id, "exported")
    assert spool.batch(b3.batch_id).state == "exported"
    assert _detail(spool, b3.batch_id) is None


def test_concurrent_terminal_transitions_keep_the_detail(dsn):
    """Duas ligações (o writer e uma réplica, p. ex.) a terminar o mesmo lote ao mesmo tempo: o
    SELECT … FOR UPDATE serializa-as. A evidência sobrevive sempre:
    - se a chamada COM evidência ganhar a corrida, a chamada com None vê o estado terminal e é no-op;
    - se a chamada com None tentar primeiro (pending→rejected), falha (a transição exige detail),
      faz rollback, o lote fica pending e a chamada com evidência grava depois."""
    import threading

    setup = Spool(dsn)
    setup.add([sample(i) for i in range(3)])
    batch = setup.assign_batch(3, 0, NOW + 7200 * SEC)
    setup.close()
    barrier = threading.Barrier(3)
    errors = []

    def finish(detail):
        spool = Spool(dsn)                     # cada thread com a sua ligação
        try:
            barrier.wait()
            spool.set_state(batch.batch_id, "rejected", detail)
        except ValueError as e:
            errors.append(e)
        finally:
            spool.close()

    # A writes the evidence; B tries with detail=None (which must fail from pending, or no-op if terminal).
    ta = threading.Thread(target=finish, args=('["G1-03 nó desconhecido"]',))
    tb = threading.Thread(target=finish, args=(None,))
    ta.start(), tb.start()
    barrier.wait()
    ta.join(10), tb.join(10)
    assert not ta.is_alive() and not tb.is_alive()
    check = Spool(dsn)
    assert check.batch(batch.batch_id).state == "rejected"
    detail = _detail(check, batch.batch_id)
    # A evidência sobrevive SEMPRE: None-primeiro falha e faz rollback; evidência-primeiro faz do None no-op.
    assert detail == '["G1-03 nó desconhecido"]'
    # B pode ter falhado (tentou None a partir de pending) ou sido no-op (A ganhou a corrida).
    # Em ambos os casos o erro, se existir, é o da exigência de detail — nunca uma corrupção silenciosa.
    if errors:
        assert all("detail" in str(e) for e in errors)
    check.close()
