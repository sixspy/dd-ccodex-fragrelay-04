"""Cut 04 regression suite — duplicate feeds must never double-write.

Policy locked (甲): the second feed of an already-received seq is rejected;
formal registry gains at most one row per message, and a seq occupies
exactly one bitmap cell no matter how many times it is fed.
"""

import base64
import hashlib
import threading

import pytest
from fastapi.testclient import TestClient

from backend.fragrelay import db
from backend.fragrelay.app import app
from backend.fragrelay.burst import fragment
from backend.fragrelay.relay import ledger
from backend.fragrelay.seed import bootstrap_database


@pytest.fixture()
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("FRAGRELAY_DB", str(tmp_path / "cut04.sqlite"))
    db.reset_database_for_tests()
    bootstrap_database()
    return TestClient(app)


@pytest.fixture()
def token(client):
    return client.post("/api/auth/login", json={"username": "mesh01", "password": "mesh01"}).json()["token"]


@pytest.fixture()
def headers(token):
    return {"Authorization": f"Bearer {token}"}


def _packet(session_key, seq, total, text, gateway="GW-NORTH-01", version="mesh-burst-v3"):
    payload = base64.b64encode(text.encode()).decode()
    digest = hashlib.sha256((str(seq).encode() + text.encode())).hexdigest()
    return {
        "session_key": session_key,
        "seq_no": seq,
        "total": total,
        "payload_b64": payload,
        "checksum_hex": digest,
        "gateway_code": gateway,
        "version_tag": version,
    }


def _formals(client, headers, uid):
    return [m for m in client.get("/api/formal/messages", headers=headers).json() if m["message_uid"] == uid]


def _faces(session_key):
    return ledger.ledger_by_session_key(session_key)["faces"]


def test_second_feed_rejected_and_formal_net_one(client, headers):
    key = "MSG-CUT04-FORMAL"
    total = 3
    for seq, text in [(0, "甲"), (1, "乙")]:
        res = client.post("/api/burst/ingest", json=_packet(key, seq, total, text), headers=headers)
        assert res.json()["status"] == "accepted"

    before_formal = len(_formals(client, headers, key))
    before_slots = _faces(key)["bitmap_slots"]

    dup = client.post("/api/burst/ingest", json=_packet(key, 0, total, "甲"), headers=headers).json()
    assert dup["status"] == "duplicate"
    assert dup["accepted"] is False
    assert dup["fragment_id"] is None
    assert dup["promoted"] is None

    assert len(_formals(client, headers, key)) == before_formal == 0
    assert _faces(key)["bitmap_slots"] == before_slots == 2

    last = client.post("/api/burst/ingest", json=_packet(key, 2, total, "丙"), headers=headers).json()
    assert last["status"] == "accepted"
    assert last["promoted"] is not None

    # Re-feed after promotion: still no new formal row, no new slot.
    dup2 = client.post("/api/burst/ingest", json=_packet(key, 1, total, "乙"), headers=headers).json()
    assert dup2["status"] == "duplicate"
    assert len(_formals(client, headers, key)) == 1
    assert _faces(key)["bitmap_slots"] == 3
    assert _faces(key)["promotion_events"] == 1


def test_bitmap_slot_counts_once_per_seq(client, headers):
    key = "MSG-CUT04-SLOT"
    total = 1
    for _ in range(5):
        client.post("/api/burst/ingest", json=_packet(key, 0, total, "独片"), headers=headers)
    faces = _faces(key)
    assert faces["fragment_rows"] == 1
    assert faces["distinct_seqs"] == 1
    assert faces["bitmap_slots"] == 1
    assert faces["bitmap_occupied_bits"] == 1
    assert faces["receipt_accepted"] == 1
    assert faces["receipt_rejected_second_feed"] == 4


def test_ledger_same_source_consistent(client, headers):
    key = "MSG-CUT04-LEDGER"
    for seq, text in [(0, "北"), (1, "风")]:
        client.post("/api/burst/ingest", json=_packet(key, seq, 2, text), headers=headers)
    row = client.get(f"/api/ledger/{key}", headers=headers).json()
    assert row["found"] is True
    assert row["consistent"] is True
    assert row["verdict"] == "same_source_green"
    assert row["faces"]["formal_rows"] == 1
    assert row["faces"]["bitmap_slots"] == 2
    assert row["faces"]["receipt_accepted"] == 2


def test_cut04_endpoint_reports_passed(client, headers):
    key = "MSG-CUT04-ENDPOINT"
    for seq, text in [(0, "早"), (1, "晚")]:
        client.post("/api/burst/ingest", json=_packet(key, seq, 3, text), headers=headers)
    res = client.post("/api/cuts/cut04", json={"session_key": key, "seq_no": 0}, headers=headers).json()
    assert res["status"] == "passed"
    assert res["second_feed"]["status"] == "duplicate"
    assert res["formal_delta"] == 0
    assert res["bitmap_slot_delta"] == 0
    assert res["after"]["consistent"] is True


def test_concurrent_same_seq_single_formal_write(fresh_db):
    """Two gateway workpaths racing on the same seq must net one write."""
    key = "MSG-CUT04-CONC"
    # 1-frag session: the first accepted write promotes immediately, so a
    # racing second write would produce a second formal row / slot.
    barrier = threading.Barrier(8)
    results = []

    def worker():
        barrier.wait()
        try:
            results.append(fragment.burst_feed_from_json(_packet(key, 0, 1, "争用片")))
        except Exception as exc:  # noqa: BLE001 - surfaced as test failure
            results.append({"error": repr(exc)})

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not any("error" in r for r in results), results
    accepted = [r for r in results if r.get("status") == "accepted"]
    rejected = [r for r in results if r.get("status") == "duplicate"]
    assert len(accepted) == 1 or len(rejected) == len(results) == 1
    assert len(accepted) + len(rejected) == len(results)

    faces = _faces(key)
    assert faces["fragment_rows"] == 1
    assert faces["distinct_seqs"] == 1
    assert faces["bitmap_slots"] == 1
    assert faces["bitmap_occupied_bits"] == 1
    assert faces["formal_rows"] == 1
    assert ledger.ledger_by_session_key(key)["consistent"] is True


def test_dual_gateway_repeat_never_doubles_formal(client, headers):
    """A second gateway re-feeding the same seq must not add a formal write."""
    key = "MSG-CUT04-DUAL"
    first = client.post(
        "/api/burst/ingest", json=_packet(key, 0, 1, "双口"), headers=headers
    ).json()
    assert first["status"] == "accepted"
    assert first["promoted"] is not None

    rival = client.post(
        "/api/burst/ingest",
        json=_packet(key, 0, 1, "双口", gateway="GW-RIVER-02"),
        headers=headers,
    )
    # Session is bound to the opening gateway; the rival feed is refused
    # before any write, so the formal registry still holds one row.
    assert rival.status_code == 400
    assert len(_formals(client, headers, key)) == 1
    faces = _faces(key)
    assert faces["formal_rows"] == 1
    assert faces["bitmap_slots"] == 1
    assert ledger.ledger_by_session_key(key)["consistent"] is True


def test_mismatch_detected_as_fake_green(fresh_db):
    """A hand-injected second formal row must flip the ledger to fake_green."""
    key = "MSG-CUT04-FAKE"
    fragment.burst_feed_from_json(_packet(key, 0, 1, "绿"))
    with db.transaction() as conn:
        sess = db.fetch_one(conn, "SELECT * FROM burst_sessions WHERE session_key=?", (key,))
        db.execute(
            conn,
            """
            INSERT INTO formal_messages(message_uid, session_id, gateway_id, version_tag,
                                        body_text, body_bytes, checksum_hex)
            SELECT message_uid || '-DUP', session_id, gateway_id, version_tag,
                   body_text, body_bytes, checksum_hex
            FROM formal_messages WHERE session_id=?
            """,
            (int(sess["id"]),),
        )
    row = ledger.ledger_by_session_key(key)
    assert row["consistent"] is False
    assert row["verdict"] == "fake_green"
    assert any("超过一笔" in m for m in row["mismatches"])
