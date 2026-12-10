"""Cut 04: 重复片双计禁双写正式区.

Locked policy (甲): when the same seq arrives a second time, the formal
registry may net-increase at most once and the second feed must be
rejected. This cut drives the real mainline ingest path — it never
reimplements the guard — and reports the same-source ledger afterwards.
"""

from __future__ import annotations

from typing import Any

from backend.fragrelay import db
from backend.fragrelay.burst import fragment
from backend.fragrelay.relay import ledger


def _load_packet(session_key: str, seq_no: int) -> dict[str, Any]:
    with db.transaction() as conn:
        sess = db.fetch_one(conn, "SELECT * FROM burst_sessions WHERE session_key=?", (session_key,))
        if not sess:
            raise ValueError(f"会话不存在 {session_key}")
        gw = db.fetch_one(conn, "SELECT gateway_code FROM mesh_gateways WHERE id=?", (int(sess["gateway_id"]),))
        frag = db.fetch_one(
            conn,
            "SELECT * FROM fragment_ingress WHERE session_id=? AND seq_no=?",
            (int(sess["id"]), seq_no),
        )
        if not frag:
            raise ValueError(f"会话 {session_key} 内没有序号 {seq_no} 的已收片")
        return {
            "session_key": session_key,
            "seq_no": seq_no,
            "total": int(sess["total_fragments"]),
            "payload_b64": frag["payload_b64"],
            "checksum_hex": frag["checksum_hex"],
            "gateway_code": gw["gateway_code"] if gw else "",
            "version_tag": sess["version_tag"],
        }


def _snapshot_faces(session_key: str) -> dict[str, Any]:
    return ledger.ledger_by_session_key(session_key)


def handle(payload: dict[str, Any]) -> dict[str, Any]:
    session_key = str(payload.get("session_key") or "")
    if not session_key:
        return {
            "status": "pending",
            "cut": "cut04_duplicate_double_count",
            "note": "需提供 session_key 与 seq_no，再投已收片以核验第二口拒写",
            "received": payload,
        }

    seq_no = int(payload.get("seq_no", 0))
    before = _snapshot_faces(session_key)
    body = _load_packet(session_key, seq_no)
    if payload.get("gateway_code"):
        body["gateway_code"] = str(payload["gateway_code"])

    try:
        result = fragment.burst_feed_from_json(body)
    except ValueError as exc:
        return {
            "status": "error",
            "cut": "cut04_duplicate_double_count",
            "detail": str(exc),
            "received": payload,
        }

    after = _snapshot_faces(session_key)
    b_faces, a_faces = before.get("faces", {}), after.get("faces", {})
    formal_delta = a_faces.get("formal_rows", 0) - b_faces.get("formal_rows", 0)
    slot_delta = a_faces.get("bitmap_slots", 0) - b_faces.get("bitmap_slots", 0)
    passed = (
        result.get("status") == "duplicate"
        and result.get("accepted") is False
        and formal_delta == 0
        and slot_delta == 0
        and after.get("consistent") is True
    )
    return {
        "status": "passed" if passed else "failed",
        "cut": "cut04_duplicate_double_count",
        "policy": "甲：第二口拒写，正式区最多净增一次",
        "second_feed": result,
        "before": before,
        "after": after,
        "formal_delta": formal_delta,
        "bitmap_slot_delta": slot_delta,
        "received": payload,
    }
