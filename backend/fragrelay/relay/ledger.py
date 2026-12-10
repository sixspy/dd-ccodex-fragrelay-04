"""Same-source ledger for duplicate-feed integrity.

The "fake green" of duplicate double counting is split across three
faces that must all agree for one session:

1. 回执 — accepted fragment receipts vs. rejected second-feed receipts
2. 正式区笔数 — rows in formal_messages for the session
3. 位图占格 — occupied cells in completeness_bitmaps

Any face that disagrees with the others leaves the session fake-green.
"""

from __future__ import annotations

import sqlite3
from typing import Any

from backend.fragrelay import db


def _popcount(mask: bytes) -> int:
    return sum(bin(byte).count("1") for byte in mask)


def session_ledger(conn: sqlite3.Connection, session_id: int) -> dict[str, Any]:
    session = db.fetch_one(conn, "SELECT * FROM burst_sessions WHERE id=?", (session_id,))
    if not session:
        return {"found": False}

    frag = db.fetch_one(
        conn,
        """
        SELECT COUNT(*) AS rows, COUNT(DISTINCT seq_no) AS distinct_seqs
        FROM fragment_ingress WHERE session_id=?
        """,
        (session_id,),
    )
    accepted = db.fetch_one(
        conn,
        "SELECT COUNT(*) AS c FROM reassembly_journal WHERE session_id=? AND event_code='fragment_accepted'",
        (session_id,),
    )
    rejected = db.fetch_one(
        conn,
        "SELECT COUNT(*) AS c FROM reassembly_journal WHERE session_id=? AND event_code='duplicate_rejected'",
        (session_id,),
    )
    bm = db.fetch_one(conn, "SELECT * FROM completeness_bitmaps WHERE session_id=?", (session_id,))
    formal = db.fetch_one(
        conn,
        "SELECT COUNT(*) AS c, COUNT(DISTINCT message_uid) AS uids FROM formal_messages WHERE session_id=?",
        (session_id,),
    )
    promoted_events = db.fetch_one(
        conn,
        "SELECT COUNT(*) AS c FROM reassembly_journal WHERE session_id=? AND event_code='promoted_formal'",
        (session_id,),
    )

    mask = bytes(bm["received_mask"]) if bm else b""
    slots = int(bm["received_count"]) if bm else 0
    occupied = _popcount(mask) if mask else 0

    faces = {
        "receipt_accepted": int(accepted["c"]) if accepted else 0,
        "receipt_rejected_second_feed": int(rejected["c"]) if rejected else 0,
        "fragment_rows": int(frag["rows"]) if frag else 0,
        "distinct_seqs": int(frag["distinct_seqs"]) if frag else 0,
        "formal_rows": int(formal["c"]) if formal else 0,
        "promotion_events": int(promoted_events["c"]) if promoted_events else 0,
        "bitmap_slots": slots,
        "bitmap_occupied_bits": occupied,
        "bitmap_total": int(bm["total_fragments"]) if bm else int(session["total_fragments"]),
        "bitmap_claimed_complete": bool(bm["claimed_complete"]) if bm else False,
        "session_state": session["state"],
    }

    mismatches: list[str] = []
    if faces["receipt_accepted"] != faces["fragment_rows"]:
        mismatches.append(
            f"回执 {faces['receipt_accepted']} ≠ 收片账 {faces['fragment_rows']}"
        )
    if faces["fragment_rows"] != faces["distinct_seqs"]:
        mismatches.append(
            f"收片账 {faces['fragment_rows']} ≠ 去重序号 {faces['distinct_seqs']}"
        )
    if faces["bitmap_slots"] != faces["distinct_seqs"]:
        mismatches.append(
            f"位图占格 {faces['bitmap_slots']} ≠ 已收序号 {faces['distinct_seqs']}"
        )
    if faces["bitmap_slots"] != faces["bitmap_occupied_bits"]:
        mismatches.append(
            f"位图占格 {faces['bitmap_slots']} ≠ 掩码实占 {faces['bitmap_occupied_bits']}"
        )
    if faces["formal_rows"] > 1 or faces["promotion_events"] > 1:
        mismatches.append(
            f"正式区笔数 {faces['formal_rows']} / 升册事件 {faces['promotion_events']} 超过一笔"
        )

    expected_formal = 1 if faces["session_state"] == "promoted" else 0
    if faces["formal_rows"] != expected_formal:
        mismatches.append(
            f"正式区笔数 {faces['formal_rows']} ≠ 会话状态 {faces['session_state']} 应有的 {expected_formal}"
        )
    if faces["promotion_events"] != faces["formal_rows"]:
        mismatches.append(
            f"升册事件 {faces['promotion_events']} ≠ 正式区笔数 {faces['formal_rows']}"
        )

    consistent = not mismatches
    return {
        "found": True,
        "session_id": session_id,
        "session_key": session["session_key"],
        "faces": faces,
        "consistent": consistent,
        "verdict": "same_source_green" if consistent else "fake_green",
        "mismatches": mismatches,
        "single_slot_per_seq": faces["bitmap_slots"] == faces["distinct_seqs"],
    }


def ledger_by_session_key(session_key: str) -> dict[str, Any]:
    with db.transaction() as conn:
        sess = db.fetch_one(conn, "SELECT * FROM burst_sessions WHERE session_key=?", (session_key,))
        if not sess:
            return {"found": False}
        return session_ledger(conn, int(sess["id"]))


def ledger_board(limit: int = 20) -> list[dict[str, Any]]:
    with db.transaction() as conn:
        rows = db.fetch_all(
            conn,
            "SELECT id FROM burst_sessions ORDER BY id DESC LIMIT ?",
            (limit,),
        )
        return [session_ledger(conn, int(row["id"])) for row in rows]
