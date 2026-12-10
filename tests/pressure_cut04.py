"""Standalone zero-failure pressure harness for cut 04.

Starts a real uvicorn instance on a throwaway SQLite file, then runs
concurrent duplicate-feed rounds across many worker threads and asserts
the same-source invariants after every round.

Usage:
    python -m tests.pressure_cut04
    ROUNDS=200 python -m tests.pressure_cut04
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import random
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
WORKERS = int(os.environ.get("WORKERS", "8"))
ROUNDS = int(os.environ.get("ROUNDS", "40"))
PORT = int(os.environ.get("PORT", "15094"))


def _packet(key: str, seq: int, total: int, text: str, gateway: str = "GW-NORTH-01") -> dict:
    payload = base64.b64encode(text.encode()).decode()
    digest = hashlib.sha256((str(seq).encode() + text.encode())).hexdigest()
    return {
        "session_key": key,
        "seq_no": seq,
        "total": total,
        "payload_b64": payload,
        "checksum_hex": digest,
        "gateway_code": gateway,
        "version_tag": "mesh-burst-v3",
    }


def run() -> int:
    tmp = tempfile.mkdtemp(prefix="cut04-stress-")
    db_file = os.path.join(tmp, "stress.sqlite")
    env = {**os.environ, "FRAGRELAY_DB": db_file}
    sys.path.insert(0, str(ROOT))

    from backend.fragrelay import db  # noqa: PLC0415 - needs env set first
    from backend.fragrelay.seed import bootstrap_database  # noqa: PLC0415

    db.init_schema()
    bootstrap_database()

    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "backend.fragrelay.app:app",
         "--host", "127.0.0.1", "--port", str(PORT)],
        cwd=str(ROOT), env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    base = f"http://127.0.0.1:{PORT}"
    failures: list = []
    requests_sent = 0
    try:
        for _ in range(100):
            try:
                httpx.get(base + "/api/health", timeout=0.5)
                break
            except Exception:  # noqa: BLE001 - service not up yet
                time.sleep(0.2)
        token = httpx.post(base + "/api/auth/login",
                           json={"username": "mesh01", "password": "mesh01"}).json()["token"]
        headers = {"Authorization": f"Bearer {token}"}

        started = time.time()
        for rnd in range(ROUNDS):
            key = f"MSG-STRESS-{rnd}"
            total = random.choice([1, 2, 3])
            seed = httpx.post(base + "/api/burst/ingest",
                              json=_packet(key, 0, total, "种子"), headers=headers, timeout=15)
            requests_sent += 1
            if seed.status_code != 200 or seed.json().get("status") != "accepted":
                failures.append((rnd, "seed", seed.status_code, seed.text[:120]))

            barrier = threading.Barrier(WORKERS)
            outcomes: list = []

            def worker(idx: int) -> None:
                barrier.wait()
                seq = random.choice([x for x in (0, 0, 0, 1, 2) if x < total])
                try:
                    res = httpx.post(base + "/api/burst/ingest",
                                     json=_packet(key, seq, total, f"重投{idx}"),
                                     headers=headers, timeout=20)
                    body = res.json()
                    outcomes.append((res.status_code, body.get("status"), body.get("accepted")))
                except Exception as exc:  # noqa: BLE001
                    outcomes.append(("EXC", repr(exc), None))

            threads = [threading.Thread(target=worker, args=(i,)) for i in range(WORKERS)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            requests_sent += WORKERS

            for code, status, accepted in outcomes:
                if code != 200:
                    failures.append((rnd, "feed", code, status))
                if status not in ("accepted", "duplicate"):
                    failures.append((rnd, "status", status, accepted))
                if status == "duplicate" and accepted is not False:
                    failures.append((rnd, "dup-accepted-flag", accepted))

            led = httpx.get(base + f"/api/ledger/{key}", headers=headers, timeout=15).json()
            faces = led.get("faces", {})
            if not led.get("consistent"):
                failures.append((rnd, "ledger-inconsistent", led.get("mismatches")))
            for face, other in [
                ("fragment_rows", "distinct_seqs"),
                ("bitmap_slots", "distinct_seqs"),
                ("bitmap_slots", "bitmap_occupied_bits"),
            ]:
                if faces.get(face) != faces.get(other):
                    failures.append((rnd, f"{face}!={other}", faces))
            if faces.get("formal_rows", 0) > 1:
                failures.append((rnd, "formal>1", faces))
            if faces.get("promotion_events", 0) > 1:
                failures.append((rnd, "promotion>1", faces))

        summary = {
            "rounds": ROUNDS,
            "workers": WORKERS,
            "requests": requests_sent,
            "failures": len(failures),
            "seconds": round(time.time() - started, 1),
            "sample": failures[:5],
        }
        print(json.dumps(summary, ensure_ascii=False))
        print("RESULT:", "ZERO_FAILURES" if not failures else "HAS_FAILURES")
        return 0 if not failures else 1
    finally:
        proc.terminate()
        proc.wait(timeout=5)


if __name__ == "__main__":
    raise SystemExit(run())
