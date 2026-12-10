"""定位压测延迟：分离 SQLite 锁竞争与 HTTP 层开销。"""

from __future__ import annotations

import base64
import hashlib
import os
import statistics
import sys
import tempfile
import threading
import time

os.environ["FRAGRELAY_DB"] = os.path.join(tempfile.mkdtemp(prefix="fragbench_"), "bench.sqlite")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend.fragrelay import db  # noqa: E402
from backend.fragrelay.burst import fragment  # noqa: E402
from backend.fragrelay.seed import bootstrap_database  # noqa: E402


def body(session: str, seq: int, total: int = 3) -> dict:
    raw = f"bench-{session}-{seq}".encode()
    h = hashlib.sha256()
    h.update(str(seq).encode())
    h.update(raw)
    return {
        "session_key": session, "seq_no": seq, "total": total,
        "payload_b64": base64.b64encode(raw).decode(), "checksum_hex": h.hexdigest(),
        "gateway_code": "GW-NORTH-01", "version_tag": "mesh-burst-v3",
    }


def run(n: int, workers: int, label: str) -> None:
    lat: list[float] = []
    errs: list[str] = []
    lock = threading.Lock()

    def one(i: int) -> None:
        start = time.perf_counter()
        try:
            fragment.burst_feed_from_json(body(f"BENCH-{label}-{i // 3}", i % 3))
            el = (time.perf_counter() - start) * 1000
            with lock:
                lat.append(el)
        except Exception as exc:  # noqa: BLE001
            with lock:
                errs.append(f"{exc.__class__.__name__}: {exc}")

    threads = []
    for w in range(workers):
        chunk = list(range(n))[w::workers]
        threads.append(threading.Thread(target=lambda c=chunk: [one(i) for i in c]))
    t0 = time.perf_counter()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    wall = time.perf_counter() - t0
    lat.sort()
    p50 = lat[len(lat) // 2] if lat else 0
    p95 = lat[int(len(lat) * 0.95)] if lat else 0
    p99 = lat[int(len(lat) * 0.99)] if lat else 0
    print(f"[{label}] workers={workers} n={n} wall={wall:.2f}s p50={p50:.1f}ms p95={p95:.1f}ms p99={p99:.1f}ms "
          f"max={lat[-1] if lat else 0:.1f}ms errs={len(errs)}")
    for e in errs[:5]:
        print(f"    err: {e}")


def main() -> None:
    bootstrap_database()
    run(300, 1, "单线程")
    run(300, 8, "8线程")
    run(300, 24, "24线程")


if __name__ == "__main__":
    main()
