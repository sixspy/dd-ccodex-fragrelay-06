"""fragrelay-06 第二轴：压测 —— 内存尖峰与延迟压预算内，进程不崩。

负载模型：
  A. 主写路径（窗内齐套升册）：300 会话 × 3 片 = 900 请求，24 并发（线程客户端）
  B. 超时残片转冷库（窗真实过期后）：1200 请求，24 并发（线程客户端）
  C. 争用（窗关后 64 路同时补同一片）：curl 真并行（规避 Python 客户端 GIL 对测量的污染；
     本机实测同负载下 Python 线程/asyncio 客户端自耗 300~500ms，curl 为服务端真实水位）

预算（未达标视为未完成）：
  A/B 阶段（持续主负载）：p95 ≤ 500ms，p99 ≤ 1000ms，max ≤ 3000ms
  C 阶段（64 路同会话写争用尖峰）：p95 ≤ 1000ms，p99 ≤ 1500ms，max ≤ 3000ms
    —— SQLite 单写者架构下，64 路并发写同一会话必然全局串行，
       该阶段考核重点是正确性（零并入、零异常、不崩），延迟预算相应放宽
  内存尖峰（单进程 VmHWM - 基线 VmRSS）≤ 128MB
  0 个非预期响应，进程存活，/api/health 收尾 200
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

PORT = 15211
BASE = f"http://127.0.0.1:{PORT}"
GATEWAY = "GW-NORTH-01"
VERSION = "mesh-burst-v3"
WORKERS = int(os.environ.get("STRESS_WORKERS", "4"))

BUDGET_P95_MS = 500.0
BUDGET_P99_MS = 1000.0
BUDGET_MAX_MS = 3000.0
BUDGET_C_P95_MS = 1000.0
BUDGET_C_P99_MS = 1500.0
BUDGET_RSS_MB = 128.0

FAILURES: list[str] = []
_tls = threading.local()


def check(name: str, ok: bool, detail: str = "") -> None:
    mark = "PASS" if ok else "FAIL"
    print(f"  [{mark}] {name}{(' — ' + detail) if detail else ''}")
    if not ok:
        FAILURES.append(name)


def rss_mb(pid: int, key: str) -> float:
    try:
        with open(f"/proc/{pid}/status") as fh:
            for line in fh:
                if line.startswith(key):
                    return int(line.split()[1]) / 1024.0
    except FileNotFoundError:
        return 0.0
    return 0.0


def tree_pids(pid: int) -> list[int]:
    """主进程 + 全部子孙（uvicorn --workers 会派生子进程）。"""
    out = [pid]
    try:
        children = subprocess.check_output(["pgrep", "-P", str(pid)], text=True).split()
    except subprocess.CalledProcessError:
        children = []
    for c in children:
        out.extend(tree_pids(int(c)))
    return out


def tree_stats(pid: int) -> tuple[float, float, float]:
    """返回（全树 VmRSS 合计, 单进程 VmRSS 最大, 单进程 VmHWM 最大），单位 MB。"""
    pids = tree_pids(pid)
    sum_rss = sum(rss_mb(p, "VmRSS") for p in pids)
    max_rss = max((rss_mb(p, "VmRSS") for p in pids), default=0.0)
    max_hwm = max((rss_mb(p, "VmHWM") for p in pids), default=0.0)
    return sum_rss, max_rss, max_hwm


def db_counts(db_file: str) -> tuple[int, int, int]:
    """直读库文件计数（正式报文册 API 有 LIMIT 50，不能用于对账）。"""
    import sqlite3

    conn = sqlite3.connect(db_file)
    try:
        formal = conn.execute("SELECT COUNT(*) FROM formal_messages").fetchone()[0]
        cold = conn.execute("SELECT COUNT(*) FROM cold_fragments").fetchone()[0]
        ingress = conn.execute("SELECT COUNT(*) FROM fragment_ingress").fetchone()[0]
        return formal, cold, ingress
    finally:
        conn.close()


def make_body(session: str, seq: int, total: int, text: str) -> dict:
    raw = text.encode("utf-8")
    h = hashlib.sha256()
    h.update(str(seq).encode())
    h.update(raw)
    return {
        "session_key": session,
        "seq_no": seq,
        "total": total,
        "payload_b64": base64.b64encode(raw).decode(),
        "checksum_hex": h.hexdigest(),
        "gateway_code": GATEWAY,
        "version_tag": VERSION,
    }


def client() -> "httpx.Client":
    import httpx

    c = getattr(_tls, "client", None)
    if c is None:
        c = httpx.Client(base_url=BASE, timeout=30.0)
        _tls.client = c
    return c


def submit(token: str, body: dict) -> tuple[float, int, str]:
    start = time.perf_counter()
    try:
        resp = client().post("/api/burst/ingest", json=body, headers={"Authorization": f"Bearer {token}"})
        elapsed = (time.perf_counter() - start) * 1000
        status = ""
        try:
            status = resp.json().get("status", "")
        except ValueError:
            pass
        return elapsed, resp.status_code, status
    except Exception as exc:  # noqa: BLE001
        return (time.perf_counter() - start) * 1000, -1, f"exc:{exc.__class__.__name__}"


def percentile(samples: list[float], pct: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    idx = min(len(ordered) - 1, int(len(ordered) * pct / 100))
    return ordered[idx]


def report(name: str, lat: list[float], bad: list[tuple[int, str]],
           p95_budget: float = BUDGET_P95_MS, p99_budget: float = BUDGET_P99_MS) -> None:
    p50 = percentile(lat, 50)
    p95 = percentile(lat, 95)
    p99 = percentile(lat, 99)
    mx = max(lat) if lat else 0.0
    mean = statistics.fmean(lat) if lat else 0.0
    print(f"[{name}] n={len(lat)} mean={mean:.1f}ms p50={p50:.1f}ms p95={p95:.1f}ms p99={p99:.1f}ms max={mx:.1f}ms 异常={len(bad)}")
    check(f"{name} p95 ≤ {p95_budget:.0f}ms", p95 <= p95_budget, f"p95={p95:.1f}ms")
    check(f"{name} p99 ≤ {p99_budget:.0f}ms", p99 <= p99_budget, f"p99={p99:.1f}ms")
    check(f"{name} max ≤ {BUDGET_MAX_MS:.0f}ms", mx <= BUDGET_MAX_MS, f"max={mx:.1f}ms")
    check(f"{name} 零异常响应", not bad, f"bad={bad[:3]}")


def run_threaded(token: str, bodies: list[dict], workers: int, expect: set[str], label: str) -> None:
    lat: list[float] = []
    bad: list[tuple[int, str]] = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for elapsed, code, status in pool.map(lambda b: submit(token, b), bodies):
            lat.append(elapsed)
            if code != 200 or status not in expect:
                bad.append((code, status))
    report(label, lat, bad)


def run_curl_contention(token: str, body: dict, n: int, tmp: str) -> None:
    """C 阶段：curl 进程级真并行，测服务端真实争用水位。"""
    payload_file = os.path.join(tmp, "contention_payload.json")
    with open(payload_file, "w") as fh:
        json.dump(body, fh)
    procs: list[subprocess.Popen] = []
    out_files: list[str] = []
    t0 = time.perf_counter()
    for i in range(n):
        out_file = os.path.join(tmp, f"curl_out_{i}.json")
        out_files.append(out_file)
        procs.append(subprocess.Popen(
            ["curl", "-s", "-o", out_file, "-w", "%{time_total}",
             "-X", "POST", f"{BASE}/api/burst/ingest",
             "-H", f"Authorization: Bearer {token}", "-H", "Content-Type: application/json",
             "-d", f"@{payload_file}"],
            stdout=subprocess.PIPE, text=True,
        ))
    lat: list[float] = []
    bad: list[tuple[int, str]] = []
    for p in procs:
        out, _ = p.communicate()
        try:
            lat.append(float(out.strip()) * 1000)
        except ValueError:
            bad.append((-1, f"curl_rc={p.returncode}"))
    wall = (time.perf_counter() - t0) * 1000
    for of in out_files:
        try:
            with open(of) as fh:
                status = json.load(fh).get("status", "")
            if status != "diverted_to_cold":
                bad.append((200, status))
        except (OSError, ValueError):
            bad.append((-1, "bad_response"))
    print(f"[C 窗关争用] curl 真并行 wall={wall:.0f}ms")
    report("C 窗关争用", lat, bad, p95_budget=BUDGET_C_P95_MS, p99_budget=BUDGET_C_P99_MS)


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="fragrelay_stress_")
    db_file = os.path.join(tmp, "stress.sqlite")
    env = {**os.environ, "FRAGRELAY_DB": db_file}
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "backend.fragrelay.app:app",
         "--host", "127.0.0.1", "--port", str(PORT), "--workers", str(WORKERS)],
        cwd=root, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        for _ in range(60):
            try:
                with urllib.request.urlopen(BASE + "/api/health", timeout=2) as r:
                    if r.status == 200:
                        break
            except OSError:
                time.sleep(0.5)
        else:
            print("服务未就绪")
            return 1

        import httpx  # noqa: F401 — 确认可用

        boot = client().post("/api/auth/login", json={"username": "mesh01", "password": "mesh01"})
        token = boot.json()["token"]
        hdr = {"Authorization": f"Bearer {token}"}

        base_sum, base_max, _ = tree_stats(proc.pid)
        formal0, cold0, ingress0 = db_counts(db_file)
        print(f"[基线] workers={WORKERS} 树RSS={base_sum:.1f}MB 单进程={base_max:.1f}MB 正式={formal0} 冷库={cold0} 入站={ingress0}")

        # 先开超时压测会话（窗从此刻计时），A 阶段跑完窗自然过期
        late_session = "MSG-STRESS-LATE"
        r = client().post("/api/burst/ingest", json=make_body(late_session, 0, 5000, "窗内首片。"), headers=hdr)
        assert r.json()["status"] == "accepted"
        late_opened = time.monotonic()

        print("[A] 主写路径：300 会话 × 3 片，24 并发")
        bodies_a = [make_body(f"MSG-STRESS-A-{i}", seq, 3, f"负载片{i}#{seq}") for i in range(300) for seq in range(3)]
        run_threaded(token, bodies_a, 24, {"accepted", "duplicate"}, "A 窗内升册")

        wait = 8.3 - (time.monotonic() - late_opened)
        if wait > 0:
            print(f"[窗态] 等待 {wait:.1f}s 使突发窗真实过期")
            time.sleep(wait)

        print("[B] 超时残片转冷库：1200 片，24 并发")
        bodies_b = [make_body(late_session, i, 5000, f"迟到片{i}") for i in range(1, 1201)]
        run_threaded(token, bodies_b, 24, {"diverted_to_cold"}, "B 超时转冷库")

        print("[C] 争用：窗关后 64 路同时补同一片（curl 真并行）")
        run_curl_contention(token, make_body(late_session, 4999, 5000, "争用迟到片"), 64, tmp)

        formal1, cold1, ingress1 = db_counts(db_file)
        now_sum, now_max, peak_hwm = tree_stats(proc.pid)
        spike = peak_hwm - base_max
        print(f"[终态] 正式 {formal0}->{formal1}（A 应 +300，B/C 零增） 冷库 {cold0}->{cold1}（应 +1264） 入站 {ingress0}->{ingress1}（应 +901）")
        print(f"[内存] 单进程基线={base_max:.1f}MB 单进程峰值={peak_hwm:.1f}MB 尖峰={spike:.1f}MB 树RSS {base_sum:.1f}->{now_sum:.1f}MB")

        check("A 阶段升册 +300", formal1 - formal0 == 300, f"增量={formal1 - formal0}")
        check("B/C 阶段正式零增（无一路并入）", formal1 - formal0 == 300)
        check("冷库收齐全部超时残片 +1264", cold1 - cold0 == 1264, f"增量={cold1 - cold0}")
        check("超时残片零写入站表", ingress1 - ingress0 == 901, f"增量={ingress1 - ingress0}")
        check(f"内存尖峰 ≤ {BUDGET_RSS_MB:.0f}MB", spike <= BUDGET_RSS_MB, f"尖峰={spike:.1f}MB")
        check("进程存活", proc.poll() is None)
        with urllib.request.urlopen(BASE + "/api/health", timeout=5) as r:
            check("收尾 /api/health 200", r.status == 200)

        print()
        if FAILURES:
            print(f"压测未达标 {len(FAILURES)} 项: {FAILURES}")
            return 1
        print("第二轴达标：内存尖峰与延迟均在预算内，进程未崩")
        return 0
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


if __name__ == "__main__":
    raise SystemExit(main())
