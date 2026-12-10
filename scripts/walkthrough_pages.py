"""fragrelay-06 收工五页走查：空口时延板、登录、突发片投喂、拼包预览、残片冷库。

对真实运行的 uvicorn 服务逐页验证（禁止只靠静态阅读源码交差）。
流程：起栈 → 登录 → 窗内投喂两片 → 回拨窗时使突发窗关闭 → 投超时残片 →
逐页核对三面假绿分属（窗截止 / 正式并入 / 冷库空置）同源一致。
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.request
from datetime import datetime, timedelta

PORT = 15011
BASE = f"http://127.0.0.1:{PORT}"
SESSION = "MSG-WALK-06"
CHUNKS = ["走查窗内第一片。", "走查窗内第二片。", "走查超时残片（窗关后到）。"]

FAILURES: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    mark = "PASS" if ok else "FAIL"
    print(f"  [{mark}] {name}{(' — ' + detail) if detail else ''}")
    if not ok:
        FAILURES.append(name)


def http(method: str, path: str, body: dict | None = None, token: str | None = None) -> tuple[int, dict]:
    req = urllib.request.Request(BASE + path, method=method)
    req.add_header("Content-Type", "application/json")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    data = json.dumps(body).encode() if body is not None else None
    try:
        with urllib.request.urlopen(req, data=data, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode() or "{}")
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode()
        try:
            return exc.code, json.loads(raw or "{}")
        except json.JSONDecodeError:
            return exc.code, {"raw": raw}


def frag_body(seq: int) -> dict:
    raw = CHUNKS[seq].encode("utf-8")
    h = hashlib.sha256()
    h.update(str(seq).encode())
    h.update(raw)
    return {
        "session_key": SESSION,
        "seq_no": seq,
        "total": 3,
        "payload_b64": base64.b64encode(raw).decode(),
        "checksum_hex": h.hexdigest(),
        "gateway_code": "GW-NORTH-01",
        "version_tag": "mesh-burst-v3",
    }


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="fragrelay_walk_")
    db_file = os.path.join(tmp, "walk.sqlite")
    env = {**os.environ, "FRAGRELAY_DB": db_file}
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "backend.fragrelay.app:app",
         "--host", "127.0.0.1", "--port", str(PORT), "--workers", "4"],
        cwd=root, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        for _ in range(60):
            try:
                code, _ = http("GET", "/api/health")
                if code == 200:
                    break
            except OSError:
                time.sleep(0.5)
        else:
            print("服务未就绪")
            return 1
        print(f"[起栈] uvicorn pid={proc.pid} port={PORT} db={db_file}")

        print("[页面壳] 控制台静态资源")
        with urllib.request.urlopen(BASE + "/", timeout=10) as r:
            html = r.read().decode()
        check("GET / 返回控制台页面", r.status == 200 and "FragRelay" in html)
        for asset in ("/assets/app.js", "/assets/vendor/vue.global.prod.js", "/assets/styles.css"):
            with urllib.request.urlopen(BASE + asset, timeout=10) as r:
                check(f"GET {asset}", r.status == 200 and len(r.read()) > 100)

        print("[走查 1/5] 登录页")
        code, bad = http("POST", "/api/auth/login", {"username": "mesh01", "password": "wrong"})
        check("错误口令被拒 401", code == 401)
        code, login = http("POST", "/api/auth/login", {"username": "mesh01", "password": "mesh01"})
        check("mesh01 登录成功", code == 200 and bool(login.get("token")))
        token = login.get("token", "")
        code, _ = http("GET", "/api/formal/messages")
        check("未登录访问被拒 401", code == 401)

        print("[走查 2/5] 突发片投喂页（窗内两片）")
        for seq in (0, 1):
            code, r = http("POST", "/api/burst/ingest", frag_body(seq), token)
            check(f"窗内投喂 seq={seq} accepted", code == 200 and r.get("status") == "accepted")
        code, recent = http("GET", "/api/burst/recent", token=token)
        check("最近入站片可见", code == 200 and any(f["session_key"] == SESSION for f in recent))

        conn = sqlite3.connect(db_file)
        conn.execute(
            "UPDATE burst_sessions SET opened_at=? WHERE session_key=?",
            ((datetime.utcnow() - timedelta(seconds=30)).isoformat(), SESSION),
        )
        conn.commit()
        conn.close()
        print("[窗态] opened_at 回拨 30s，突发窗（8000ms）确定关闭")

        code, counts_pre = http("GET", "/api/formal/messages", token=token)
        formal_pre = len(counts_pre)
        code, cold_pre_body = http("GET", "/api/cold/list", token=token)
        cold_pre = cold_pre_body["summary"]["total"]
        print(f"[投前已知] 正式报文={formal_pre} 冷库={cold_pre}")

        code, late = http("POST", "/api/burst/ingest", frag_body(2), token)
        check("超时残片写结局=diverted_to_cold", code == 200 and late.get("status") == "diverted_to_cold", str(late.get("status")))
        check("写结局带窗态且 overdue", late.get("window", {}).get("overdue") is True)

        print("[走查 3/5] 拼包预览页（过点片不得画进当前窗）")
        code, preview = http("GET", f"/api/preview/{SESSION}", token=token)
        frags = preview.get("fragments", [])
        joined = "".join(base64.b64decode(f["payload_b64"]).decode() for f in frags)
        check("预览只含窗内两片", code == 200 and len(frags) == 2, f"片数={len(frags)}")
        check("预览正文无超时残片", "超时残片" not in joined)
        check("位图停在 2/3", preview.get("bitmap", {}).get("received_count") == 2)
        code, open_sessions = http("GET", "/api/mesh/sessions/open", token=token)
        check("开窗列表不再含该会话", all(s["session_key"] != SESSION for s in open_sessions))
        code, sess = http("GET", f"/api/console/session/{SESSION}", token=token)
        check("窗态停在 evacuated", sess.get("session", {}).get("state") == "evacuated")
        check("窗态展示 overdue=true（同源）", sess.get("window", {}).get("overdue") is True)

        print("[走查 4/5] 残片冷库页（超时残片在隔离区）")
        code, cold = http("GET", "/api/cold/list", token=token)
        items = cold.get("items", [])
        mine = [i for i in items if i["session_key"] == SESSION and i["seq_no"] == 2]
        check("冷库总量 +1", cold["summary"]["total"] == cold_pre + 1, f"{cold_pre} -> {cold['summary']['total']}")
        check("超时残片在冷库且原因正确", len(mine) == 1 and mine[0]["reason"] == "突发窗超时残片")

        print("[走查 5/5] 空口时延板")
        code, sample = http("POST", "/api/airperf/sample", {
            "gateway_code": "GW-NORTH-01", "sample_ms": 88.5, "session_key": SESSION, "note": "走查样本",
        }, token)
        check("时延样本入账且在预算内", code == 200 and sample.get("within_budget") == 1)
        code, board = http("GET", "/api/airperf/board", token=token)
        check("时延板可见走查样本", code == 200 and any(r.get("session_key") == SESSION for r in board))

        print("[复核] 正式报文册零增（正式并入面无假绿）")
        code, formal = http("GET", "/api/formal/messages", token=token)
        check("正式报文零增", len(formal) == formal_pre, f"{formal_pre} -> {len(formal)}")
        check("超时会话未升册", all(m["message_uid"] != SESSION for m in formal))
        code, snap = http("GET", "/api/console/snapshot", token=token)
        check("控制台快照同源（冷库计数含新残片）", snap.get("cold_fragments", 0) >= cold_pre + 1)

        print()
        if FAILURES:
            print(f"走查失败 {len(FAILURES)} 项: {FAILURES}")
            return 1
        print("五页走查全部通过：空口时延板 / 登录 / 突发片投喂 / 拼包预览 / 残片冷库")
        return 0
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


if __name__ == "__main__":
    raise SystemExit(main())
