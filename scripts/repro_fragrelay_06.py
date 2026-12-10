"""fragrelay-06 复现：突发窗超时残片仍被并入正式报文，残片冷库空。

步骤（对准主链路「突发窗超时残片禁并入正式」）：
1. 全新库 + 种子；
2. 会话 MSG-LATE-06 投喂 3 片中的前 2 片（窗内，正常）；
3. 把会话 opened_at 回拨，使突发窗确定已关闭；
4. 记录投前正式报文条数与冷库条数；
5. 再投第 3 片（超时残片）；
6. 观察两条写结局：正式报文增量 / 冷库增量 / 拼包预览是否画进过点片。
"""

from __future__ import annotations

import base64
import hashlib
import os
import sys
import tempfile
from datetime import datetime, timedelta

os.environ["FRAGRELAY_DB"] = os.path.join(tempfile.mkdtemp(prefix="fragrelay06_"), "repro.sqlite")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend.fragrelay import db  # noqa: E402
from backend.fragrelay.burst import fragment  # noqa: E402
from backend.fragrelay.seed import bootstrap_database  # noqa: E402

SESSION = "MSG-LATE-06"
GATEWAY = "GW-NORTH-01"
VERSION = "mesh-burst-v3"
CHUNKS = ["窗内第一片。", "窗内第二片。", "【超时残片】窗关后才到的第三片。"]


def make_body(seq: int) -> dict:
    raw = CHUNKS[seq].encode("utf-8")
    h = hashlib.sha256()
    h.update(str(seq).encode())
    h.update(raw)
    return {
        "session_key": SESSION,
        "seq_no": seq,
        "total": len(CHUNKS),
        "payload_b64": base64.b64encode(raw).decode(),
        "checksum_hex": h.hexdigest(),
        "gateway_code": GATEWAY,
        "version_tag": VERSION,
    }


def counts() -> tuple[int, int]:
    with db.transaction() as conn:
        formal = db.fetch_one(conn, "SELECT COUNT(*) AS c FROM formal_messages")["c"]
        cold = db.fetch_one(conn, "SELECT COUNT(*) AS c FROM cold_fragments")["c"]
    return int(formal), int(cold)


def main() -> int:
    bootstrap_database()
    formal0, cold0 = counts()
    print(f"[seed] 正式报文={formal0} 冷库={cold0}")

    for seq in (0, 1):
        r = fragment.burst_feed_from_json(make_body(seq))
        print(f"[窗内投喂] seq={seq} -> status={r['status']} bitmap={r['bitmap']['received_count']}/{r['bitmap']['total_fragments']}")

    with db.transaction() as conn:
        backdated = (datetime.utcnow() - timedelta(seconds=30)).isoformat()
        db.execute(conn, "UPDATE burst_sessions SET opened_at=? WHERE session_key=?", (backdated, SESSION))
    print("[窗态] opened_at 回拨 30s（窗 8000ms，已确定关闭）")

    formal_pre, cold_pre = counts()
    print(f"[投前已知] 正式报文={formal_pre} 冷库={cold_pre}")

    r = fragment.burst_feed_from_json(make_body(2))
    print(f"[超时残片] seq=2 -> status={r['status']} promoted={'是' if r.get('promoted') else '否'}")

    formal_post, cold_post = counts()
    print(f"[投后] 正式报文={formal_post}（增量 {formal_post - formal_pre}） 冷库={cold_post}（增量 {cold_post - cold_pre}）")

    preview = fragment.export_session_fragments(SESSION)
    texts = [base64.b64decode(f["payload_b64"]).decode() for f in preview["fragments"]]
    print(f"[拼包预览] 片数={len(texts)} 内容={''.join(texts)!r}")
    with db.transaction() as conn:
        sess = db.fetch_one(conn, "SELECT state FROM burst_sessions WHERE session_key=?", (SESSION,))
    print(f"[窗态] session state={sess['state']}")

    fail_a = formal_post - formal_pre > 0
    fail_b = cold_post - cold_pre == 0
    print()
    print(f"失败现象甲（过点残片并入正式）: {'复现' if fail_a else '未复现'}")
    print(f"失败现象乙（冷库超时后仍空）: {'复现' if fail_b else '未复现'}")
    return 1 if (fail_a or fail_b) else 0


if __name__ == "__main__":
    raise SystemExit(main())
