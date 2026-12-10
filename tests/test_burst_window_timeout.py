"""fragrelay-06：突发窗超时残片禁并入正式（乙路径：只进残片冷库隔离）。

覆盖三面假绿分属：窗截止、正式并入、冷库空置 —— 终态须同源一致；
另覆盖争用失败现象：窗关闭后两路同时补片，两边都不得并入。
"""

import base64
import hashlib
import threading
from datetime import datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from backend.fragrelay import db
from backend.fragrelay.app import app
from backend.fragrelay.burst import fragment, window_policy
from backend.fragrelay.relay import promoter
from backend.fragrelay.seed import bootstrap_database

SESSION = "MSG-CUT06"
GATEWAY = "GW-NORTH-01"
VERSION = "mesh-burst-v3"
CHUNKS = ["窗内甲片。", "窗内乙片。", "超时残片丙片。"]


def _body(seq: int, session: str = SESSION, total: int = 3, text: str | None = None) -> dict:
    raw = (text if text is not None else CHUNKS[seq]).encode("utf-8")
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


def _counts() -> tuple[int, int, int]:
    with db.transaction() as conn:
        formal = db.fetch_one(conn, "SELECT COUNT(*) AS c FROM formal_messages")["c"]
        cold = db.fetch_one(conn, "SELECT COUNT(*) AS c FROM cold_fragments")["c"]
        ingress = db.fetch_one(conn, "SELECT COUNT(*) AS c FROM fragment_ingress")["c"]
    return int(formal), int(cold), int(ingress)


def _close_window(session: str = SESSION) -> None:
    """把会话 opened_at 回拨到窗确定关闭（窗 8000ms）。"""
    with db.transaction() as conn:
        backdated = (datetime.utcnow() - timedelta(seconds=30)).isoformat()
        db.execute(conn, "UPDATE burst_sessions SET opened_at=? WHERE session_key=?", (backdated, session))


def _open_partial_session() -> None:
    for seq in (0, 1):
        r = fragment.burst_feed_from_json(_body(seq))
        assert r["status"] == "accepted"


def test_timeout_fragment_diverted_to_cold_formal_zero_increase(fresh_db):
    _open_partial_session()
    _close_window()
    formal_pre, cold_pre, ingress_pre = _counts()

    r = fragment.burst_feed_from_json(_body(2))

    assert r["status"] == "diverted_to_cold"
    assert r["reason"] == "突发窗超时残片"
    assert r["promoted"] is None
    formal_post, cold_post, ingress_post = _counts()
    assert formal_post == formal_pre, "正式报文必须零增"
    assert cold_post == cold_pre + 1, "超时残片必须进残片冷库"
    assert ingress_post == ingress_pre, "超时残片不得写入站表"

    with db.transaction() as conn:
        row = db.fetch_one(
            conn,
            "SELECT * FROM cold_fragments WHERE session_key=? AND seq_no=2",
            (SESSION,),
        )
        assert row is not None and row["reason"] == "突发窗超时残片"
        sess = db.fetch_one(conn, "SELECT state FROM burst_sessions WHERE session_key=?", (SESSION,))
        assert sess["state"] == "evacuated", "窗态须停在已关闭，不得升册"


def test_preview_excludes_overdue_fragment(fresh_db):
    _open_partial_session()
    _close_window()
    fragment.burst_feed_from_json(_body(2))

    preview = fragment.export_session_fragments(SESSION)
    texts = [base64.b64decode(f["payload_b64"]).decode() for f in preview["fragments"]]
    assert len(texts) == 2, "拼包预览不得把过点片画进当前窗"
    assert all("超时残片" not in t for t in texts)
    assert preview["bitmap"]["received_count"] == 2


def test_second_late_fragment_still_zero_increase(fresh_db):
    """窗态停住：再投超时残片依旧只进冷库，正式持续零增。"""
    _open_partial_session()
    _close_window()
    fragment.burst_feed_from_json(_body(2))
    formal_pre, cold_pre, _ = _counts()

    r = fragment.burst_feed_from_json(_body(2, text="又一迟到片。"))
    assert r["status"] == "diverted_to_cold"
    formal_post, cold_post, _ = _counts()
    assert formal_post == formal_pre
    assert cold_post == cold_pre + 1
    assert promoter.get_formal_by_uid(SESSION) is None


def test_concurrent_post_close_ingest_neither_merges(fresh_db):
    """争用失败现象：窗关闭后两路同时补片，两边都不得并入。"""
    _open_partial_session()
    _close_window()
    formal_pre, cold_pre, ingress_pre = _counts()

    results, errors = [], []

    def submit(seq: int, text: str) -> None:
        try:
            results.append(fragment.burst_feed_from_json(_body(seq, text=text)))
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    t1 = threading.Thread(target=submit, args=(2, "并发迟到片一。"))
    t2 = threading.Thread(target=submit, args=(2, "并发迟到片二。"))
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    assert not errors, f"并发不得报错: {errors}"
    assert all(r["status"] == "diverted_to_cold" for r in results)
    formal_post, cold_post, ingress_post = _counts()
    assert formal_post == formal_pre, "两路都不得并入正式"
    assert cold_post == cold_pre + 2
    assert ingress_post == ingress_pre
    assert promoter.get_formal_by_uid(SESSION) is None


def test_concurrent_in_window_ingest_serialized(fresh_db):
    """窗内并发不回归：immediate 事务序列化，同序号一去重一受理。"""
    results, errors = [], []

    def submit() -> None:
        try:
            results.append(fragment.burst_feed_from_json(_body(0)))
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=submit) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors, f"窗内并发不得出现 database locked 等错误: {errors}"
    statuses = sorted(r["status"] for r in results)
    assert statuses.count("accepted") == 1
    assert statuses.count("duplicate") == 5


def test_window_deadline_single_source(fresh_db):
    """假绿分属窗截止：展示口径与主写路径门禁必须同源。"""
    _open_partial_session()
    with db.transaction() as conn:
        sess = db.row_to_dict(db.fetch_one(conn, "SELECT * FROM burst_sessions WHERE session_key=?", (SESSION,)))

    inside = datetime.fromisoformat(sess["opened_at"]) + timedelta(milliseconds=sess["window_ms"] - 1)
    outside = datetime.fromisoformat(sess["opened_at"]) + timedelta(milliseconds=sess["window_ms"] + 1)
    assert not window_policy.is_window_expired(sess, inside)
    assert window_policy.is_window_expired(sess, outside)
    assert window_policy.ingest_window_closed(sess, outside)
    assert not window_policy.ingest_window_closed(sess, inside)
    status = window_policy.window_status(sess, outside)
    assert status["overdue"] is True
    assert status["window_ms"] == sess["window_ms"]


def test_in_window_burst_still_promotes(fresh_db):
    """窗内齐套升册不回归。"""
    for seq in range(3):
        fragment.burst_feed_from_json(_body(seq))
    formal = promoter.get_formal_by_uid(SESSION)
    assert formal is not None
    assert formal["body_text"] == "".join(CHUNKS)


@pytest.fixture()
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("FRAGRELAY_DB", str(tmp_path / "cut06_api.sqlite"))
    db.reset_database_for_tests()
    bootstrap_database()
    return TestClient(app)


def _login(client: TestClient) -> dict:
    res = client.post("/api/auth/login", json={"username": "mesh01", "password": "mesh01"})
    assert res.status_code == 200
    return {"Authorization": f"Bearer {res.json()['token']}"}


def test_api_late_fragment_three_boards_consistent(client):
    """API 级：窗截止、正式并入、冷库空置三面终态同源一致。"""
    hdr = _login(client)
    for seq in (0, 1):
        res = client.post("/api/burst/ingest", json=_body(seq), headers=hdr)
        assert res.status_code == 200 and res.json()["status"] == "accepted"
    _close_window()

    formal_pre = len(client.get("/api/formal/messages", headers=hdr).json())
    cold_pre = client.get("/api/cold/list", headers=hdr).json()["summary"]["total"]

    res = client.post("/api/burst/ingest", json=_body(2), headers=hdr)
    assert res.status_code == 200
    body = res.json()
    assert body["status"] == "diverted_to_cold"
    assert body["window"]["overdue"] is True

    formal_post = client.get("/api/formal/messages", headers=hdr).json()
    assert len(formal_post) == formal_pre, "正式报文册零增"
    assert all(m["message_uid"] != SESSION for m in formal_post)

    cold = client.get("/api/cold/list", headers=hdr).json()
    assert cold["summary"]["total"] == cold_pre + 1, "冷库不得空置"
    assert any(i["session_key"] == SESSION and i["seq_no"] == 2 for i in cold["items"])

    preview = client.get(f"/api/preview/{SESSION}", headers=hdr).json()
    assert len(preview["fragments"]) == 2, "拼包预览不含过点片"

    sess = client.get(f"/api/console/session/{SESSION}", headers=hdr).json()
    assert sess["session"]["state"] == "evacuated"
    assert sess["window"]["overdue"] is True
