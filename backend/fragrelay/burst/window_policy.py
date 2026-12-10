"""Burst window timing policy for stale fragment handling.

突发窗截止时刻全系统只认一个口径：opened_at + window_ms。
主写路径（ingest）、窗态展示（window_status）、后台清理（evacuate/close）
必须同源一致，禁止各自放大窗宽造成假绿。
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from backend.fragrelay import db
from backend.fragrelay.coldfrag import store as cold_store

DEFAULT_WINDOW_MS = 8000


def _as_dict(session_row: Any) -> dict[str, Any]:
    if isinstance(session_row, dict):
        return session_row
    return db.row_to_dict(session_row) or {}


def is_window_expired(session_row: Any, now: datetime | None = None) -> bool:
    """唯一截止判定：当前时刻越过 opened_at + window_ms 即为窗已关闭。"""
    sess = _as_dict(session_row)
    opened = datetime.fromisoformat(sess["opened_at"])
    window_ms = int(sess.get("window_ms") or DEFAULT_WINDOW_MS)
    now = now or datetime.utcnow()
    return (now - opened) > timedelta(milliseconds=window_ms)


def ingest_window_closed(session_row: Any, now: datetime | None = None) -> bool:
    """主写路径门禁：会话非 open（已升册/已撤离/已陈腐）或窗过期，残片禁并入。"""
    sess = _as_dict(session_row)
    if sess.get("state") != "open":
        return True
    return is_window_expired(sess, now)


def window_status(session_row: Any, now: datetime | None = None) -> dict[str, Any]:
    sess = _as_dict(session_row)
    opened = datetime.fromisoformat(sess["opened_at"])
    window_ms = int(sess.get("window_ms") or DEFAULT_WINDOW_MS)
    now = now or datetime.utcnow()
    elapsed_ms = (now - opened).total_seconds() * 1000
    return {
        "elapsed_ms": elapsed_ms,
        "window_ms": window_ms,
        "overdue": is_window_expired(sess, now),
        "state": sess.get("state"),
    }


def evacuate_stale_fragments() -> int:
    """Move fragments from expired open sessions into cold storage."""
    moved = 0
    with db.transaction() as conn:
        sessions = db.fetch_all(conn, "SELECT * FROM burst_sessions WHERE state='open'")
        now = datetime.utcnow()
        for sess in sessions:
            if not is_window_expired(sess, now):
                continue
            frags = db.fetch_all(
                conn,
                "SELECT * FROM fragment_ingress WHERE session_id=?",
                (int(sess["id"]),),
            )
            gw = db.fetch_one(conn, "SELECT gateway_code FROM mesh_gateways WHERE id=?", (int(sess["gateway_id"]),))
            code = gw["gateway_code"] if gw else "UNKNOWN"
            for frag in frags:
                cold_store.store_residual_conn(
                    conn,
                    sess["session_key"],
                    int(frag["seq_no"]),
                    frag["payload_b64"],
                    code,
                    "突发窗超时残片",
                )
                moved += 1
            db.execute(
                conn,
                "UPDATE burst_sessions SET state='evacuated', closed_at=datetime('now') WHERE id=?",
                (int(sess["id"]),),
            )
    return moved
