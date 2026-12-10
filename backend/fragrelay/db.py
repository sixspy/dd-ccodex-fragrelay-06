"""SQLite access and schema for FragRelay mesh burst reassembly."""

from __future__ import annotations

import os
import queue
import sqlite3
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Generator, Iterable, Mapping, Sequence

DEFAULT_DB = os.environ.get("FRAGRELAY_DB", "data/fragrelay.sqlite")

_SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS operators (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        username TEXT NOT NULL UNIQUE,
        password_hash TEXT NOT NULL,
        display_name TEXT NOT NULL,
        role TEXT NOT NULL DEFAULT 'mesh_op',
        created_at TEXT NOT NULL DEFAULT (datetime('now'))
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS mesh_gateways (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        gateway_code TEXT NOT NULL UNIQUE,
        callsign TEXT NOT NULL,
        sector TEXT NOT NULL,
        air_mac TEXT NOT NULL,
        is_active INTEGER NOT NULL DEFAULT 1,
        last_heartbeat TEXT
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS protocol_versions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        version_tag TEXT NOT NULL UNIQUE,
        checksum_algo TEXT NOT NULL,
        max_payload_bytes INTEGER NOT NULL,
        seq_wrap INTEGER NOT NULL DEFAULT 65536,
        registered_at TEXT NOT NULL DEFAULT (datetime('now')),
        is_promotable INTEGER NOT NULL DEFAULT 0
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS burst_sessions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        session_key TEXT NOT NULL UNIQUE,
        gateway_id INTEGER NOT NULL REFERENCES mesh_gateways(id),
        message_uid TEXT NOT NULL,
        total_fragments INTEGER NOT NULL,
        version_tag TEXT NOT NULL,
        window_ms INTEGER NOT NULL DEFAULT 8000,
        opened_at TEXT NOT NULL DEFAULT (datetime('now')),
        closed_at TEXT,
        state TEXT NOT NULL DEFAULT 'open',
        FOREIGN KEY (version_tag) REFERENCES protocol_versions(version_tag)
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS fragment_ingress (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        session_id INTEGER NOT NULL REFERENCES burst_sessions(id),
        seq_no INTEGER NOT NULL,
        payload_b64 TEXT NOT NULL,
        payload_len INTEGER NOT NULL,
        checksum_hex TEXT NOT NULL,
        received_at TEXT NOT NULL DEFAULT (datetime('now')),
        source_gateway_id INTEGER NOT NULL REFERENCES mesh_gateways(id),
        duplicate_of INTEGER,
        UNIQUE(session_id, seq_no)
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS completeness_bitmaps (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        session_id INTEGER NOT NULL UNIQUE REFERENCES burst_sessions(id),
        total_fragments INTEGER NOT NULL,
        received_mask BLOB NOT NULL,
        received_count INTEGER NOT NULL DEFAULT 0,
        claimed_complete INTEGER NOT NULL DEFAULT 0,
        updated_at TEXT NOT NULL DEFAULT (datetime('now'))
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS reassembly_preview (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        session_id INTEGER NOT NULL UNIQUE REFERENCES burst_sessions(id),
        assembled_preview TEXT,
        preview_bytes INTEGER NOT NULL DEFAULT 0,
        is_complete INTEGER NOT NULL DEFAULT 0,
        last_seq INTEGER,
        updated_at TEXT NOT NULL DEFAULT (datetime('now'))
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS formal_messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        message_uid TEXT NOT NULL UNIQUE,
        session_id INTEGER NOT NULL REFERENCES burst_sessions(id),
        gateway_id INTEGER NOT NULL REFERENCES mesh_gateways(id),
        version_tag TEXT NOT NULL,
        body_text TEXT NOT NULL,
        body_bytes INTEGER NOT NULL,
        promoted_at TEXT NOT NULL DEFAULT (datetime('now')),
        checksum_hex TEXT NOT NULL,
        completeness_verified INTEGER NOT NULL DEFAULT 1
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS cold_fragments (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        session_key TEXT NOT NULL,
        seq_no INTEGER NOT NULL,
        payload_b64 TEXT NOT NULL,
        reason TEXT NOT NULL,
        stored_at TEXT NOT NULL DEFAULT (datetime('now')),
        gateway_code TEXT NOT NULL,
        expires_at TEXT
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS air_latency_board (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        session_id INTEGER REFERENCES burst_sessions(id),
        gateway_id INTEGER NOT NULL REFERENCES mesh_gateways(id),
        sample_ms REAL NOT NULL,
        threshold_ms REAL NOT NULL,
        within_budget INTEGER NOT NULL,
        sampled_at TEXT NOT NULL DEFAULT (datetime('now')),
        note TEXT
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS reassembly_journal (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        session_id INTEGER NOT NULL REFERENCES burst_sessions(id),
        event_code TEXT NOT NULL,
        detail_json TEXT NOT NULL,
        created_at TEXT NOT NULL DEFAULT (datetime('now'))
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS gateway_locks (
        gateway_id INTEGER PRIMARY KEY REFERENCES mesh_gateways(id),
        holder_session_key TEXT,
        acquired_at TEXT,
        expires_at TEXT
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS operator_tokens (
        token TEXT PRIMARY KEY,
        username TEXT NOT NULL,
        created_at TEXT NOT NULL DEFAULT (datetime('now'))
    );
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_frag_session ON fragment_ingress(session_id);
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_burst_gateway ON burst_sessions(gateway_id);
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_formal_gateway ON formal_messages(gateway_id);
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_cold_session ON cold_fragments(session_key);
    """,
)

_local = threading.local()
_pool_lock = threading.Lock()
_pool: queue.LifoQueue | None = None
_pool_path: str | None = None
_POOL_MAX = 32
# 进程内写互斥：SQLite 本就单写者，让等待发生在进程内（即时唤醒），
# 避免 64 路并发在 SQLite 忙等睡眠轮询（最长 25ms/次）上排成秒级车队。
_write_mutex = threading.RLock()


def db_path() -> Path:
    raw = os.environ.get("FRAGRELAY_DB", DEFAULT_DB)
    path = Path(raw)
    if not path.is_absolute():
        root = Path(__file__).resolve().parents[2]
        path = root / path
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path()), check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    # WAL 下 NORMAL 仍保证崩溃不损坏（检查点时才落盘），
    # 避免每次提交 fsync 造成写锁车队（压测尾延迟来源）。
    conn.execute("PRAGMA synchronous = NORMAL")
    return conn


def init_schema(conn: sqlite3.Connection | None = None) -> None:
    owns = conn is None
    if owns:
        conn = connect()
    try:
        for stmt in _SCHEMA_STATEMENTS:
            conn.executescript(stmt)
        if owns:
            conn.commit()
    finally:
        if owns:
            conn.close()


def _get_pool() -> queue.LifoQueue:
    """按库路径缓存的连接池：WAL 下最后一个连接关闭会触发检查点，
    每事务开闭连接等于每事务全量检查点（压测尾延迟与锁车队根源）。"""
    global _pool, _pool_path
    path = str(db_path())
    with _pool_lock:
        if _pool is None or _pool_path != path:
            if _pool is not None:
                _drain_pool(_pool)
            _pool = queue.LifoQueue(maxsize=_POOL_MAX)
            _pool_path = path
        return _pool


def _drain_pool(pool: queue.LifoQueue) -> None:
    while True:
        try:
            conn = pool.get_nowait()
        except queue.Empty:
            return
        try:
            conn.close()
        except sqlite3.Error:
            pass


def _begin_immediate(conn: sqlite3.Connection) -> None:
    """拿写锁：busy_timeout=0 立即失败 + 进程内紧轮询重试。

    跨进程竞争 WAL 写锁时，sqlite 默认忙等回调按指数退避睡眠（上限数十 ms），
    64 路争用会排成秒级车队；改为 Python 侧 1~10ms 轮询，交接开销降到毫秒级。
    """
    conn.execute("PRAGMA busy_timeout=0")
    attempts = 0
    while True:
        try:
            conn.execute("BEGIN IMMEDIATE")
            return
        except sqlite3.OperationalError as exc:
            if "locked" not in str(exc) or attempts >= 400:
                raise
            time.sleep(0.001 * min(attempts + 1, 10))
            attempts += 1


@contextmanager
def transaction(immediate: bool = False) -> Generator[sqlite3.Connection, None, None]:
    pool = _get_pool()
    try:
        conn = pool.get_nowait()
    except queue.Empty:
        conn = connect()
    if immediate:
        _write_mutex.acquire()
    else:
        conn.execute("PRAGMA busy_timeout=5000")
    try:
        if immediate:
            # 检查-写入必须与其它写事务互斥（如超时窗判定后再落库），
            # 否则两路并发可在彼此提交前同时通过检查、双双并入。
            _begin_immediate(conn)
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        if immediate:
            _write_mutex.release()
        try:
            pool.put_nowait(conn)
        except queue.Full:
            conn.close()


def fetch_one(conn: sqlite3.Connection, sql: str, params: Sequence[Any] = ()) -> sqlite3.Row | None:
    cur = conn.execute(sql, params)
    return cur.fetchone()


def fetch_all(conn: sqlite3.Connection, sql: str, params: Sequence[Any] = ()) -> list[sqlite3.Row]:
    cur = conn.execute(sql, params)
    return list(cur.fetchall())


def execute(conn: sqlite3.Connection, sql: str, params: Sequence[Any] = ()) -> int:
    cur = conn.execute(sql, params)
    return int(cur.lastrowid or 0)


def executemany(conn: sqlite3.Connection, sql: str, rows: Iterable[Sequence[Any]]) -> None:
    conn.executemany(sql, rows)


def row_to_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
    if row is None:
        return None
    return {k: row[k] for k in row.keys()}


def rows_to_dicts(rows: Sequence[sqlite3.Row]) -> list[dict[str, Any]]:
    return [row_to_dict(r) or {} for r in rows]


def journal_event(conn: sqlite3.Connection, session_id: int, event_code: str, detail: Mapping[str, Any]) -> None:
    import json

    execute(
        conn,
        "INSERT INTO reassembly_journal(session_id, event_code, detail_json) VALUES (?,?,?)",
        (session_id, event_code, json.dumps(detail, ensure_ascii=False)),
    )


def reset_database_for_tests() -> None:
    global _pool, _pool_path
    with _pool_lock:
        if _pool is not None:
            _drain_pool(_pool)
        _pool = None
        _pool_path = None
    path = db_path()
    if path.exists():
        path.unlink()
    init_schema()