"""FragRelay ASGI application — mesh burst fragment relay."""

from __future__ import annotations

import contextlib
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from backend.fragrelay import db
from backend.fragrelay.cut_registry import list_cuts, mount_cut_routes
from backend.fragrelay.routes.api import router as api_router
from backend.fragrelay.seed import bootstrap_database

FRONTEND = Path(__file__).resolve().parents[2] / "frontend"

app = FastAPI(title="FragRelay", description="应急 Mesh 分片突发与位图重装网关", version="0.1.0")


@contextlib.contextmanager
def _bootstrap_lock():
    """多 worker 启动时串行化种子加载（fcntl 仅 Unix；Windows 开发态退化为无锁）。"""
    try:
        import fcntl
    except ImportError:  # pragma: no cover - Windows 本地开发
        yield
        return
    lock_path = db.db_path().parent / "bootstrap.lock"
    with open(lock_path, "w") as fh:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


@app.on_event("startup")
def _startup() -> None:
    with _bootstrap_lock():
        bootstrap_database()


app.include_router(api_router)
cuts_router = __import__("fastapi").APIRouter(prefix="/api", tags=["cuts"])
mount_cut_routes(cuts_router)
app.include_router(cuts_router)

if FRONTEND.exists():
    app.mount("/assets", StaticFiles(directory=str(FRONTEND)), name="assets")


@app.get("/")
def index() -> FileResponse:
    return FileResponse(FRONTEND / "index.html")


@app.get("/api/meta/cuts")
def meta_cuts():
    return {"cuts": list_cuts()}