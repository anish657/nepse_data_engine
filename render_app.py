"""Render web entry point for the persistent NEPSE engines.

The existing scripts remain the source of truth. This module only exposes HTTP
health endpoints and supervises scripts/main.py as a child process.
"""
from __future__ import annotations

import asyncio
import logging
import os
import signal
import subprocess
import sys
import threading
from contextlib import asynccontextmanager
from datetime import datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from apscheduler.executors.pool import ThreadPoolExecutor
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger
from sqlalchemy import text

from fastapi import FastAPI
from fastapi.responses import JSONResponse

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
from common import procmon  # noqa: E402  (dependency-free /proc helpers)
SUPERVISOR = ROOT / "scripts" / "main.py"
log = logging.getLogger("render_app")

engine_process: subprocess.Popen | None = None
restart_task: asyncio.Task | None = None
memory_task: asyncio.Task | None = None
stopping = False

NPT = ZoneInfo("Asia/Kathmandu")
IPO_START = time(6, 0)
IPO_END = time(18, 0)
ipo_scheduler: BackgroundScheduler | None = None
ipo_last_run_at: str | None = None
ipo_last_status = "not_started"
ipo_last_error: str | None = None
_ipo_run_lock = threading.Lock()      # the cron job and the startup-recovery job must never run side by side

# Render hosts exactly this application in the container, so leftover browsers / workers are always ours.
ON_RENDER = os.environ.get("RENDER", "").lower() == "true" or os.environ.get("NEPSE_KILL_LEFTOVERS") == "1"
MEMORY_LOG_SECONDS = max(60, int(os.environ.get("MEMORY_LOG_SECONDS", "600")))
SHUTDOWN_GRACE_SECONDS = float(os.environ.get("SHUTDOWN_GRACE_SECONDS", "20"))
last_memory: dict = {}


def _runtime_env() -> dict[str, str]:
    env = os.environ.copy()
    # Persistent mode is required on Render; GitHub mode exits after one day.
    env.setdefault("FLOORSHEET_ARGS", "--mode persistent")
    # Use Chromium for both browser collectors; Dockerfile installs Chromium.
    env.setdefault("MONITOR_ARGS", "--browser chrome")
    env.setdefault("TZ", "Asia/Kathmandu")
    env.setdefault("PYTHONUNBUFFERED", "1")
    # A crashed worker is restarted by the supervisor on its own (backoff), not by tearing everything down.
    env.setdefault("SUPERVISOR_RESTART_WORKERS", "1")
    env.setdefault("SHUTDOWN_GRACE_SECONDS", str(int(SHUTDOWN_GRACE_SECONDS)))
    # No idle Chromium for the homepage monitor between its once-a-minute captures (set to "persistent" to undo).
    env.setdefault("MONITOR_BROWSER_MODE", "per-cycle")
    env.setdefault("MALLOC_ARENA_MAX", "2")     # glibc: fewer per-thread arenas -> lower RSS in the Python workers
    return env


def _sweep_leftovers(why: str) -> None:
    """Kill browsers / drivers / workers that outlived their supervisor (SIGKILL, crash, OOM kill)."""
    if not ON_RENDER:
        return
    killed = procmon.kill_leftovers()
    if killed:
        log.warning("Killed %d leftover browser/worker process(es) (%s): %s", len(killed), why, killed)


def _start_engine() -> subprocess.Popen:
    if not SUPERVISOR.is_file():
        raise RuntimeError(f"Engine supervisor not found: {SUPERVISOR}")
    _sweep_leftovers("before starting the supervisor")
    log.info("Starting floorsheet + homepage supervisor")
    return subprocess.Popen(
        [sys.executable, str(SUPERVISOR)],
        cwd=str(ROOT),
        env=_runtime_env(),
        stdin=subprocess.DEVNULL,
        start_new_session=True,
    )



async def _supervise() -> None:
    global engine_process
    quick_failures = 0
    started_at = asyncio.get_running_loop().time()
    while not stopping:
        if engine_process is None or engine_process.poll() is not None:
            if engine_process is not None:
                log.error("Scraper supervisor exited with code %s; restarting soon",
                          engine_process.returncode)
                await asyncio.to_thread(_sweep_leftovers, "supervisor exited")
            lived = asyncio.get_running_loop().time() - started_at
            quick_failures = quick_failures + 1 if lived < 120 else 0
            await asyncio.sleep(min(15 * (2 ** max(quick_failures - 1, 0)), 120))   # 15s, 30s, 60s, 120s max
            if stopping:
                break
            try:
                engine_process = _start_engine()
                started_at = asyncio.get_running_loop().time()
            except Exception:
                log.exception("Could not start scraper supervisor")
                await asyncio.sleep(30)
                continue

        await asyncio.sleep(5)


async def _memory_logger() -> None:
    """One log line every MEMORY_LOG_SECONDS: RSS per role (web app, supervisor, workers, chromium, chromedriver)."""
    global last_memory
    while not stopping:
        try:
            last_memory = await asyncio.to_thread(procmon.memory_report)
            log.info(procmon.format_report(last_memory))
        except Exception:
            log.exception("memory report failed")
        await asyncio.sleep(MEMORY_LOG_SECONDS)


def _stop_process_group(proc: subprocess.Popen) -> None:
    if proc.poll() is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        proc.wait(timeout=SHUTDOWN_GRACE_SECONDS + 8)   # the supervisor's own grace period + time to SIGKILL its workers
    except subprocess.TimeoutExpired:
        log.warning("Engine did not stop gracefully; sending SIGKILL")
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        proc.wait(timeout=5)
    _sweep_leftovers("shutdown")        # workers run in their own sessions: make sure no Chromium survives


def _ipo_slot(now: datetime) -> datetime:
    """Return the current half-hour slot in Nepal time."""
    minute = 0 if now.minute < 30 else 30
    return now.replace(minute=minute, second=0, microsecond=0)


def _ensure_ipo_run_table() -> None:
    from common.db import engine
    with engine.begin() as conn:
        conn.exec_driver_sql("""
            CREATE TABLE IF NOT EXISTS ipo_collection_runs (
                slot_start TIMESTAMPTZ PRIMARY KEY,
                status TEXT NOT NULL,
                started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                finished_at TIMESTAMPTZ,
                error TEXT
            )
        """)
        conn.exec_driver_sql("DELETE FROM ipo_collection_runs WHERE slot_start < NOW() - INTERVAL '7 days'")


def _claim_ipo_slot(slot_start: datetime) -> bool:
    """Claim one slot; retry a previously failed/stale slot, not a completed one."""
    from common.db import engine
    with engine.begin() as conn:
        inserted = conn.execute(text("""
            INSERT INTO ipo_collection_runs (slot_start, status)
            VALUES (:slot, 'running')
            ON CONFLICT (slot_start) DO NOTHING
            RETURNING slot_start
        """), {"slot": slot_start}).first()
        if inserted:
            return True
        row = conn.execute(text("""
            SELECT status, started_at FROM ipo_collection_runs
            WHERE slot_start = :slot FOR UPDATE
        """), {"slot": slot_start}).first()
        if not row:
            return False
        stale = row.started_at < datetime.now(NPT) - timedelta(minutes=30)
        if row.status == "failed" or (row.status == "running" and stale):
            conn.execute(text("""
                UPDATE ipo_collection_runs SET status='running', started_at=NOW(),
                    finished_at=NULL, error=NULL WHERE slot_start=:slot
            """), {"slot": slot_start})
            return True
        return False


def _finish_ipo_slot(slot_start: datetime, status: str, error: str | None = None) -> None:
    from common.db import engine
    with engine.begin() as conn:
        conn.execute(text("""
            UPDATE ipo_collection_runs SET status=:status, finished_at=NOW(), error=:error
            WHERE slot_start=:slot
        """), {"slot": slot_start, "status": status, "error": error})


def _run_ipo_collection() -> None:
    """Run the existing IPO collector once for the current half-hour slot."""
    global ipo_last_run_at, ipo_last_status, ipo_last_error
    if not _ipo_run_lock.acquire(blocking=False):
        log.info("IPO collection already running in this process; skipping this trigger.")
        return
    try:
        _run_ipo_collection_locked()
    finally:
        _ipo_run_lock.release()


def _run_ipo_collection_locked() -> None:
    global ipo_last_run_at, ipo_last_status, ipo_last_error
    now = datetime.now(NPT)
    if not IPO_START <= now.time().replace(tzinfo=None) <= IPO_END:
        log.info("IPO collection outside 06:00–18:00 NPT; skipping.")
        return
    slot_start = _ipo_slot(now)
    try:
        _ensure_ipo_run_table()
        if not _claim_ipo_slot(slot_start):
            log.info("IPO slot %s already completed or running; skipping.", slot_start.isoformat())
            return
    except Exception:
        ipo_last_status = "database_error"
        log.exception("Could not claim IPO collection slot.")
        return
    ipo_last_run_at = now.isoformat()
    ipo_last_status = "running"
    ipo_last_error = None
    log.info("Starting ShareSansar IPO collector for slot %s", slot_start.isoformat())
    try:
        from scripts.sharesansar_ipo_news_collector import run_collection
        run_collection(delay=1.5, ai_limit=20, skip_ai=False, dry_run=False)
        _finish_ipo_slot(slot_start, "succeeded")
        ipo_last_status = "succeeded"
        log.info("IPO collector completed for slot %s", slot_start.isoformat())
    except Exception as exc:
        ipo_last_status = "failed"
        ipo_last_error = f"{type(exc).__name__}: {exc}"[:2000]
        log.exception("IPO collector failed for slot %s", slot_start.isoformat())
        try:
            _finish_ipo_slot(slot_start, "failed", ipo_last_error)
        except Exception:
            log.exception("Could not record IPO collector failure.")


def _start_ipo_scheduler() -> BackgroundScheduler:
    # ONE worker thread: two IPO jobs can never run concurrently, and no idle thread pool is kept around.
    scheduler = BackgroundScheduler(timezone=NPT, executors={"default": ThreadPoolExecutor(1)})
    scheduler.add_job(
        _run_ipo_collection,
        trigger=CronTrigger(hour="6-18", minute="0,30", timezone=NPT),
        id="sharesansar_ipo_collector",
        name="ShareSansar IPO collector (every 30 minutes, NPT)",
        max_instances=1, coalesce=True, misfire_grace_time=3600,
        replace_existing=True,
    )
    # Catch up the current slot if Render wakes/restarts during the collection window.
    now = datetime.now(NPT)
    if IPO_START <= now.time().replace(tzinfo=None) <= IPO_END:
        scheduler.add_job(
            _run_ipo_collection,
            trigger=DateTrigger(run_date=now + timedelta(seconds=5), timezone=NPT),
            id="ipo_startup_recovery", name="IPO startup recovery",
            max_instances=1, replace_existing=True,
        )
    scheduler.start()
    log.info("IPO scheduler started: every 30 minutes, 06:00–18:00 Nepal time.")
    return scheduler


@asynccontextmanager
async def lifespan(_: FastAPI):
    global engine_process, restart_task, memory_task, stopping, ipo_scheduler
    stopping = False
    try:
        engine_process = _start_engine()
    except Exception:       # keep /healthz alive; _supervise() keeps retrying
        log.exception("First start of the scraper supervisor failed")
        engine_process = None
    ipo_scheduler = _start_ipo_scheduler()
    restart_task = asyncio.create_task(_supervise())
    memory_task = asyncio.create_task(_memory_logger())
    try:
        yield
    finally:
        stopping = True
        if memory_task:
            memory_task.cancel()
            try:
                await memory_task
            except asyncio.CancelledError:
                pass
        if ipo_scheduler:
            ipo_scheduler.shutdown(wait=False)
            ipo_scheduler = None
        if restart_task:
            restart_task.cancel()
            try:
                await restart_task
            except asyncio.CancelledError:
                pass
        if engine_process:
            await asyncio.to_thread(_stop_process_group, engine_process)


app = FastAPI(title="NEPSE Data Engine", version="1.0.0", lifespan=lifespan)


@app.api_route("/", methods=["GET", "HEAD"])
async def home():
    return {
        "service": "NEPSE Data Engine",
        "status": "online",
        "health": "/healthz",
        "engine_status": "/status",
    }


@app.get("/healthz")
async def healthz():
    # UptimeRobot should ping this lightweight endpoint.
    return {"status": "ok", "service": "nepse-data-engine"}


@app.get("/status")
async def status():
    scraper_running = engine_process is not None and engine_process.poll() is None
    payload = {
        "api": "online",
        "scraper_supervisor": "running" if scraper_running else "stopped",
        "scraper_pid": engine_process.pid if scraper_running else None,
        "ipo_scheduler": "running" if ipo_scheduler and ipo_scheduler.running else "stopped",
        "ipo_last_run_at": ipo_last_run_at,
        "ipo_last_status": ipo_last_status,
        "ipo_last_error": ipo_last_error,
        "memory": last_memory or None,          # refreshed every MEMORY_LOG_SECONDS (default 600s)
    }
    healthy = scraper_running
    return JSONResponse(payload, status_code=200 if healthy else 503)
