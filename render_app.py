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
from contextlib import asynccontextmanager
from datetime import datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger
from sqlalchemy import text

from fastapi import FastAPI
from fastapi.responses import JSONResponse

ROOT = Path(__file__).resolve().parent
SUPERVISOR = ROOT / "scripts" / "main.py"
log = logging.getLogger("render_app")

engine_process: subprocess.Popen | None = None
signal_process: subprocess.Popen | None = None
restart_task: asyncio.Task | None = None
stopping = False

NPT = ZoneInfo("Asia/Kathmandu")
IPO_START = time(6, 0)
IPO_END = time(18, 0)
ipo_scheduler: BackgroundScheduler | None = None
ipo_last_run_at: str | None = None
ipo_last_status = "not_started"
ipo_last_error: str | None = None


def _runtime_env() -> dict[str, str]:
    env = os.environ.copy()
    # Persistent mode is required on Render; GitHub mode exits after one day.
    env.setdefault("FLOORSHEET_ARGS", "--mode persistent")
    # Use Chromium for both browser collectors; Dockerfile installs Chromium.
    env.setdefault("MONITOR_ARGS", "--browser chrome")
    env.setdefault("TZ", "Asia/Kathmandu")
    env.setdefault("PYTHONUNBUFFERED", "1")
    return env


def _start_engine() -> subprocess.Popen:
    if not SUPERVISOR.is_file():
        raise RuntimeError(f"Engine supervisor not found: {SUPERVISOR}")
    log.info("Starting floorsheet + homepage supervisor")
    return subprocess.Popen(
        [sys.executable, str(SUPERVISOR)],
        cwd=str(ROOT),
        env=_runtime_env(),
        stdin=subprocess.DEVNULL,
        start_new_session=True,
    )


def _start_signal_calculator() -> subprocess.Popen:
    script = ROOT / "signal_calculator" / "Signal_calculator.py"
    if not script.is_file():
        raise RuntimeError(f"Signal calculator not found: {script}")
    log.info("Starting technical signal calculator in persistent mode")
    return subprocess.Popen(
        [sys.executable, str(script), "--run"],
        cwd=str(ROOT),
        env=_runtime_env(),
        stdin=subprocess.DEVNULL,
        start_new_session=True,
    )


async def _supervise() -> None:
    global engine_process, signal_process
    while not stopping:
        if engine_process is None or engine_process.poll() is not None:
            if engine_process is not None:
                log.error("Scraper supervisor exited with code %s; restarting in 15 seconds",
                          engine_process.returncode)
            await asyncio.sleep(15)
            if stopping:
                break
            try:
                engine_process = _start_engine()
            except Exception:
                log.exception("Could not start scraper supervisor")
                await asyncio.sleep(30)
                continue

        if signal_process is None or signal_process.poll() is not None:
            if signal_process is not None:
                log.error("Signal calculator exited with code %s; restarting in 15 seconds",
                          signal_process.returncode)
            await asyncio.sleep(15)
            if stopping:
                break
            try:
                signal_process = _start_signal_calculator()
            except Exception:
                log.exception("Could not start signal calculator")
                await asyncio.sleep(30)
                continue
        await asyncio.sleep(5)


def _stop_process_group(proc: subprocess.Popen) -> None:
    if proc.poll() is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        proc.wait(timeout=30)
    except subprocess.TimeoutExpired:
        log.warning("Engine did not stop gracefully; sending SIGKILL")
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        proc.wait(timeout=5)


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
    scheduler = BackgroundScheduler(timezone=NPT)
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
    global engine_process, signal_process, restart_task, stopping, ipo_scheduler
    stopping = False
    engine_process = _start_engine()
    signal_process = _start_signal_calculator()
    ipo_scheduler = _start_ipo_scheduler()
    restart_task = asyncio.create_task(_supervise())
    try:
        yield
    finally:
        stopping = True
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
        if signal_process:
            await asyncio.to_thread(_stop_process_group, signal_process)


app = FastAPI(title="NEPSE Data Engine", version="1.0.0", lifespan=lifespan)


@app.get("/")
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
    signal_running = signal_process is not None and signal_process.poll() is None
    payload = {
        "api": "online",
        "scraper_supervisor": "running" if scraper_running else "stopped",
        "signal_calculator": "running" if signal_running else "stopped",
        "scraper_pid": engine_process.pid if scraper_running else None,
        "signal_pid": signal_process.pid if signal_running else None,
        "ipo_scheduler": "running" if ipo_scheduler and ipo_scheduler.running else "stopped",
        "ipo_last_run_at": ipo_last_run_at,
        "ipo_last_status": ipo_last_status,
        "ipo_last_error": ipo_last_error,
    }
    healthy = scraper_running and signal_running
    return JSONResponse(payload, status_code=200 if healthy else 503)
