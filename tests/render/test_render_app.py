"""Render entry-point tests: health, supervision, scheduler compatibility, graceful shutdown.
Database parts need TEST_DATABASE_URL (see tests/ipo). No website, browser or AI is contacted."""
import inspect
import os
import sys
import textwrap
import time
from datetime import datetime, time as dtime
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
TEST_DB = os.environ.get("TEST_DATABASE_URL")
os.environ["DATABASE_URL"] = TEST_DB or "postgresql://nobody:nopass@127.0.0.1:1/none"
os.environ["FREELLM_API_KEY"] = "test-key"
os.environ["MEMORY_LOG_SECONDS"] = "60"

from fastapi.testclient import TestClient  # noqa: E402

import render_app  # noqa: E402
from scripts import sharesansar_ipo_news_collector as ipo  # noqa: E402

needs_db = pytest.mark.skipif(not TEST_DB, reason="set TEST_DATABASE_URL")


def test_scheduler_call_matches_collector_signature():
    """The exact call render_app makes must bind: this was a TypeError (ai_limit) before."""
    inspect.signature(ipo.run_collection).bind(delay=1.5, ai_limit=20, skip_ai=False, dry_run=False)
    src = inspect.getsource(render_app._run_ipo_collection_locked)
    assert "run_collection(delay=1.5, ai_limit=20, skip_ai=False, dry_run=False)" in src


def test_single_worker_thread_scheduler_and_jobs():
    sched = render_app._start_ipo_scheduler()
    try:
        assert sched.running
        assert sched.get_job("sharesansar_ipo_collector").max_instances == 1
        assert sched._executors["default"]._pool._max_workers == 1
    finally:
        sched.shutdown(wait=False)


@pytest.fixture
def app_with_dummy_supervisor(tmp_path, monkeypatch):
    dummy = tmp_path / "dummy_supervisor.py"
    dummy.write_text(textwrap.dedent("""
        import signal, sys, time
        signal.signal(signal.SIGTERM, lambda *a: sys.exit(0))
        while True: time.sleep(0.2)
    """))
    monkeypatch.setattr(render_app, "SUPERVISOR", dummy)
    monkeypatch.setattr(render_app, "_start_ipo_scheduler", lambda: type("S", (), {"running": True, "shutdown": lambda self, wait=False: None})())
    return render_app.app


def test_health_status_memory_and_graceful_shutdown(app_with_dummy_supervisor):
    with TestClient(app_with_dummy_supervisor) as client:
        assert client.get("/healthz").json()["status"] == "ok"
        time.sleep(1.5)
        st = client.get("/status")
        assert st.status_code == 200 and st.json()["scraper_supervisor"] == "running"
        proc = render_app.engine_process
        assert proc.poll() is None
    assert proc.poll() is not None, "supervisor child must be stopped when the app shuts down"
    assert proc.returncode == 0, "SIGTERM was honoured (graceful), not SIGKILL"


def test_supervisor_that_dies_is_restarted(app_with_dummy_supervisor, monkeypatch):
    monkeypatch.setattr(render_app.asyncio, "sleep", _fast_sleep(render_app.asyncio.sleep))
    with TestClient(app_with_dummy_supervisor) as client:
        time.sleep(1)
        first = render_app.engine_process
        first.kill()
        deadline = time.time() + 15
        while time.time() < deadline and (render_app.engine_process is first or render_app.engine_process.poll() is not None):
            time.sleep(0.3)
        assert render_app.engine_process is not first and render_app.engine_process.poll() is None
        assert client.get("/healthz").status_code == 200


def _fast_sleep(real):
    async def sleep(seconds, *a, **k):
        return await real(min(seconds, 0.2), *a, **k)
    return sleep


def test_failed_first_start_keeps_health_endpoint_alive(monkeypatch):
    monkeypatch.setattr(render_app, "SUPERVISOR", Path("/nonexistent/supervisor.py"))
    monkeypatch.setattr(render_app, "_start_ipo_scheduler", lambda: type("S", (), {"running": True, "shutdown": lambda self, wait=False: None})())
    with TestClient(render_app.app) as client:
        assert client.get("/healthz").status_code == 200
        assert client.get("/status").status_code == 503


@needs_db
def test_ipo_job_end_to_end_through_scheduler_function_and_no_overlap(monkeypatch):
    """_run_ipo_collection -> slot claim -> real run_collection (website replaced by an empty listing)."""
    from bs4 import BeautifulSoup
    monkeypatch.setattr(render_app, "IPO_START", dtime(0, 0))
    monkeypatch.setattr(render_app, "IPO_END", dtime(23, 59, 59))
    monkeypatch.setattr(ipo.IpoAlertCollector, "get", lambda self, url: BeautifulSoup("<html></html>", "html.parser"))
    render_app._run_ipo_collection()
    assert render_app.ipo_last_status == "succeeded", render_app.ipo_last_error
    first_run = render_app.ipo_last_run_at

    from common.db import engine
    from sqlalchemy import text
    with engine.connect() as c:
        assert c.execute(text("SELECT status FROM ipo_collection_runs")).scalars().all() == ["succeeded"]

    render_app._run_ipo_collection()                         # same half-hour slot: not run twice
    assert render_app.ipo_last_run_at == first_run

    assert render_app._ipo_run_lock.acquire(blocking=False)  # a concurrent trigger is refused immediately
    try:
        render_app.ipo_last_status = "sentinel"
        render_app._run_ipo_collection()
        assert render_app.ipo_last_status == "sentinel"
    finally:
        render_app._ipo_run_lock.release()
    with engine.begin() as c:
        c.exec_driver_sql("DROP TABLE IF EXISTS ipo_collection_runs")
        c.exec_driver_sql("DROP TABLE IF EXISTS ipo_alerts")
