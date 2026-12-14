#!/usr/bin/env python3
"""Single entry point that runs both NEPSE services on ONE GitHub Actions runner.

    floorsheet_scrapper.py     -> worker "floorsheet"
    nepse_homepage_monitor.py  -> worker "monitor"

Each worker is an independent OS process started with the same CLI the original
file already supports. Neither original file is imported or modified, so every
behaviour is preserved exactly: argparse, signal handlers (both need to run on a
process's MAIN thread), the scraper's SQLite lock, logging setup, exit codes, and
each worker's private `common.db` engine / connection pool.

This file is only a supervisor. It:
  * starts the floorsheet worker immediately (it sleeps/waits on its own until
    10:52 NPT exactly as before);
  * starts the monitor worker at the monitor's own SESSION_START (10:52 NPT, read
    from nepse_homepage_monitor.py) so that `--exit-when-closed` makes it stop
    after today's window instead of sleeping overnight on a billed runner;
  * prefixes each worker's log lines, passing GitHub `::workflow commands` through;
  * never lets one worker's failure stop the other; the final exit code is
    non-zero if any worker failed, so the workflow run is marked failed;
  * on SIGINT / SIGTERM (GitHub cancel / timeout) forwards SIGTERM to both
    workers, waits a grace period, then kills whatever is left (browsers included).

Environment (all optional):
  FLOORSHEET_ARGS         extra CLI args for the scraper   (default: "--mode github")
  MONITOR_ARGS            extra CLI args for the monitor   (default: "--exit-when-closed")
  MONITOR_START_NPT       "HH:MM[:SS]" NPT start of the monitor worker, or "now"
                          (default: SESSION_START parsed from the monitor file;
                           "now" is implied when MONITOR_ARGS contains --once)
  MONITOR_MAX_WAIT_MINUTES  like the scraper's --max-wait-minutes: if the monitor's start is more than
                          this many minutes away, do not start it at all (default: off, negative = off)
  SHUTDOWN_GRACE_SECONDS  grace after a stop signal before SIGKILL (default 25)
  SUPERVISOR_MAX_RUNTIME_MINUTES  stop both workers gracefully (exit 0) this many minutes after the supervisor
                          started - a hard cap on billed GitHub Actions minutes. 0 / unset = no cap.
  SUPERVISOR_RESTART_WORKERS  1 = persistent hosting (Render): a worker that exits for ANY reason while no stop was
                          requested is restarted on its own after a backoff, without touching the other worker.
                          Default 0 = one-shot CI behaviour (a failed worker is reported, never restarted).
  SUPERVISOR_RESTART_MIN_SECONDS / _MAX_SECONDS   restart backoff, doubled per quick failure (default 10 / 300)
  SUPERVISOR_STABLE_SECONDS   a worker that ran this long resets its backoff (default 600)
"""
from __future__ import annotations

import logging
import os
import re
import shlex
import signal
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, time as dtime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
NPT = ZoneInfo("Asia/Kathmandu")
FLOORSHEET_FILE = HERE / "floorsheet_scrapper.py"
MONITOR_FILE = HERE / "nepse_homepage_monitor.py"

POLL_SECONDS = 1.0
START_MARGIN_SECONDS = 2.0   # launch the monitor this long AFTER its session start (see _monitor_start)
FALLBACK_MONITOR_START = dtime(10, 52)

log = logging.getLogger("supervisor")


# --------------------------------------------------------------------------- #
# Worker bookkeeping
# --------------------------------------------------------------------------- #
@dataclass
class Worker:
    name: str
    script: Path
    args: list[str]
    start_at: datetime | None = None          # None = start immediately
    proc: subprocess.Popen | None = None
    pump: threading.Thread | None = None
    rc: int | None = None
    started: bool = False
    reported: bool = False
    env_extra: dict = field(default_factory=dict)
    launched_at: float = 0.0                  # time.monotonic() of the last launch
    restarts: int = 0
    backoff: float = 0.0
    restart_at: float | None = None

    @property
    def running(self) -> bool:
        return self.proc is not None and self.rc is None


_stop_requested = threading.Event()
_stop_signal: list[int] = []


def _on_signal(signum, _frame):
    if not _stop_requested.is_set():
        _stop_signal.append(signum)
    _stop_requested.set()


def now_npt() -> datetime:
    return datetime.now(NPT)


def gha(command: str, message: str) -> None:
    """Emit a GitHub Actions annotation (visible on the run summary page)."""
    if os.environ.get("GITHUB_ACTIONS") == "true":
        print(f"::{command}::{message}", flush=True)


# --------------------------------------------------------------------------- #
# Configuration helpers
# --------------------------------------------------------------------------- #
def _monitor_start() -> datetime | None:
    """When to launch the monitor. Default = the monitor's own SESSION_START.

    Why not launch it at once? With --exit-when-closed the monitor exits right away
    if its window has not opened yet, and without that flag it would sleep through
    the night after today's window (holding a billed runner). Launching it at its
    session start gives the exact behaviour its own one-shot CI run had.
    """
    raw = os.environ.get("MONITOR_START_NPT", "").strip().lower()
    if raw == "now":
        return None
    if raw:
        parts = [int(p) for p in raw.split(":")]
        start = dtime(*parts)
    else:
        start = FALLBACK_MONITOR_START
        try:
            text = MONITOR_FILE.read_text(encoding="utf-8", errors="replace")
            m = re.search(r"^SESSION_START\s*=\s*dt_time\(\s*(\d+)\s*,\s*(\d+)\s*\)", text, re.M)
            if m:
                start = dtime(int(m.group(1)), int(m.group(2)))
            else:
                log.warning("SESSION_START not found in %s; using %s", MONITOR_FILE.name, start)
        except OSError as exc:
            log.warning("cannot read %s (%s); using %s", MONITOR_FILE.name, exc, start)
    today = now_npt().date()
    target = datetime.combine(today, start, tzinfo=NPT) + timedelta(seconds=START_MARGIN_SECONDS)
    # Already past it (late manual dispatch)? Start now; the monitor decides on its own
    # whether the window is still open or closed and exits accordingly.
    return target if target > now_npt() else None


def _split(env_name: str, default: str) -> list[str]:
    raw = os.environ.get(env_name)
    return shlex.split(raw if raw is not None and raw.strip() != "" else default)


# --------------------------------------------------------------------------- #
# Process control
# --------------------------------------------------------------------------- #
def _pump(worker: Worker) -> None:
    """Copy the worker's output to ours, line by line, with a prefix."""
    assert worker.proc is not None and worker.proc.stdout is not None
    prefix = f"[{worker.name}] "
    try:
        for line in worker.proc.stdout:
            line = line.rstrip("\r\n")
            # GitHub workflow commands only work at the start of a line.
            sys.stdout.write((line if line.startswith("::") else prefix + line) + "\n")
            sys.stdout.flush()
    except Exception:  # never let log plumbing kill the supervisor
        log.exception("log pump for %s failed", worker.name)


def _launch(worker: Worker) -> None:
    cmd = [sys.executable, "-u", str(worker.script), *worker.args]
    env = {**os.environ, "PYTHONUNBUFFERED": "1", **worker.env_extra}
    log.info("starting worker %s: %s", worker.name, " ".join(shlex.quote(c) for c in cmd))
    try:
        worker.proc = subprocess.Popen(
            cmd, env=env,   # cwd is inherited: the workflow runs from the repo root (.env, artifacts/)
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, encoding="utf-8", errors="replace", bufsize=1,
            start_new_session=True,   # own process group: browsers die with their worker, signals are explicit
        )
    except Exception:
        log.exception("could not start worker %s", worker.name)
        worker.launched_at = time.monotonic()
        worker.rc = 127
        worker.started = True
        return
    worker.started = True
    worker.launched_at = time.monotonic()
    worker.pump = threading.Thread(target=_pump, args=(worker,), name=f"pump-{worker.name}", daemon=True)
    worker.pump.start()


def _kill_group(worker: Worker, sig: int) -> None:
    """Signal the worker's whole process group (the worker plus its browser / driver children).
    Safe to call after the worker exited: it then only reaches leftover children."""
    if worker.proc is None:
        return
    try:
        os.killpg(worker.proc.pid, sig)
    except ProcessLookupError:
        pass
    except OSError as exc:
        log.warning("signal %s to %s failed: %s", sig, worker.name, exc)


def _reap(worker: Worker) -> None:
    if worker.proc is None or worker.rc is not None:
        return
    rc = worker.proc.poll()
    if rc is None:
        return
    worker.rc = rc
    # The worker ended: make sure none of its browser / driver children linger.
    _kill_group(worker, signal.SIGKILL)
    if worker.pump is not None:
        worker.pump.join(timeout=5)


def _report_exit(worker: Worker, others: list[Worker]) -> None:
    if worker.reported or worker.rc is None:
        return
    worker.reported = True
    if worker.rc == 0:
        log.info("worker %s finished normally (exit code 0)", worker.name)
        return
    still = [o.name for o in others if o.running or (not o.started and not _stop_requested.is_set())]
    msg = f"worker '{worker.name}' exited with code {worker.rc}"
    if still:
        msg += f"; worker(s) still running and left untouched: {', '.join(still)}"
    log.critical(msg)
    gha("error", f"NEPSE supervisor: {msg}")


def _maybe_restart(w: Worker, min_s: float, max_s: float, stable_s: float) -> None:
    """Persistent hosting only: bring a dead worker back after an exponential backoff.
    The worker's process group was already SIGKILLed by _reap, so no browser from the old run survives."""
    now = time.monotonic()
    if w.rc is None:
        if w.proc is not None and w.backoff and now - w.launched_at >= stable_s:
            w.backoff = 0.0                         # it has been healthy for a while: forgive earlier crashes
        return
    if w.restart_at is None:
        if now - w.launched_at >= stable_s:
            w.backoff = 0.0
        w.backoff = min_s if not w.backoff else min(w.backoff * 2, max_s)
        w.restart_at = now + w.backoff
        log.warning("worker %s exited with code %s after %.0fs; restarting in %.0fs (restart #%d)",
                    w.name, w.rc, now - w.launched_at, w.backoff, w.restarts + 1)
    elif now >= w.restart_at:
        w.restarts += 1
        w.proc = w.pump = w.rc = w.restart_at = None
        w.started = w.reported = False
        w.start_at = None                           # relaunch at once; the worker waits for its own session itself


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #
def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s UTC | supervisor | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    logging.Formatter.converter = time.gmtime

    for path in (FLOORSHEET_FILE, MONITOR_FILE):
        if not path.is_file():
            log.critical("missing %s (main.py must sit in the same folder as both service files)", path)
            return 2

    grace = float(os.environ.get("SHUTDOWN_GRACE_SECONDS", "25"))
    max_runtime = float(os.environ.get("SUPERVISOR_MAX_RUNTIME_MINUTES", "0") or 0) * 60
    began, capped = time.monotonic(), False
    restart_on = os.environ.get("SUPERVISOR_RESTART_WORKERS", "0").strip().lower() in ("1", "true", "yes", "on")
    r_min = float(os.environ.get("SUPERVISOR_RESTART_MIN_SECONDS", "10"))
    r_max = float(os.environ.get("SUPERVISOR_RESTART_MAX_SECONDS", "300"))
    r_stable = float(os.environ.get("SUPERVISOR_STABLE_SECONDS", "600"))
    workers = [
        Worker("floorsheet", FLOORSHEET_FILE, _split("FLOORSHEET_ARGS", "--mode github")),
        Worker("monitor", MONITOR_FILE, _split("MONITOR_ARGS", "--exit-when-closed")),
    ]
    # `--once` means "capture now and exit": no reason to wait for the session start.
    workers[1].start_at = None if "--once" in workers[1].args else _monitor_start()
    mon = workers[1]
    guard = os.environ.get("MONITOR_MAX_WAIT_MINUTES", "").strip()
    if guard and mon.start_at is not None and float(guard) >= 0:
        lead = (mon.start_at - now_npt()).total_seconds() / 60
        if lead > float(guard):
            msg = (f"monitor not started: its session begins in {lead:.0f} min "
                   f"(limit {float(guard):g} min), so the runner is not kept waiting for it")
            log.warning(msg)
            gha("warning", f"NEPSE supervisor: {msg}")
            mon.started, mon.rc, mon.reported = True, 0, True
    log.info("now %s NPT | floorsheet starts now | monitor starts %s",
             now_npt().strftime("%Y-%m-%d %H:%M:%S"),
             workers[1].start_at.strftime("%H:%M:%S NPT") if workers[1].start_at else "now")

    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)

    try:
        while not _stop_requested.is_set():
            if max_runtime and time.monotonic() - began >= max_runtime:
                capped = True
                log.warning("runtime cap of %.0f minutes reached: stopping workers gracefully", max_runtime / 60)
                gha("warning", f"NEPSE supervisor: runtime cap of {max_runtime / 60:.0f} minutes reached")
                _stop_requested.set()
                break
            for w in workers:
                if not w.started and (w.start_at is None or now_npt() >= w.start_at):
                    _launch(w)
                _reap(w)
                _report_exit(w, [o for o in workers if o is not w])
                if restart_on and not _stop_requested.is_set():
                    _maybe_restart(w, r_min, r_max, r_stable)
            if not restart_on and all(w.started and w.rc is not None for w in workers):
                break
            _stop_requested.wait(POLL_SECONDS)
    finally:
        # Reached on normal completion (nothing left to stop) and on a stop signal.
        if _stop_requested.is_set():
            names = {signal.SIGINT: "SIGINT", signal.SIGTERM: "SIGTERM"}
            log.warning("%s received: asking workers to shut down cleanly (grace %.0fs)",
                        names.get(_stop_signal[0], "signal") if _stop_signal else "stop", grace)
            for w in workers:
                if w.running:
                    _kill_group(w, signal.SIGTERM)   # both workers handle SIGTERM gracefully
            deadline = time.monotonic() + grace
            while time.monotonic() < deadline and any(w.running for w in workers):
                for w in workers:
                    _reap(w)
                time.sleep(0.2)
            for w in workers:
                if w.running:
                    log.error("worker %s did not stop within %.0fs; killing it", w.name, grace)
                    _kill_group(w, signal.SIGKILL)
                    try:
                        w.proc.wait(timeout=5)
                    except Exception:
                        pass
                _reap(w)
        for w in workers:       # no stragglers, ever (also covers an unexpected exception in the loop)
            if w.proc is not None and w.proc.poll() is None:
                _kill_group(w, signal.SIGKILL)
                try:
                    w.proc.wait(timeout=5)
                except Exception:
                    pass
            _reap(w)

    failed = [w for w in workers if w.rc not in (0, None)]
    unstarted = [w for w in workers if not w.started]
    for w in workers:
        log.info("summary: %-10s %s", w.name, "not started" if not w.started else f"exit code {w.rc}")
    if capped:
        return 0
    if _stop_requested.is_set():
        return 130 if failed or unstarted else 0
    if failed:
        gha("error", "NEPSE services finished with failures: " + ", ".join(f"{w.name}={w.rc}" for w in failed))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())