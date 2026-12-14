"""Supervisor tests with throw-away dummy worker scripts (no browser, no database, no network)."""
import os
import signal
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
import main as sup  # noqa: E402  (scripts/main.py)


def test_runtime_cap_stops_workers_gracefully_with_exit_0(tmp_path):
    d = tmp_path / "scripts"; d.mkdir()
    (d / "main.py").write_text((ROOT / "scripts" / "main.py").read_text())
    for name in ("floorsheet_scrapper.py", "nepse_homepage_monitor.py"):
        (d / name).write_text("import signal, sys, time\nSESSION_START = None\n"
                              "signal.signal(signal.SIGTERM, lambda *a: sys.exit(0))\nwhile True: time.sleep(0.2)\n")
    env = {**os.environ, "SUPERVISOR_MAX_RUNTIME_MINUTES": "0.05", "MONITOR_START_NPT": "now",
           "FLOORSHEET_ARGS": "--y", "MONITOR_ARGS": "--x", "SHUTDOWN_GRACE_SECONDS": "5"}
    p = subprocess.run([sys.executable, str(d / "main.py")], env=env, cwd=tmp_path, capture_output=True, text=True, timeout=30)
    assert p.returncode == 0, p.stdout + p.stderr
    assert "runtime cap" in p.stdout + p.stderr


def test_backoff_doubles_resets_and_relaunches():
    w = sup.Worker("x", Path("x.py"), [])
    w.started, w.rc, w.launched_at = True, 1, time.monotonic()       # just crashed after ~0s
    sup._maybe_restart(w, 10, 80, 600)
    assert w.backoff == 10 and w.restart_at is not None
    w.restart_at = time.monotonic() - 1                               # backoff elapsed
    sup._maybe_restart(w, 10, 80, 600)
    assert (w.started, w.rc, w.proc, w.restarts) == (False, None, None, 1)

    for expected in (20, 40, 80, 80):                                 # quick failures: doubles up to the cap
        w.started, w.rc, w.launched_at = True, 1, time.monotonic()
        sup._maybe_restart(w, 10, 80, 600)
        assert w.backoff == expected
        w.restart_at = time.monotonic() - 1
        sup._maybe_restart(w, 10, 80, 600)

    w.started, w.rc, w.launched_at = True, 1, time.monotonic() - 700  # it had been stable for a long time
    sup._maybe_restart(w, 10, 80, 600)
    assert w.backoff == 10


def test_running_worker_is_left_alone_and_forgiven_when_stable():
    w = sup.Worker("x", Path("x.py"), [])
    w.proc, w.rc, w.backoff, w.launched_at = object(), None, 40, time.monotonic() - 700
    sup._maybe_restart(w, 10, 80, 600)
    assert w.backoff == 0 and w.restart_at is None


@pytest.mark.skipif(not hasattr(os, "killpg"), reason="POSIX only")
def test_end_to_end_crashing_worker_restarts_other_keeps_running_and_sigterm_is_clean(tmp_path):
    """Real supervisor process with two dummy workers: 'floorsheet' always crashes, 'monitor' runs until told to stop."""
    d = tmp_path / "scripts"
    d.mkdir()
    (d / "main.py").write_text((ROOT / "scripts" / "main.py").read_text())
    (d / "floorsheet_scrapper.py").write_text(textwrap.dedent("""
        import sys, time, pathlib
        pathlib.Path(__file__).with_name("fs_starts.txt").open("a").write("x\\n")
        sys.exit(3)
    """))
    (d / "nepse_homepage_monitor.py").write_text(textwrap.dedent("""
        import signal, sys, time, pathlib
        SESSION_START = None
        pathlib.Path(__file__).with_name("mon_starts.txt").open("a").write("x\\n")
        signal.signal(signal.SIGTERM, lambda *a: (pathlib.Path(__file__).with_name("mon_clean_stop.txt").write_text("ok"), sys.exit(0)))
        while True: time.sleep(0.2)
    """))
    env = {**os.environ, "SUPERVISOR_RESTART_WORKERS": "1", "SUPERVISOR_RESTART_MIN_SECONDS": "1",
           "SUPERVISOR_RESTART_MAX_SECONDS": "2", "MONITOR_START_NPT": "now", "MONITOR_ARGS": "--x",
           "FLOORSHEET_ARGS": "--y", "SHUTDOWN_GRACE_SECONDS": "5"}
    p = subprocess.Popen([sys.executable, str(d / "main.py")], env=env, cwd=tmp_path,
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True)
    time.sleep(9)
    assert p.poll() is None, "supervisor must keep running while a worker keeps crashing"
    p.send_signal(signal.SIGTERM)
    out, _ = p.communicate(timeout=20)
    fs_starts = (d / "fs_starts.txt").read_text().count("x")
    assert fs_starts >= 3, out                                        # crashed worker was restarted several times
    assert (d / "mon_starts.txt").read_text().count("x") == 1, out     # healthy worker never restarted
    assert (d / "mon_clean_stop.txt").exists(), out                    # got SIGTERM and stopped itself
    assert p.returncode in (0, 130), out
