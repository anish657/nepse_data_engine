"""Browser option / lifecycle / process-helper tests. A fake WebDriver stands in for Chromium: no browser, network or
database is used. (The real Chromium memory saving cannot be measured here - see OPTIMIZATION.md.)"""
import os
import signal
import subprocess
import sys
import time
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(ROOT / "scripts")]
os.environ.setdefault("DATABASE_URL", "postgresql://nobody:nopass@127.0.0.1:1/none")

from common import chrome_flags, procmon  # noqa: E402
import nepse_homepage_monitor as mon     # noqa: E402
import floorsheet_scrapper as fs         # noqa: E402


class FakeOptions:
    def __init__(self):
        self.args, self.caps, self.exp = [], {}, {}
        self.page_load_strategy = None
    def add_argument(self, a): self.args.append(a)
    def set_capability(self, k, v): self.caps[k] = v
    def add_experimental_option(self, k, v): self.exp[k] = v


class FakeDriver:
    instances = []
    def __init__(self, options=None):
        self.options, self.quit_calls = options, 0
        FakeDriver.instances.append(self)
    def execute_cdp_cmd(self, *a, **k): pass
    def set_page_load_timeout(self, *_): pass
    def quit(self): self.quit_calls += 1


@pytest.fixture(autouse=True)
def _reset():
    FakeDriver.instances.clear()


def test_lean_flags_applied_and_kill_switch(monkeypatch):
    o = FakeOptions(); chrome_flags.apply_lean_args(o)
    assert "--renderer-process-limit=1" in o.args and "--disable-extensions" in o.args and "--disable-breakpad" in o.args
    monkeypatch.setenv("NEPSE_CHROME_LEAN", "0")
    o2 = FakeOptions(); chrome_flags.apply_lean_args(o2)
    assert o2.args == []


def test_floorsheet_driver_keeps_original_switches_and_adds_lean_ones(monkeypatch):
    monkeypatch.setattr(fs, "Options", FakeOptions)
    monkeypatch.setattr(fs.webdriver, "Chrome", FakeDriver)
    d = fs.build_driver()
    a = d.options.args
    for original in ("--headless=new", "--no-sandbox", "--disable-dev-shm-usage", "--window-size=1920,1080",
                     "--disable-blink-features=AutomationControlled"):
        assert original in a
    assert "--renderer-process-limit=1" in a
    assert d.options.page_load_strategy == "eager"
    assert d.options.exp["prefs"] == {"profile.managed_default_content_settings.images": 2}
    assert "goog:loggingPrefs" not in d.options.caps                 # no performance log outside --probe-provider


def test_monitor_driver_has_no_unbounded_network_log_by_default(monkeypatch):
    monkeypatch.setattr(mon, "ChromeOptions", FakeOptions)
    monkeypatch.setattr(mon.webdriver, "Chrome", FakeDriver)
    d = mon.make_driver(browser="chrome")
    assert d.options.caps["goog:loggingPrefs"] == {"browser": "SEVERE"}
    assert "--renderer-process-limit=1" in d.options.args and "--window-size=1440,1000" in d.options.args
    monkeypatch.setattr(mon, "DIAG_PERF_LOG", True)
    assert mon.make_driver(browser="chrome").options.caps["goog:loggingPrefs"]["performance"] == "ALL"


def test_floorsheet_browser_close_quits_driver_and_survives_errors(monkeypatch):
    b = fs.Browser(); b.driver = FakeDriver()
    drv = b.driver
    b.close()
    assert drv.quit_calls == 1 and b.driver is None
    class Broken(FakeDriver):
        def quit(self): raise RuntimeError("chrome already dead")
    b.driver = Broken(); b.close()
    assert b.driver is None                                         # never left half-closed
    b.close()                                                       # idempotent


def test_monitor_session_per_cycle_vs_persistent():
    def factory(**kw): return FakeDriver()
    per = mon.BrowserSession(factory=factory, browser="chrome", per_cycle=True)
    first = per.ensure(); per.release_after_cycle()
    assert first.quit_calls == 1 and per.driver is None
    assert per.ensure() is not first                                # fresh browser for the next cycle
    keep = mon.BrowserSession(factory=factory, browser="chrome", per_cycle=False)
    d = keep.ensure(); keep.release_after_cycle()
    assert d.quit_calls == 0 and keep.driver is d                   # persistent mode unchanged
    keep.quit(); assert d.quit_calls == 1


RAW = {"index_value": "2,615.40", "point_change": "12.50", "percent_change": "0.48",
       "market_datetime": "2026-12-13 | 12:30:00", "market_status": "Open",
       "summary": ["Total Turnover Rs: 2,516,510,704.32", "Total Traded Shares 5,123,456"],
       "advances_count": "120", "declines_count": "80", "unchanged_count": "10", "source_url": mon.HOME_URL}


class FakeWriter:
    def __init__(self): self.rows = []
    def upsert(self, data, captured_at): self.rows.append(mon.PostgresWriter.build_params(data, captured_at))


def test_monitor_cycle_regression_success_writes_values_failure_keeps_previous(monkeypatch):
    monkeypatch.setattr(mon, "open_and_extract", lambda driver: dict(RAW))
    w, s = FakeWriter(), mon.BrowserSession(factory=lambda **k: FakeDriver(), browser="chrome", per_cycle=True)
    assert mon.capture_once(s, w, sleep=lambda *_: None).ok
    row = w.rows[0]
    assert row["index_value"] == Decimal("2615.40") and row["total_turnover"] == Decimal("2516510704.32")
    assert row["advances_count"] == 120 and row["net_advances"] == 40 and row["total_traded_shares"] == 5123456

    def bad(driver): raise mon.ScrapeError(mon.FailureKind.SELECTOR_MISSING, "no index")
    monkeypatch.setattr(mon, "open_and_extract", bad)
    monkeypatch.setattr(mon, "collect_diagnostics", lambda *a, **k: None)
    res = mon.capture_once(s, w, sleep=lambda *_: None)
    assert not res.ok and len(w.rows) == 1                          # nothing written: previous DB row preserved

    monkeypatch.setattr(mon, "open_and_extract", lambda d: {**RAW, "index_value": "9"})   # implausible index
    assert not mon.capture_once(s, w, sleep=lambda *_: None).ok and len(w.rows) == 1


def test_monitor_diagnostics_are_small_and_pruned(tmp_path, monkeypatch):
    monkeypatch.setattr(mon, "DIAG_DIR", tmp_path)
    class D(FakeDriver):
        current_url, title = "https://x", "t"
        page_source = "<html>" + "x" * 50000 + "</html>"
        def execute_script(self, *_): return ""
        def get_log(self, *_): return []
        def save_screenshot(self, p): Path(p).write_bytes(b"png")
    for _ in range(14):
        mon.collect_diagnostics(D(), mon.FailureKind.NAVIGATION, "x"); time.sleep(0.01)
    names = {p.suffix for p in tmp_path.iterdir()}
    assert names == {".json"}, "no HTML / screenshot unless NEPSE_DIAG_FULL=1"
    assert len(list(tmp_path.glob("*.json"))) <= mon.DIAG_KEEP_LAST


def test_monitor_stop_signal_stops_loop_and_quits_browser(monkeypatch):
    monkeypatch.setattr(mon, "STOP", False)
    s = mon.BrowserSession(factory=lambda **k: FakeDriver(), browser="chrome")
    drv = s.ensure()
    mon.stop_handler(signal.SIGTERM, None)
    assert mon.STOP is True
    s.quit(); assert drv.quit_calls == 1
    monkeypatch.setattr(mon, "STOP", False)


# --------------------------------------------------------------------------- /proc helpers
@pytest.mark.skipif(not procmon.available(), reason="needs /proc")
def test_memory_report_roles_and_orphan_sweep():
    # fake 'chromedriver' child (a sleep started under that name) and an unrelated orphan with the same name
    child = subprocess.Popen(["bash", "-c", "exec -a chromedriver_nepsetest sleep 60"])
    orphan_launcher = subprocess.Popen(["bash", "-c", "(setsid bash -c 'exec -a chromium_nepsetest sleep 60' &) ; sleep 0.2"])
    orphan_launcher.wait()
    time.sleep(0.5)
    try:
        rep = procmon.memory_report()
        assert rep["roles"]["chromedriver"]["processes"] >= 1
        assert rep["roles"]["web_app"]["processes"] == 1 and rep["child_processes"] >= 1
        assert rep["orphan_browser_processes"] >= 1
        assert "orphan_browsers=" in procmon.format_report(rep)
        marks = ("chromedriver_nepsetest", "chromium_nepsetest")      # never touch a developer's real Chrome
        killed = procmon.kill_leftovers(markers=marks)
        assert child.pid in killed
        child.wait(timeout=5)
        time.sleep(0.5)
        assert procmon.memory_report()["orphan_browser_processes"] == 0
    finally:
        procmon.kill_leftovers(markers=("chromedriver_nepsetest", "chromium_nepsetest"))
        if child.poll() is None:
            child.kill()
