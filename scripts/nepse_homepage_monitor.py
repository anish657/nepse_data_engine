#!/usr/bin/env python3
"""NEPSE Homepage Market Monitor (homepage only).

Reads market indicators from https://www.nepalstock.com.np/ and UPSERTs one
current-state row into PostgreSQL table market_index_current. No floorsheet
page, floorsheet records, SQLite database, or historical snapshots are used.

Project requirement: common/db.py must expose SessionLocal and
close_database_connection, as used by the existing project scraper.

Collection flow (one cycle):
    open homepage -> wait for *rendered* index (not just the element)
    -> extract -> validate -> normalise -> UPSERT -> log
Every failure is classified (see FailureKind), diagnostics are written to
NEPSE_DIAG_DIR, and the previous database row is left untouched.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import signal
import sys
import time
from dataclasses import dataclass
from datetime import datetime, time as dt_time, timedelta
from decimal import Decimal, InvalidOperation
from enum import Enum
from pathlib import Path
from zoneinfo import ZoneInfo

# Match the project import layout used by the existing scraper.
_PROJECT_PARENT = Path(__file__).resolve().parents[1]
if str(_PROJECT_PARENT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_PARENT))

from common.chrome_flags import apply_lean_args
from selenium import webdriver
from selenium.common.exceptions import (
    InvalidSessionIdException,
    TimeoutException,
    WebDriverException,
)
from selenium.webdriver.chrome.options import Options as ChromeOptions
from selenium.webdriver.firefox.options import Options as FirefoxOptions
from sqlalchemy import text

# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
HOME_URL = "https://www.nepalstock.com.np/"
EXPECTED_HOST = "nepalstock.com.np"
NPT = ZoneInfo("Asia/Kathmandu")

# NEPSE trades Sunday-Thursday. Python weekday(): Mon=0 ... Sun=6.
# NEPSE trades Sunday–Friday. Saturday is the weekly holiday.
TRADING_WEEKDAYS = frozenset({6, 0, 1, 2, 3, 4})
SESSION_START = dt_time(10, 52)  # begin before the pre-open publication window
SESSION_END = dt_time(15, 5)     # allow final post-close homepage update

PAGE_LOAD_TIMEOUT = 35           # hard cap for driver.get()
WAIT_FOR_INDEX_SECONDS = 25      # time for the SPA to render after navigation
WAIT_POLL_SECONDS = 0.5
MAX_ATTEMPTS_PER_CYCLE = 3       # bounded, never an infinite retry loop
BACKOFF_SECONDS = (2.0, 5.0)     # delays between attempts within a cycle
RESTART_BROWSER_AFTER = 3        # consecutive failed cycles before new Chrome
DEFAULT_MAX_CONSECUTIVE_FAILURES = 20  # cycles; 0 disables the circuit breaker
DIAG_KEEP_LAST = 10              # diagnostic bundles kept on disk (Render's disk is small)
DIAG_FULL = os.environ.get("NEPSE_DIAG_FULL", "0").strip().lower() in ("1", "true", "yes", "on")   # also save page HTML + screenshot
DIAG_PERF_LOG = os.environ.get("NEPSE_DIAG_PERF", "0").strip().lower() in ("1", "true", "yes", "on")  # Chrome network log (grows in memory)
DIAG_DIR = Path(os.environ.get("NEPSE_DIAG_DIR", "artifacts/nepse_diagnostics"))

# CSS selectors in ONE place so a DOM change is a one-line fix.
SEL_INDEX = ".index__points--point"
SEL_CHANGE = ".index__points--change"
SEL_PERCENT = ".index__points--changepercent"
SEL_DATETIME = ".index__market--date"
SEL_STATUS = ".index__market--status"
SEL_SUMMARY = ".index__points--summary span"
SEL_ADVANCES = ".index__chart--advances a"
SEL_DECLINES = ".index__chart--declines a"
SEL_UNCHANGED = ".index__chart--unchanged a"

# Plausibility bounds used by validation.
INDEX_MIN, INDEX_MAX = Decimal("100"), Decimal("50000")
MAX_ABS_PERCENT = Decimal("20")

CHALLENGE_MARKERS = (
    "just a moment", "checking your browser", "attention required",
    "cloudflare", "access denied", "captcha", "verify you are human",
    "403 forbidden", "502 bad gateway", "503 service", "504 gateway",
    "service unavailable", "request blocked", "too many requests",
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s NPT | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logging.Formatter.converter = lambda *a: datetime.fromtimestamp(a[-1], NPT).timetuple()
log = logging.getLogger("nepse_homepage_monitor")
STOP = False


# --------------------------------------------------------------------------- #
# Errors
# --------------------------------------------------------------------------- #
class FailureKind(str, Enum):
    NAVIGATION = "navigation"            # driver.get/refresh failed, chrome-error://
    CHALLENGE = "challenge_or_error"     # bot-protection / HTTP error page
    SPA_NOT_RENDERED = "spa_not_rendered"  # shell loaded, app never rendered
    SELECTOR_MISSING = "selector_missing"  # app rendered, index element absent
    DATA_INVALID = "data_invalid"        # extracted values failed validation
    BROWSER = "browser_session"          # Chrome / driver died
    DATABASE = "database"


RETRYABLE = {FailureKind.NAVIGATION, FailureKind.SPA_NOT_RENDERED, FailureKind.BROWSER}


class MonitorError(Exception):
    def __init__(self, kind: FailureKind, message: str):
        super().__init__(f"[{kind.value}] {message}")
        self.kind = kind
        self.message = message


class ScrapeError(MonitorError):
    pass


class DataValidationError(MonitorError):
    def __init__(self, message: str):
        super().__init__(FailureKind.DATA_INVALID, message)


class DatabaseWriteError(MonitorError):
    def __init__(self, message: str):
        super().__init__(FailureKind.DATABASE, message)


# --------------------------------------------------------------------------- #
# Time helpers / scheduling
# --------------------------------------------------------------------------- #
def now_npt() -> datetime:
    return datetime.now(NPT)


def stop_handler(_signum, _frame):
    global STOP
    STOP = True
    log.warning("Shutdown requested; finishing current operation...")


def is_trading_day(moment: datetime) -> bool:
    return moment.weekday() in TRADING_WEEKDAYS


def next_session_start(now: datetime) -> datetime:
    """Return `now` if inside a session window, else the next window's start."""
    for offset in range(8):
        day = (now + timedelta(days=offset)).date()
        probe = datetime.combine(day, dt_time(12, 0), tzinfo=NPT)
        if not is_trading_day(probe):
            continue
        start = datetime.combine(day, SESSION_START, tzinfo=NPT)
        end = datetime.combine(day, SESSION_END, tzinfo=NPT)
        if now <= end:
            return max(now, start)
    raise RuntimeError("No trading day found in the next 8 days")  # unreachable


def session_end_for(moment: datetime) -> datetime:
    return datetime.combine(moment.date(), SESSION_END, tzinfo=NPT)


def sleep_until(target: datetime):
    while not STOP:
        remaining = (target - now_npt()).total_seconds()
        if remaining <= 0:
            return
        time.sleep(min(remaining, 5))


# --------------------------------------------------------------------------- #
# Parsing & validation
# --------------------------------------------------------------------------- #
def parse_number(value: str | None, *, signed: bool = False) -> Decimal | None:
    if not value:
        return None
    cleaned = value.replace("\u00a0", " ").replace("\u2212", "-")  # unicode minus
    pattern = r"[-+]?\s*\d[\d,]*(?:\.\d+)?" if signed else r"\d[\d,]*(?:\.\d+)?"
    match = re.search(pattern, cleaned)
    if not match:
        return None
    try:
        return Decimal(match.group(0).replace(",", "").replace(" ", ""))
    except InvalidOperation:
        return None


def parse_homepage_values(raw: dict) -> dict:
    """Turn raw DOM strings into typed values. Pure function (unit-testable)."""
    result = dict(raw)
    summary = result.get("summary") or []
    turnover_text = next((s for s in summary if "turnover" in s.lower()), None)
    shares_text = next((s for s in summary if "traded shares" in s.lower()), None)

    result["index_value_num"] = parse_number(result.get("index_value"))
    result["point_change_num"] = parse_number(result.get("point_change"), signed=True)
    result["percent_change_num"] = parse_number(result.get("percent_change"), signed=True)
    result["total_turnover_num"] = parse_number(turnover_text)
    result["total_traded_shares_num"] = parse_number(shares_text)

    # Market breadth counts shown in the homepage's Advances / Declines / Unchanged tabs.
    result["advances_count_num"] = parse_number(result.get("advances_count"))
    result["declines_count_num"] = parse_number(result.get("declines_count"))
    result["unchanged_count_num"] = parse_number(result.get("unchanged_count"))
    advances = result["advances_count_num"]
    declines = result["declines_count_num"]
    result["net_advances_num"] = advances - declines if advances is not None and declines is not None else None

    market_dt = result.get("market_datetime") or ""
    if "|" in market_dt:
        result["market_date"], result["displayed_time"] = [
            x.strip() for x in market_dt.split("|", 1)
        ]
    else:
        result["market_date"] = None
        result["displayed_time"] = market_dt or None
    return result


def validate_market_data(data: dict) -> dict:
    """Raise DataValidationError unless the data is safe to write.

    Required: index value, point change, percent change.
    Optional (may be absent pre-open): turnover, traded shares, date/time, status.
    Optional fields that are missing are returned as None; the UPSERT keeps the
    previous stored value for them (COALESCE) instead of overwriting with NULL.
    """
    problems: list[str] = []
    idx = data.get("index_value_num")
    pts = data.get("point_change_num")
    pct = data.get("percent_change_num")

    if idx is None:
        problems.append(f"index value unparseable: {data.get('index_value')!r}")
    elif not (INDEX_MIN <= idx <= INDEX_MAX):
        problems.append(f"index value {idx} outside plausible range")
    if pts is None:
        problems.append(f"point change unparseable: {data.get('point_change')!r}")
    if pct is None:
        problems.append(f"percent change unparseable: {data.get('percent_change')!r}")
    elif abs(pct) > MAX_ABS_PERCENT:
        problems.append(f"percent change {pct} outside plausible range")
    if idx is not None and pts is not None and abs(pts) > idx * Decimal("0.2"):
        problems.append(f"point change {pts} implausible for index {idx}")

    # Turnover is a currency amount and legitimately contains paisa/decimal
    # precision (e.g. Rs. 2,516,510,704.32). Only share and breadth counts
    # must be whole numbers.
    turnover = data.get("total_turnover_num")
    if turnover is not None and turnover < 0:
        problems.append(f"turnover must be non-negative: {turnover}")

    for key, label in (("total_traded_shares_num", "traded shares"),
                       ("advances_count_num", "advances"),
                       ("declines_count_num", "declines"),
                       ("unchanged_count_num", "unchanged")):
        val = data.get(key)
        if val is not None and (val < 0 or val != val.to_integral_value()):
            problems.append(f"{label} must be a non-negative whole number: {val}")

    if problems:
        raise DataValidationError("; ".join(problems))

    # Soft checks: warn only (sign may be conveyed by colour/arrow in the UI).
    if pts and pct and (pts > 0) != (pct > 0):
        log.warning("Sign mismatch between point change (%s) and percent change (%s)", pts, pct)
    for key, label in (("total_turnover_num", "turnover"),
                       ("total_traded_shares_num", "traded shares"),
                       ("advances_count_num", "advances count"),
                       ("declines_count_num", "declines count"),
                       ("unchanged_count_num", "unchanged count"),
                       ("market_date", "market date"),
                       ("market_status", "market status")):
        if data.get(key) in (None, ""):
            log.warning("Optional field missing this cycle (previous DB value kept): %s", label)
    return data


# --------------------------------------------------------------------------- #
# Page probing / classification (pure logic separated from Selenium I/O)
# --------------------------------------------------------------------------- #
PROBE_JS = r"""
  const q = (s) => document.querySelector(s);
  const idx = q(arguments[0]);
  return {
    url: location.href,
    title: document.title || '',
    ready_state: document.readyState,
    body_text: ((document.body && document.body.innerText) || '').slice(0, 3000),
    index_present: !!idx,
    index_text: idx ? (idx.textContent || '').trim() : null
  };
"""

EXTRACT_JS = r"""
  const clean = (t) => (t || '').replace(/\u00a0/g, ' ').trim();
  const sel = arguments[0];
  const getText = (s) => { const n = document.querySelector(s); return n ? clean(n.textContent) : null; };
  return {
    index_value: getText(sel.index),
    point_change: getText(sel.change),
    percent_change: getText(sel.percent),
    market_datetime: getText(sel.datetime),
    market_status: getText(sel.status),
    summary: Array.from(document.querySelectorAll(sel.summary)).map(n => clean(n.textContent)).filter(Boolean),
    advances_count: getText(sel.advances),
    declines_count: getText(sel.declines),
    unchanged_count: getText(sel.unchanged),
    source_url: location.href,
    page_title: document.title
  };
"""


def classify_probe(probe: dict) -> tuple[str, FailureKind | None]:
    """Return ("ready"|"pending"|"failed", kind). Pure function."""
    url = (probe.get("url") or "")
    body = (probe.get("body_text") or "")
    haystack = f"{probe.get('title', '')}\n{body}".lower()

    if (url.startswith(("chrome-error://", "about:neterror"))
            or "this site can't be reached" in haystack
            or "problem loading page" in haystack
            or "server not found" in haystack):
        return "failed", FailureKind.NAVIGATION
    if EXPECTED_HOST not in url and url not in ("", "about:blank"):
        return "failed", FailureKind.NAVIGATION
    if any(m in haystack for m in CHALLENGE_MARKERS):
        return "failed", FailureKind.CHALLENGE

    index_text = probe.get("index_text")
    if probe.get("index_present") and index_text and re.search(r"\d", index_text):
        return "ready", None

    stripped = re.sub(r"[\W_]+", " ", body.lower()).strip()
    if stripped in ("", "nepse loading", "loading", "nepse"):
        return "pending", FailureKind.SPA_NOT_RENDERED
    # App rendered something else but the index element is absent/empty.
    if probe.get("ready_state") == "complete" and not probe.get("index_present"):
        return "pending", FailureKind.SELECTOR_MISSING
    return "pending", FailureKind.SPA_NOT_RENDERED


# --------------------------------------------------------------------------- #
# Diagnostics
# --------------------------------------------------------------------------- #
def _prune_diagnostics(directory: Path) -> None:
    bundles = sorted(directory.glob("*.json"), key=lambda p: p.stat().st_mtime)
    for old in bundles[:-DIAG_KEEP_LAST]:
        for ext in (".json", ".png", ".html", ".txt"):
            try:
                old.with_suffix(ext).unlink()
            except FileNotFoundError:
                pass
            except OSError:
                log.debug("Could not prune %s", old, exc_info=True)


def _network_evidence(driver) -> list[dict]:
    """Extract failed/HTTP-error network events from the CDP performance log."""
    evidence: list[dict] = []
    try:
        entries = driver.get_log("performance")
    except Exception:
        return evidence
    for entry in entries:
        try:
            msg = json.loads(entry["message"])["message"]
            method, params = msg["method"], msg["params"]
            if method == "Network.responseReceived":
                resp = params["response"]
                if resp.get("status", 0) >= 400 or params.get("type") in ("Document", "XHR", "Fetch"):
                    evidence.append({"event": "response", "status": resp.get("status"),
                                     "type": params.get("type"), "url": resp.get("url", "")[:300]})
            elif method == "Network.loadingFailed":
                evidence.append({"event": "loadingFailed", "error": params.get("errorText"),
                                 "blocked": params.get("blockedReason"),
                                 "type": params.get("type")})
        except (KeyError, ValueError, TypeError):
            continue
    return evidence[-60:]


def collect_diagnostics(driver, kind: FailureKind, detail: str, probe: dict | None = None) -> Path | None:
    """Best-effort evidence bundle. Never raises."""
    try:
        DIAG_DIR.mkdir(parents=True, exist_ok=True)
        stem = DIAG_DIR / f"{now_npt().strftime('%Y%m%d_%H%M%S')}_{kind.value}"
        info: dict = {"kind": kind.value, "detail": detail, "captured_at": now_npt().isoformat()}
        if probe:
            info["probe"] = probe
        if driver is not None:
            for name, fn in (
                ("current_url", lambda: driver.current_url),
                ("title", lambda: driver.title),
                ("ready_state", lambda: driver.execute_script("return document.readyState")),
                ("body_inner_text", lambda: (driver.execute_script(
                    "return document.body ? document.body.innerText : ''") or "")[:5000]),
                ("console", lambda: [e for e in driver.get_log("browser")][-50:]),
                ("network", lambda: _network_evidence(driver)),
            ):
                try:
                    info[name] = fn()
                except Exception as exc:  # driver may be dead; keep going
                    info[name] = f"<unavailable: {type(exc).__name__}>"
            if DIAG_FULL:       # full page HTML + screenshot only when explicitly requested
                try:
                    stem.with_suffix(".html").write_text(driver.page_source or "", encoding="utf-8")
                except Exception:
                    log.debug("page_source unavailable", exc_info=True)
                try:
                    driver.save_screenshot(str(stem.with_suffix(".png")))
                except Exception:
                    log.debug("screenshot unavailable", exc_info=True)
        stem.with_suffix(".json").write_text(json.dumps(info, indent=2, default=str, ensure_ascii=False),
                                             encoding="utf-8")
        _prune_diagnostics(DIAG_DIR)
        log.info("Diagnostics written: %s.*", stem)
        return stem
    except Exception:
        log.exception("Failed to write diagnostics (ignored)")
        return None


# --------------------------------------------------------------------------- #
# Browser session
# --------------------------------------------------------------------------- #
def make_driver(
    headless: bool = True,
    disable_http2: bool = False,
    browser: str = "firefox",
):
    """Create the selected Selenium browser. Selenium Manager resolves the driver."""
    browser = browser.lower()

    if browser == "firefox":
        options = FirefoxOptions()
        if headless:
            options.add_argument("-headless")
        options.page_load_strategy = "eager"
        options.set_preference("intl.accept_languages", "en-US,en")
        driver = webdriver.Firefox(options=options)
        driver.set_window_size(1440, 1000)
    elif browser == "chrome":
        options = ChromeOptions()
        if headless:
            options.add_argument("--headless=new")
        options.page_load_strategy = "eager"
        options.add_argument("--window-size=1440,1000")
        options.add_argument("--disable-gpu")
        options.add_argument("--no-sandbox")
        options.add_argument("--disable-dev-shm-usage")
        options.add_argument("--lang=en-US")
        if disable_http2:
            options.add_argument("--disable-http2")
        apply_lean_args(options)
        options.add_experimental_option("prefs", {"profile.managed_default_content_settings.images": 2})
        # Diagnostic logs. chromedriver buffers every network event of the "performance" log in memory until it
        # is read, and this loop only reads it after a failure - so it is opt-in (NEPSE_DIAG_PERF=1).
        prefs = {"browser": "SEVERE"}
        if DIAG_PERF_LOG:
            prefs["performance"] = "ALL"
        options.set_capability("goog:loggingPrefs", prefs)
        driver = webdriver.Chrome(options=options)
    else:
        raise ValueError(f"Unsupported browser: {browser}. Choose firefox or chrome.")

    driver.set_page_load_timeout(PAGE_LOAD_TIMEOUT)
    return driver


class BrowserSession:
    """Owns the selected browser instance and can restart it after failures."""

    def __init__(
        self,
        headless: bool = True,
        factory=make_driver,
        disable_http2: bool = False,
        browser: str = "firefox",
        per_cycle: bool = False,
    ):
        self.headless = headless
        self.per_cycle = per_cycle          # True: no browser is kept between two collection cycles
        self.disable_http2 = disable_http2
        self.browser = browser.lower()
        self.factory = factory
        self.driver = None

    def ensure(self):
        if self.driver is None:
            self.driver = self.factory(
                headless=self.headless,
                disable_http2=self.disable_http2,
                browser=self.browser,
            )
            log.info("%s started (headless=%s)", self.browser.capitalize(), self.headless)
        return self.driver

    def restart(self, reason: str):
        log.warning("Restarting %s: %s", self.browser.capitalize(), reason)
        self.quit()
        self.ensure()

    def release_after_cycle(self):
        """Per-cycle mode: close the browser once a cycle is over so it does not sit idle between cycles."""
        if self.per_cycle:
            self.quit()

    def quit(self):
        if self.driver is not None:
            try:
                self.driver.quit()
            except Exception:
                log.exception("Browser cleanup failed")
            self.driver = None


def open_and_extract(driver, *, sleep=time.sleep, clock=time.monotonic) -> dict:
    """Navigate to the homepage, wait for the *rendered* index, return raw DOM dict."""
    try:
        driver.get(HOME_URL)
    except TimeoutException as exc:
        # With eager strategy a timeout means the document never became interactive.
        raise ScrapeError(FailureKind.NAVIGATION,
                          f"driver.get timed out after {PAGE_LOAD_TIMEOUT}s") from exc
    except InvalidSessionIdException as exc:
        raise ScrapeError(FailureKind.BROWSER, "invalid session id") from exc
    except WebDriverException as exc:
        text_msg = str(exc)
        kind = FailureKind.NAVIGATION if "net::" in text_msg or "ERR_" in text_msg else FailureKind.BROWSER
        raise ScrapeError(kind, f"driver.get failed: {text_msg.splitlines()[0][:200]}") from exc

    deadline = clock() + WAIT_FOR_INDEX_SECONDS
    probe: dict = {}
    pending_kind = FailureKind.SPA_NOT_RENDERED
    while True:
        probe = _safe_probe(driver)
        state, kind = classify_probe(probe)
        if state == "ready":
            break
        if state == "failed":
            raise ScrapeError(kind, _probe_summary(probe))
        pending_kind = kind or pending_kind
        if clock() >= deadline:
            raise ScrapeError(pending_kind,
                              f"index not rendered after {WAIT_FOR_INDEX_SECONDS}s: {_probe_summary(probe)}")
        sleep(WAIT_POLL_SECONDS)

    raw = driver.execute_script(EXTRACT_JS, {
        "index": SEL_INDEX, "change": SEL_CHANGE, "percent": SEL_PERCENT,
        "datetime": SEL_DATETIME, "status": SEL_STATUS, "summary": SEL_SUMMARY,
        "advances": SEL_ADVANCES, "declines": SEL_DECLINES, "unchanged": SEL_UNCHANGED,
    })
    if not isinstance(raw, dict):
        raise ScrapeError(FailureKind.SELECTOR_MISSING, "extraction script returned no data")
    return raw


def _safe_probe(driver) -> dict:
    try:
        probe = driver.execute_script(PROBE_JS, SEL_INDEX)
    except InvalidSessionIdException as exc:
        raise ScrapeError(FailureKind.BROWSER, "invalid session id") from exc
    except WebDriverException as exc:
        raise ScrapeError(FailureKind.BROWSER, f"probe failed: {str(exc).splitlines()[0][:200]}") from exc
    return probe if isinstance(probe, dict) else {}


def _probe_summary(probe: dict) -> str:
    body = re.sub(r"\s+", " ", probe.get("body_text") or "")[:200]
    return (f"url={probe.get('url')!r} title={probe.get('title')!r} "
            f"ready_state={probe.get('ready_state')!r} index_present={probe.get('index_present')} "
            f"body={body!r}")


# --------------------------------------------------------------------------- #
# PostgreSQL
# --------------------------------------------------------------------------- #
class PostgresWriter:
    """Write the homepage's latest state to the project's configured PostgreSQL DB."""

    # Optional fields use COALESCE so a missing value never overwrites a good one.
    UPSERT_SQL = text("""
        INSERT INTO market_index_current (
            id, captured_at, market_date, displayed_time, market_status,
            index_value, point_change, percent_change, total_turnover,
            total_traded_shares, advances_count, declines_count, unchanged_count,
            net_advances, raw_index_value, raw_point_change,
            raw_percent_change, raw_summary, source_url, updated_at
        ) VALUES (
            1, :captured_at, :market_date, :displayed_time, :market_status,
            :index_value, :point_change, :percent_change, :total_turnover,
            :total_traded_shares, :advances_count, :declines_count, :unchanged_count,
            :net_advances, :raw_index_value, :raw_point_change,
            :raw_percent_change, CAST(:raw_summary AS JSONB), :source_url,
            CURRENT_TIMESTAMP
        )
        ON CONFLICT (id) DO UPDATE SET
            captured_at = EXCLUDED.captured_at,
            market_date = COALESCE(EXCLUDED.market_date, market_index_current.market_date),
            displayed_time = COALESCE(EXCLUDED.displayed_time, market_index_current.displayed_time),
            market_status = COALESCE(EXCLUDED.market_status, market_index_current.market_status),
            index_value = EXCLUDED.index_value,
            point_change = EXCLUDED.point_change,
            percent_change = EXCLUDED.percent_change,
            total_turnover = COALESCE(EXCLUDED.total_turnover, market_index_current.total_turnover),
            total_traded_shares = COALESCE(EXCLUDED.total_traded_shares, market_index_current.total_traded_shares),
            advances_count = COALESCE(EXCLUDED.advances_count, market_index_current.advances_count),
            declines_count = COALESCE(EXCLUDED.declines_count, market_index_current.declines_count),
            unchanged_count = COALESCE(EXCLUDED.unchanged_count, market_index_current.unchanged_count),
            net_advances = COALESCE(EXCLUDED.net_advances, market_index_current.net_advances),
            raw_index_value = EXCLUDED.raw_index_value,
            raw_point_change = EXCLUDED.raw_point_change,
            raw_percent_change = EXCLUDED.raw_percent_change,
            raw_summary = EXCLUDED.raw_summary,
            source_url = EXCLUDED.source_url,
            updated_at = CURRENT_TIMESTAMP
    """)

    DDL = text("""
        CREATE TABLE IF NOT EXISTS market_index_current (
            id SMALLINT PRIMARY KEY CHECK (id = 1),
            captured_at TIMESTAMPTZ NOT NULL,
            market_date TEXT,
            displayed_time TEXT,
            market_status TEXT,
            index_value NUMERIC(16, 4) NOT NULL,
            point_change NUMERIC(16, 4),
            percent_change NUMERIC(12, 4),
            total_turnover NUMERIC(24, 2),
            total_traded_shares BIGINT,
            advances_count INTEGER,
            declines_count INTEGER,
            unchanged_count INTEGER,
            net_advances INTEGER,
            raw_index_value TEXT,
            raw_point_change TEXT,
            raw_percent_change TEXT,
            raw_summary JSONB,
            source_url TEXT,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
    """)

    def __init__(self):
        # Reuse the exact DB configuration used by the existing NEPSE project.
        from common.db import SessionLocal, close_database_connection
        self.session_factory = SessionLocal
        self.close_database_connection = close_database_connection
        with self.session_factory() as session:
            session.execute(self.DDL)
            # Upgrade existing installations safely; CREATE TABLE IF NOT EXISTS
            # does not add columns to a table created by an earlier version.
            session.execute(text("ALTER TABLE market_index_current ADD COLUMN IF NOT EXISTS advances_count INTEGER"))
            session.execute(text("ALTER TABLE market_index_current ADD COLUMN IF NOT EXISTS declines_count INTEGER"))
            session.execute(text("ALTER TABLE market_index_current ADD COLUMN IF NOT EXISTS unchanged_count INTEGER"))
            session.execute(text("ALTER TABLE market_index_current ADD COLUMN IF NOT EXISTS net_advances INTEGER"))
            session.commit()
        log.info("PostgreSQL ready; table market_index_current ensured")

    @staticmethod
    def build_params(data: dict, captured_at: datetime) -> dict:
        shares = data.get("total_traded_shares_num")
        return {
            "captured_at": captured_at,
            "market_date": data.get("market_date") or None,
            "displayed_time": data.get("displayed_time") or None,
            "market_status": data.get("market_status") or None,
            "index_value": data["index_value_num"],
            "point_change": data["point_change_num"],
            "percent_change": data["percent_change_num"],
            "total_turnover": data.get("total_turnover_num"),
            "total_traded_shares": int(shares) if shares is not None else None,
            "advances_count": int(data["advances_count_num"]) if data.get("advances_count_num") is not None else None,
            "declines_count": int(data["declines_count_num"]) if data.get("declines_count_num") is not None else None,
            "unchanged_count": int(data["unchanged_count_num"]) if data.get("unchanged_count_num") is not None else None,
            "net_advances": int(data["net_advances_num"]) if data.get("net_advances_num") is not None else None,
            "raw_index_value": data.get("index_value"),
            "raw_point_change": data.get("point_change"),
            "raw_percent_change": data.get("percent_change"),
            "raw_summary": json.dumps(data.get("summary", []), ensure_ascii=False),
            "source_url": data.get("source_url", HOME_URL),
        }

    def upsert(self, data: dict, captured_at: datetime) -> None:
        params = self.build_params(data, captured_at)
        last_exc: Exception | None = None
        for attempt in (1, 2):  # one retry for transient connection errors
            try:
                with self.session_factory() as session:
                    session.execute(self.UPSERT_SQL, params)
                    session.commit()
                return
            except Exception as exc:
                last_exc = exc
                log.warning("DB upsert attempt %d failed: %s", attempt, type(exc).__name__)
                if attempt == 1:
                    time.sleep(1.0)
        raise DatabaseWriteError(f"upsert failed: {type(last_exc).__name__}: {last_exc}") from last_exc

    def close(self):
        try:
            self.close_database_connection()
        except Exception:
            log.exception("Error while closing PostgreSQL connection pool")


# --------------------------------------------------------------------------- #
# Collection cycle
# --------------------------------------------------------------------------- #
@dataclass
class CycleResult:
    ok: bool
    kind: FailureKind | None = None


def capture_once(browser: BrowserSession, writer: PostgresWriter, *, sleep=time.sleep) -> CycleResult:
    """One collection cycle with bounded retries. Never raises (except STOP-style signals)."""
    last_kind: FailureKind | None = None
    for attempt in range(1, MAX_ATTEMPTS_PER_CYCLE + 1):
        if STOP:
            break
        captured_at = now_npt()
        driver = None
        try:
            driver = browser.ensure()
            raw = open_and_extract(driver)
            data = validate_market_data(parse_homepage_values(raw))
            writer.upsert(data, captured_at)  # DatabaseWriteError handled below
            log.info(
                "DATABASE UPDATED | index=%s | change=%s | change_pct=%s | turnover=%s | "
                "shares=%s | advances=%s | declines=%s | unchanged=%s | net_breadth=%s | "
                "status=%s | market_time=%s",
                data.get("index_value"), data.get("point_change"), data.get("percent_change"),
                data.get("total_turnover_num"), data.get("total_traded_shares_num"),
                data.get("advances_count_num"), data.get("declines_count_num"),
                data.get("unchanged_count_num"), data.get("net_advances_num"),
                data.get("market_status"), data.get("market_datetime"),
            )
            return CycleResult(True)
        except DatabaseWriteError as exc:
            # Scraped data was fine; retrying the scrape would not help.
            log.error("DATABASE FAILURE (scrape ok, write failed): %s | previous row preserved", exc)
            return CycleResult(False, FailureKind.DATABASE)
        except MonitorError as exc:
            last_kind = exc.kind
            log.error("Attempt %d/%d failed: %s | previous DB row preserved",
                      attempt, MAX_ATTEMPTS_PER_CYCLE, exc)
            probe = None
            collect_diagnostics(driver if exc.kind != FailureKind.BROWSER else None, exc.kind, exc.message, probe)
            if exc.kind == FailureKind.BROWSER:
                try:
                    browser.restart(exc.message)
                except Exception:
                    log.exception("Chrome restart failed")
            if exc.kind not in RETRYABLE or attempt == MAX_ATTEMPTS_PER_CYCLE:
                break
            sleep(BACKOFF_SECONDS[min(attempt - 1, len(BACKOFF_SECONDS) - 1)])
        except Exception as exc:  # unexpected: log with traceback, treat as browser-level
            last_kind = FailureKind.BROWSER
            log.exception("Unexpected error during capture (attempt %d)", attempt)
            collect_diagnostics(None, FailureKind.BROWSER, repr(exc))
            try:
                browser.restart("unexpected error")
            except Exception:
                log.exception("Chrome restart failed")
            if attempt == MAX_ATTEMPTS_PER_CYCLE:
                break
            sleep(BACKOFF_SECONDS[min(attempt - 1, len(BACKOFF_SECONDS) - 1)])
    return CycleResult(False, last_kind)


# --------------------------------------------------------------------------- #
# Main loop
# --------------------------------------------------------------------------- #
def poll_session(browser: BrowserSession, writer: PostgresWriter, max_consecutive: int) -> int:
    """Poll once per minute until SESSION_END. Returns 0, or 3 if the circuit breaker trips."""
    consecutive = 0
    while not STOP:
        now = now_npt()
        if now > session_end_for(now):
            return 0
        try:
            result = capture_once(browser, writer)
        finally:
            browser.release_after_cycle()
        if result.ok:
            consecutive = 0
        else:
            consecutive += 1
            if result.kind != FailureKind.DATABASE and consecutive % RESTART_BROWSER_AFTER == 0:
                try:
                    browser.restart(f"{consecutive} consecutive failed cycles")
                except Exception:
                    log.exception("Chrome restart failed")
            if max_consecutive and consecutive >= max_consecutive:
                log.critical("%d consecutive failed cycles (last: %s); exiting non-zero so the "
                             "workflow run is marked failed", consecutive, result.kind)
                return 3
        # Align to the next minute boundary instead of sleeping a fixed 60s (avoids drift).
        next_tick = now_npt().replace(second=0, microsecond=0) + timedelta(minutes=1)
        sleep_until(next_tick)
    return 0


def run(args) -> int:
    writer = PostgresWriter()  # slow startup work first: Ctrl+C here raises normally
    browser = BrowserSession(headless=not args.show_browser, disable_http2=args.disable_http2, browser=args.browser,
                             per_cycle=args.browser_mode == "per-cycle")
    # Install graceful-shutdown handlers only once startup is complete, so an
    # interrupt during DB connect is not silently swallowed.
    signal.signal(signal.SIGINT, stop_handler)
    signal.signal(signal.SIGTERM, stop_handler)
    if hasattr(signal, "SIGBREAK"):  # Ctrl+Break on Windows
        signal.signal(signal.SIGBREAK, stop_handler)
    try:
        if args.once:
            result = capture_once(browser, writer)
            return 0 if result.ok else 1

        exit_code = 0
        while not STOP:
            now = now_npt()
            start = next_session_start(now)
            if start > now:
                if args.exit_when_closed:
                    log.info("Market window closed (next start %s NPT); exiting", start)
                    return 0
                log.info("Waiting until collection starts at %s NPT", start.strftime("%Y-%m-%d %H:%M:%S"))
                sleep_until(start)
                continue
            log.info("Collection window open; polling until %s NPT",
                     session_end_for(now).strftime("%H:%M"))
            exit_code = poll_session(browser, writer, args.max_consecutive_failures)
            if exit_code:
                return exit_code
            browser.quit()  # no idle Chrome between sessions
            if args.exit_when_closed:
                log.info("Today's window finished; exiting")
                return 0
        return exit_code
    finally:
        browser.quit()
        writer.close()
        log.info("Homepage monitor stopped")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="Scrape NEPSE homepage market indicators only and update PostgreSQL")
    parser.add_argument("--once", action="store_true", help="capture homepage once immediately and exit")
    parser.add_argument("--browser", choices=("firefox", "chrome"), default="firefox",
                        help="browser engine to use (default: firefox for this test)")
    parser.add_argument("--show-browser", action="store_true", help="show the selected browser instead of running headless")
    parser.add_argument("--disable-http2", action="store_true",
                        help="Chrome only: use HTTP/1.1 to work around ERR_HTTP2_PROTOCOL_ERROR")
    parser.add_argument("--browser-mode", choices=("persistent", "per-cycle"),
                        default=os.environ.get("MONITOR_BROWSER_MODE", "persistent"),
                        help="persistent: keep one browser for the whole session (default). per-cycle: start it for each "
                             "minute's capture and close it right after (the page is reloaded every cycle anyway), so no "
                             "idle browser holds memory in between. Env: MONITOR_BROWSER_MODE")
    parser.add_argument("--exit-when-closed", action="store_true",
                        help="exit 0 outside the trading window / after it ends (use in CI instead of sleeping)")
    parser.add_argument("--max-consecutive-failures", type=int, default=DEFAULT_MAX_CONSECUTIVE_FAILURES,
                        help="exit with code 3 after this many consecutive failed cycles (0 = never)")
    return parser.parse_args(argv)


if __name__ == "__main__":
    try:
        sys.exit(run(parse_args()))
    except Exception as exc:
        log.exception("Fatal homepage monitor error: %s", exc)
        sys.exit(2)
