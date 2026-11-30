"""
NEPSE Live Floorsheet Engine
============================
Runs 10:45 -> 15:05 NPT. No weekday / holiday calendar: a day is a trading day only when the floorsheet
shows contract numbers dated today (YYYYMMDD prefix). Collection starts at the 10:45 open, runs until the
15:00 close, then finalizes until 15:05. There is no pre-session: nothing is scraped, stored or turned into a
candle before 10:45. Every minute it scrapes ONLY the new floorsheet
rows (SN | Contract No. | Symbol | Buyer | Seller | Qty | Rate | Amount), keeps them in a local
SQLite file, and pushes two PostgreSQL tables (create them with market_tables.sql first):

  * market_snapshot  one row per stock = its latest summary. Updated every minute from the
                     whole day's trades: latest_price = last trade, open_price = first trade,
                     total_quantity / total_transactions / total_amount = day totals,
                     last_trade_at = when the newest trade was scraped. A stock that has not
                     traded today keeps its previous values; on its first trade of a new day the
                     row moves to that date and previous_close = the old latest_price.
  * market_candles   OHLCV bars for 15m, 1h and 1d (the 1d bar = the whole 10:45-15:00 session).
                     Each bar is written once when its window closes; 1d is written after the
                     15:03 cutoff. 15m / 1h windows that were NOT watched live (late start, outage)
                     are skipped - never written with guessed times. The 1d bar always uses the
                     whole day's trades. A flat candle (volume 0) is written only for windows that
                     were watched live and had no trade. 1m / 5m are not produced.
                     candle_start is stored in UTC; every session calculation uses Asia/Kathmandu.

Candle grid (NPT) - anchored at the 10:45 open
  - 15m: 10:45-11:00, 11:00-11:15, ... 14:45-15:00 (17 windows).
  - 1h : the FIRST hourly candle is 10:45-12:00 (75 minutes: the five 15m windows 10:45-12:00 combined);
         after it the normal hours 12:00-13:00, 13:00-14:00, 14:00-15:00. No overlap, no duplicate.
  - 1d : 10:45-15:00.
  The 15m candles that make up the first hourly candle are kept: every timeframe is built from the same
  stored trades, so the 1h open/high/low/close/volume equals the combination of its 15m candles.
  Days before NEW_SCHEDULE_FROM were built on the old 11:00 grid and are never rebuilt on the new one.

Run (venv active, common/db.py available for Postgres):

    python floorsheet_engine.py                      # runs forever: sleeps between sessions
    python floorsheet_engine.py --single-day         # today's session only, then exit
    python floorsheet_engine.py --no-db              # scrape + local store only
    python floorsheet_engine.py --timeframes 15m,1h  # only these candle timeframes
    python floorsheet_engine.py --once --force --no-db   # one test cycle, any time

Behaviour
  - "As of" banner: the page shows its data time in `.table__asofdate span` ('As of Nov 30, 2026, 10:45:00 AM');
    it is parsed by parse_asof_text and drives the stale-page checks. It is awaited, never replaced by the clock.
  - Page state: after every load, refresh and browser restart the page size is verified (restored to 500 if the
    site reset it). A walk that cannot be completed fails as a whole and stores nothing, so no gap is left
    behind the resume point.
  - Trading date: the trade date of a row is the first 8 digits of its contract number (YYYYMMDD), cross-checked
    against the page banner (see contract_trade_date / assign_trade_dates / classify_market_state).
  - Started early? It waits for the 10:45 open. With --single-day (CI) a start more than --max-wait-minutes
    (default 45) before 10:45 NPT exits at once instead of idling: a manual dispatch at night must not burn the
    job timeout. The scheduled 10:00 NPT run is unaffected.
  - Local store durability: WAL is checkpointed (TRUNCATE) at the end of the session and on every clean shutdown
    (SIGINT / SIGTERM included); a verified single-file snapshot (<db dir>/cache/<db stem>.snapshot.db) is written
    every SNAPSHOT_INTERVAL_SECONDS and at shutdown - that snapshot, never the live db/-wal/-shm, is what CI caches.
  - Market-day detection (no weekday / holiday calendar): at the 10:45 open (or at once on a later start) a
    READ-ONLY check of the floorsheet looks for a contract number dated today (NPT). Found -> regular engine.
    Not found after a late start -> no trading data today, scraping stops and the next check is tomorrow 10:45.
    Not found at the open itself, or a failed check (browser / network / website error) -> never read as "no
    trading": the regular engine runs and its own 10:50 rule (no_trading_today) decides.
  - New rows only: each contract is stored once (PRIMARY KEY on trade_date + contract_no; the
    floorsheet SN is stored too). The scraper walks pages only until it reaches stored rows.
  - Data finished (no new rows)? Re-check after 3s, 5s, 8s, then 1 minute. Still nothing ->
    the browser is restarted and scraping resumes from the stored contracts / SN.
  - Any failure: 3 attempts with 2s / 4s / 8s backoff (browser restarted), then the cycle is
    skipped and the loop goes on. A failed cycle never touches market_snapshot / market_candles.
  - Postgres down? Data stays in SQLite flagged unsynced and is pushed on a later cycle.
  - Started after 15:05 on a trading day? One catch-up scrape reads the full floorsheet, then the
    1d candle and snapshot are written. Started late in the session? Same, from the first scrape.
  - After 15:05 NPT a completeness check re-reads the whole floorsheet, logs a WARNING for every
    trade the local store was missing (and stores it), then the last windows are finalized and
    (unless --single-day) the engine sleeps until the next day's 10:45 open.
  - Browser restarts log the contract no. / SN the scrape resumes after.
  - Cycles run at hh:mm:03 every minute, so a scrape (and the candle write) happens ~3s after every
    15m / 1h boundary; that first scrape's new trades are stamped into the window that just closed.

Needs: selenium, beautifulsoup4, sqlalchemy, tzdata, common/db.py, psycopg2 (bulk upserts).
"""

import argparse
import logging
import os
import re
import shutil
import signal
import sqlite3
import sys
import tempfile
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, time as dtime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from enum import Enum
from pathlib import Path
from zoneinfo import ZoneInfo


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bs4 import BeautifulSoup
from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait, Select
from selenium.webdriver.support import expected_conditions as EC
from selenium.common.exceptions import (
    TimeoutException,
    StaleElementReferenceException,
)
from sqlalchemy import text

log = logging.getLogger("floorsheet")


# ==============================================================
# 1. SETTINGS
# ==============================================================

URL = "https://www.nepalstock.com/floor-sheet"

# Browser / page
HEADLESS = True                  # False = watch the browser
PAGE_LOAD_TIMEOUT = 30
MAX_RETRIES_PER_PAGE = 3
ITEMS_PER_PAGE = "500"           # required: restored and verified after every load / refresh / restart
PAGE_SIZE_ATTEMPTS = 3
PAGE_SIZE_WAIT_SECONDS = 10      # per attempt: wait for the table to show the new page size
ASOF_WAIT_SECONDS = 20           # wait for a valid "As of" date + time
EMPTY_PAGE_WAIT_SECONDS = 8      # how long to wait for rows after loading the page
MAX_PAGES_PER_CYCLE = 400        # safety stop
DOM_POLL_SECONDS = 0.2           # poll / settle interval while waiting for the table

# Warm page: keep the page open and refresh it with its Filter button instead of driver.get()
WARM_PAGE = True                 # False = full page load every cycle (the old behaviour)
WARM_REFRESH_WAIT_SECONDS = 3    # how long to wait for the table to react to the Filter click
WARM_MAX_ASOF_AGE_SECONDS = 90   # market hours: older "As of" banner after a warm refresh -> full reload
WARM_FULL_RELOAD_EVERY = 30      # safety net: full reload after this many warm refreshes

# Schedule (NPT)
POLL_SECONDS = 60
SCRAPE_SECOND = 3                # cycles are aligned to hh:mm:03, so a scrape runs ~3s after every 15m / 1h boundary
MIN_CYCLE_GAP_SECONDS = 10       # never start two cycles closer than this when aligning
BOUNDARY_SLACK_SECONDS = 20      # first scrape within this long after a 15m boundary belongs to the window that just closed
START_BROWSER_BEFORE_OPEN_SECONDS = 60
CLOSE_AT_HOUR, CLOSE_AT_MINUTE = 15, 5         # process exits here
FINAL_WINDOWS_CLOSE_HOUR, FINAL_WINDOWS_CLOSE_MINUTE = 15, 3   # last windows close after 2+ post-close scrapes

# Recovery
IDLE_WAITS_SECONDS = (3, 5, 8)      # no new rows: re-check after 3s, 5s, 8s ...
IDLE_FINAL_WAIT_SECONDS = 60        # ... then 1 minute; still nothing -> restart the browser and resume
STALE_BANNER_SECONDS = 300          # warn when the page "As of" time is older than this
CYCLE_BACKOFF_SECONDS = (2, 4, 8)   # 3 attempts per cycle
GAP_SECONDS = 240                   # gap between good cycles that makes spanned windows 'partial'

# Local storage
LOCAL_DB_PATH = Path(__file__).with_name("floorsheet_local.db")
RETENTION_DAYS = 3
SQLITE_CHUNK = 400
SNAPSHOT_INTERVAL_SECONDS = 900      # verified cache snapshot at most this often (CI cache source)
CHECKPOINT_ATTEMPTS = 3              # wal_checkpoint(TRUNCATE) retries when another connection holds the WAL

# CI safety: --single-day refuses to idle longer than this before the 10:45 NPT open.
# 45 min => the earliest accepted start is 10:00 NPT, which is when the scheduled run starts.
MAX_WAIT_BEFORE_FIRST_SLOT_MINUTES = 45

# Postgres
PREVIOUS_CLOSE_LOOKBACK_DAYS = 10  # _PREVIOUS_CLOSES only looks this far back (raise it across long holidays)
BULK_PAGE_SIZE = 1000              # rows per INSERT statement


# ==============================================================
# 2. TIME, CALENDAR & WINDOWS
# ==============================================================

NPT = ZoneInfo("Asia/Kathmandu")  # UTC+05:45

MARKET_OPEN = dtime(10, 45)          # session start; the 15m / 1h / 1d candle grid is anchored here
MARKET_CLOSE = dtime(15, 0)
FIRST_HOUR_END = dtime(12, 0)        # the first 1h candle is MARKET_OPEN-FIRST_HOUR_END (75 min); hourly after that
SESSION_MINUTES = 255                # 10:45 -> 15:00; also the length of the 1d window
# First trading date whose candles use the 10:45 grid. Earlier days were built on the old 11:00 grid (with a
# pre-session) and are never rebuilt: close_windows skips them, so no flat / empty candle is written for them.
NEW_SCHEDULE_FROM = date(2026, 11, 30)
# No weekday / holiday calendar: the contract numbers on the floorsheet say whether today trades. If the page
# still lists only earlier days at this time and nothing of today is stored, there is no session today.
NO_TRADE_DECISION = dtime(10, 50)
CONFIRM_RETRY_WAITS_SECONDS = (5, 10, 20)   # open check found nothing / failed -> re-check (5s / 10s / 20s)

# (name, minutes, trades column). 'bucket1d' is not a real column: the 1d window is the whole trade_date.
ALL_TIMEFRAMES = (("15m", 15, "bucket15"), ("1h", 60, "bucket60"), ("1d", SESSION_MINUTES, "bucket1d"))
TIMEFRAMES = ALL_TIMEFRAMES      # setting; --timeframes narrows it


def parse_timeframes(arg: str) -> tuple[tuple[str, int, str], ...]:
    """'15m,1h' -> the matching ALL_TIMEFRAMES entries. Unknown names are rejected."""
    by_name = {t[0]: t for t in ALL_TIMEFRAMES}
    names = [n.strip().lower() for n in arg.split(",") if n.strip()]
    unknown = [n for n in names if n not in by_name]
    if unknown or not names:
        raise ValueError(f"unknown timeframe(s) {unknown or arg!r}; choose from {', '.join(by_name)}")
    return tuple(by_name[n] for n in dict.fromkeys(names))


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def npt_now() -> datetime:
    return datetime.now(NPT)


def to_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        raise ValueError("naive datetime; attach a timezone first")
    return dt.astimezone(timezone.utc)


def at(day: date, t: dtime) -> datetime:
    return datetime.combine(day, t, tzinfo=NPT)


def is_market_open(now: datetime | None = None) -> bool:
    """Clock window only (10:45-15:00 NPT). Whether today trades at all is decided by the contract numbers."""
    now = (now or npt_now()).astimezone(NPT)
    return MARKET_OPEN <= now.time() < MARKET_CLOSE


def contract_trade_date(contract_no: str) -> date | None:
    """Trading date encoded in the first 8 digits of a NEPSE contract number (YYYYMMDD), or None when the
    contract number is not a usable one: not ASCII digits, shorter than 8, or not a real calendar date.
    '2026112704010654' -> date(2026, 11, 27)."""
    if not isinstance(contract_no, str):
        return None
    contract_no = contract_no.strip()
    if len(contract_no) < 8 or not (contract_no.isascii() and contract_no.isdigit()):
        return None
    try:
        d = date(int(contract_no[:4]), int(contract_no[4:6]), int(contract_no[6:8]))
    except ValueError:
        return None
    return d if 2000 <= d.year <= 2100 else None


def contract_date_counts(rows: list[dict]) -> Counter:
    """How many of these raw rows carry each contract date (rows with an unusable contract number are ignored)."""
    c: Counter = Counter()
    for r in rows:
        d = contract_trade_date(r.get("contract_no", ""))
        if d is not None:
            c[d] += 1
    return c


class Phase(str, Enum):
    """Where `now` sits in the daily NPT timetable."""
    WAIT_OPEN = "wait_open"                     # before 10:45
    REGULAR = "regular"                         # 10:45 - 15:00
    FINALIZATION = "finalization"               # 15:00 - 15:05
    DONE = "done"                               # 15:05 onwards


def schedule_phase(now: datetime) -> Phase:
    now = now.astimezone(NPT)
    t = now.time()
    if t < MARKET_OPEN:
        return Phase.WAIT_OPEN
    if t < MARKET_CLOSE:
        return Phase.REGULAR
    if t < dtime(CLOSE_AT_HOUR, CLOSE_AT_MINUTE):
        return Phase.FINALIZATION
    return Phase.DONE


class MarketState(str, Enum):
    NOT_STARTED = "not_started"                 # before the first trade of today / page not updated yet
    REGULAR_SESSION = "regular_trades"          # new trades arrived 10:45 - 15:05
    NO_NEW_TRADES = "no_new_trades"             # market open, today's data present, nothing new this cycle
    PREVIOUS_DAY_DATA = "previous_day_data"     # the page still lists an earlier trading day
    CLOSED = "closed"                           # after 15:05 with today's data


def classify_market_state(now: datetime, page_dates: Counter, banner_date: date | None,
                          new_rows: int, stored_today: int) -> MarketState:
    """Combine ALL the evidence (clock, contract dates on the page, banner date, what was
    new this cycle, what is already stored) into one state. 'No new rows' alone never means 'closed'."""
    now = now.astimezone(NPT)
    today = now.date()
    t = now.time()
    close = dtime(CLOSE_AT_HOUR, CLOSE_AT_MINUTE)
    if page_dates and today not in page_dates:
        return MarketState.PREVIOUS_DAY_DATA            # also how a weekend / holiday shows up
    if not page_dates and stored_today == 0:
        # Empty / unreadable page and nothing stored: either the market has not produced a trade yet, or the
        # banner shows an old day. Only the clock can say which.
        if banner_date is not None and banner_date < today and t >= MARKET_OPEN:
            return MarketState.PREVIOUS_DAY_DATA
        return MarketState.NOT_STARTED if t < close else MarketState.CLOSED
    if t >= close:
        return MarketState.CLOSED
    if t < MARKET_OPEN:
        return MarketState.NOT_STARTED
    if new_rows > 0:
        return MarketState.REGULAR_SESSION
    return MarketState.NO_NEW_TRADES


class Probe(str, Enum):
    """Result of ONE read-only market-day check of the floorsheet."""
    TODAY_FOUND = "today_found"                 # a valid contract number dated today (NPT) is on the page
    NO_TODAY = "no_contract_dated_today"        # page read fine: empty, or only earlier days' / invalid contracts
    FAILED = "check_failed"                     # browser / network / website error: says NOTHING about trading


class DayStatus(str, Enum):
    """Market-day state of the current NPT date (reset every session)."""
    UNKNOWN = "unknown"                         # nothing decided yet
    CONFIRMED = "confirmed_trading_day"         # the open check (or today's stored trades) confirmed it
    NO_TRADING = "no_trading_data_day"          # confirmed: no contract dated today


def classify_probe(today: date, rows: list[dict]) -> Probe:
    """Pure decision from the raw rows of a successfully loaded page. Reuses contract_date_counts /
    contract_trade_date: invalid contract numbers are ignored, an empty list is NO_TODAY, and earlier days'
    contracts never count as today."""
    return Probe.TODAY_FOUND if today in contract_date_counts(rows or []) else Probe.NO_TODAY


def bucket_start(dt: datetime, minutes: int) -> datetime:
    """Start of the window containing dt, on the 10:45 grid (NPT).

    15 -> 10:45, 11:00, ... 14:45.  60 -> the first hourly window is 10:45-12:00, then 12:00, 13:00, 14:00.
    Any other length (the 1d window) -> the session open. Times outside the session are clamped into the first /
    last window of that day (only reachable with --force or a post-close catch-up; the live engine does not
    scrape before 10:45)."""
    dt = dt.astimezone(NPT)
    open_dt = at(dt.date(), MARKET_OPEN)
    close_dt = at(dt.date(), MARKET_CLOSE)
    t = min(max(dt, open_dt), close_dt - timedelta(seconds=1))
    if minutes == 60:
        first_end = at(dt.date(), FIRST_HOUR_END)
        if t < first_end:
            return open_dt                  # initial 10:45-12:00 candle
        return first_end + timedelta(hours=int((t - first_end).total_seconds() // 3600))
    if minutes == 15:
        return open_dt + timedelta(minutes=int((t - open_dt).total_seconds() // 900) * 15)
    return open_dt


def window_schedule(day: date, minutes: int) -> list[tuple[datetime, datetime]]:
    """(start, end) of every window of a trading day, NPT. 15m: 17 windows from 10:45. 1h: 10:45-12:00, then three
    whole hours. 1d: the whole session."""
    open_dt, close_dt = at(day, MARKET_OPEN), at(day, MARKET_CLOSE)
    if minutes == 15:
        return [(open_dt + timedelta(minutes=15 * i), open_dt + timedelta(minutes=15 * (i + 1)))
                for i in range(SESSION_MINUTES // 15)]
    if minutes == 60:
        first_end = at(day, FIRST_HOUR_END)
        hours = int((close_dt - first_end).total_seconds() // 3600)
        return [(open_dt, first_end)] + [(first_end + timedelta(hours=i), first_end + timedelta(hours=i + 1))
                                         for i in range(hours)]
    if minutes == SESSION_MINUTES:
        return [(open_dt, close_dt)]
    raise ValueError(f"no window grid for {minutes} minutes")


def next_session_start(now: datetime) -> datetime:
    """The open of tomorrow. Every calendar day is a candidate: a day without trades is found out
    from the contract numbers inside run_session and costs one short wake-up."""
    return at(now.date() + timedelta(days=1), MARKET_OPEN)


def boundary_stamp(loaded_at: datetime, last_ok: datetime | None) -> datetime:
    """Time stamped on the NEW trades of a scrape. A floorsheet has no trade time, so a trade is stamped
    with the scrape time - except for the first scrape right after a 15m boundary: its new trades
    happened (almost all) in the minute BEFORE the boundary, so they are stamped 1s before it and land
    in the window that just closed. (The 10:45 open itself is no boundary: nothing precedes it.)"""
    open_dt = at(loaded_at.date(), MARKET_OPEN)
    k = int((loaded_at - open_dt).total_seconds() // 900)
    if k < 1 or k > SESSION_MINUTES // 15:
        return loaded_at
    boundary = open_dt + timedelta(minutes=15 * k)
    if (loaded_at - boundary).total_seconds() > BOUNDARY_SLACK_SECONDS:
        return loaded_at
    if last_ok is not None and last_ok >= boundary:
        return loaded_at                # not the first scrape after the boundary
    return boundary - timedelta(seconds=1)


def next_cycle_slot(started: datetime) -> datetime:
    """Next hh:mm:SCRAPE_SECOND at least MIN_CYCLE_GAP_SECONDS after `started` (already past -> run now)."""
    slot = started.replace(second=SCRAPE_SECOND, microsecond=0)
    while slot < started + timedelta(seconds=MIN_CYCLE_GAP_SECONDS):
        slot += timedelta(minutes=1)
    return slot


# ==============================================================
# 3. MODELS
# ==============================================================

class ProviderError(Exception):
    """The floorsheet page could not be loaded or understood."""


@dataclass(frozen=True)
class TradeRow:
    contract_no: str
    sn: int             # SN column of the floorsheet (informational)
    ord: int            # int(contract_no): orders trades inside a day
    symbol: str
    buyer: str
    seller: str
    qty: int
    rate_c: int         # rate in paisa (exact integer arithmetic)
    amount_c: int


@dataclass
class ScrapeResult:
    asof: datetime | None = None       # page "As of" time (NPT)
    loaded_at: datetime | None = None  # when the page snapshot was read (NPT)
    rows: list[dict] = field(default_factory=list)   # NEW raw rows only
    pages: int = 0
    direction: str = ""                # 'desc' (newest first) / 'asc' / 'single'
    note: str = ""                     # why there are no rows, when relevant
    page_dates: Counter = field(default_factory=Counter)   # contract-number dates seen on page 1
    asof_changed: bool = False         # "As of" differs from the previous good cycle


# ==============================================================
# 4. LOCAL STORE (SQLite)
# ==============================================================

def default_snapshot_path(db_path: Path | str) -> Path:
    """CI cache copy of the local DB: <db dir>/cache/<db stem>.snapshot.db - ONE plain file, never -wal / -shm."""
    p = Path(db_path)
    return p.parent / "cache" / f"{p.stem}.snapshot.db"


def sqlite_sidecars(path: Path | str) -> list[Path]:
    """Files SQLite keeps next to a database while it is open / mid-write."""
    return [Path(str(path) + suffix) for suffix in ("-wal", "-shm", "-journal")]


def verify_sqlite_file(path: Path | str, full: bool = True) -> tuple[bool, str]:
    """Open a SQLite file READ-ONLY and run PRAGMA integrity_check (full) or quick_check. -> (ok, detail)."""
    p = Path(path)
    if not p.is_file():
        return False, "file missing"
    if p.stat().st_size == 0:
        return False, "file is empty"
    con = None
    try:
        con = sqlite3.connect(f"{p.resolve().as_uri()}?mode=ro", uri=True, timeout=30)
        rows = con.execute("PRAGMA integrity_check" if full else "PRAGMA quick_check").fetchall()
        if len(rows) == 1 and rows[0][0] == "ok":
            return True, "ok"
        shown = "; ".join(str(r[0]) for r in rows[:3]) or "no result"
        return False, shown + (f" ... (+{len(rows) - 3} more problem line(s))" if len(rows) > 3 else "")
    except sqlite3.Error as exc:
        return False, str(exc)
    finally:
        if con is not None:
            con.close()


class LocalStore:
    """Local, restart-safe state: the trades seen today, which of them are
    already pushed to Postgres, which windows are closed / partial.

    Durability model (CI): the live db (+ -wal / -shm) is NEVER cached. A verified single-file snapshot is
    written with SQLite's online-backup API and swapped in atomically; the next run restores only that."""

    def __init__(self, path: Path | str, snapshot_path: Path | str | None = None):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.snapshot_path = Path(snapshot_path) if snapshot_path else default_snapshot_path(self.path)
        self._pending_salvage: Path | None = None      # quarantined DB whose rows may still be recoverable
        self._last_snapshot_at = float("-inf")         # time.monotonic() of the last snapshot attempt
        self._closed = False
        self._restore_from_snapshot()
        self.con = self._connect_checked()
        self._create_schema()
        self._salvage_pending()

    # ---- start-up: restore / open / quarantine -------------------------
    def _restore_from_snapshot(self) -> None:
        """CI start: the runner has no live DB, only the cached snapshot. Restore it only if (a) no live DB exists
        and (b) the snapshot passes a full integrity_check. A live DB is never overwritten, and -wal / -shm files
        that have no main DB are stale leftovers: they are set aside, never paired with a restored file."""
        if self.path.exists():
            if self.snapshot_path.exists():
                log.info("local DB %s already present; cached snapshot %s not restored", self.path, self.snapshot_path)
            return
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        for side in sqlite_sidecars(self.path):
            if side.exists():
                target = Path(str(side) + f".orphan_{stamp}")
                os.replace(side, target)
                log.warning("stale SQLite sidecar without a main DB set aside: %s", target)
        if not self.snapshot_path.exists():
            log.info("no local DB and no cached snapshot: starting with an empty cache")
            return
        ok, detail = verify_sqlite_file(self.snapshot_path, full=True)
        if not ok:
            target = Path(str(self.path) + f".corrupt_{stamp}.snapshot")
            os.replace(self.snapshot_path, target)
            log.error("cached snapshot FAILED integrity_check (%s); not restored. Preserved as %s", detail, target)
            self._pending_salvage = target
            return
        tmp = self.path.with_name(self.path.name + ".restore.tmp")
        shutil.copy2(self.snapshot_path, tmp)
        ok, detail = verify_sqlite_file(tmp, full=False)       # the copy itself must be clean too
        if not ok:
            tmp.unlink(missing_ok=True)
            raise RuntimeError(f"snapshot copy to {self.path} is not a clean database ({detail}); stopping safely")
        os.replace(tmp, self.path)
        log.info("restored verified snapshot %s -> %s (integrity_check ok, %.1f MB)",
                 self.snapshot_path, self.path, self.path.stat().st_size / 1e6)

    def _connect_checked(self) -> sqlite3.Connection:
        """Open SQLite safely; quarantine a malformed local cache and start fresh.

        The corrupt database is preserved (with WAL/SHM sidecars if present) for
        later forensic/recovery attempts. This local DB is a cache; PostgreSQL is
        the durable store. Never silently delete the damaged file. Readable rows of the damaged file are
        merged into the new cache when (and only when) every table could be read completely (_salvage_pending).
        """
        con = sqlite3.connect(str(self.path), timeout=30)
        con.execute("PRAGMA busy_timeout=30000")
        try:
            result = con.execute("PRAGMA quick_check").fetchone()
            if result and result[0] == "ok":
                con.execute("PRAGMA journal_mode=WAL")
                con.execute("PRAGMA synchronous=FULL")
                con.execute("PRAGMA temp_store=MEMORY")
                log.info("SQLite quick_check on %s: ok", self.path)
                return con
            detail = result[0] if result else "quick_check returned no result"
        except sqlite3.DatabaseError as exc:
            detail = str(exc)
        con.close()
        self._pending_salvage = self._quarantine_corrupt_files(detail)
        con = sqlite3.connect(str(self.path), timeout=30)
        con.execute("PRAGMA busy_timeout=30000")
        con.execute("PRAGMA journal_mode=WAL")
        con.execute("PRAGMA synchronous=FULL")
        con.execute("PRAGMA temp_store=MEMORY")
        return con

    def _quarantine_corrupt_files(self, reason: str) -> Path | None:
        """Rename corrupt SQLite files rather than deleting them. Returns the quarantined main file (or None)."""
        base = datetime.now().strftime("%Y%m%d_%H%M%S")
        lines = str(reason).splitlines() or [str(reason)]
        short = "; ".join(lines[:3]) + (f" ... (+{len(lines) - 3} more problem line(s))" if len(lines) > 3 else "")
        log.error("SQLite integrity check failed (%s). Quarantining local DB and rebuilding cache.", short)
        stamp, n = base, 0
        while any(Path(str(self.path) + f".corrupt_{stamp}" + suffix).exists() for suffix in ("", "-wal", "-shm")):
            n += 1
            stamp = f"{base}_{n}"                       # never overwrite an earlier preserved file
        main_target: Path | None = None
        for suffix in ("", "-wal", "-shm"):
            source = Path(str(self.path) + suffix)
            if source.exists():
                target = Path(str(self.path) + f".corrupt_{stamp}" + suffix)
                try:
                    os.replace(source, target)
                    log.warning("Preserved damaged SQLite file: %s", target)
                    if suffix == "":
                        main_target = target
                except OSError as exc:
                    log.exception("Could not quarantine %s: %s", source, exc)
                    raise RuntimeError(f"Unable to preserve corrupted SQLite file {source}; stopping safely") from exc
        return main_target

    def _salvage_pending(self) -> None:
        """Merge the readable rows of a just-quarantined DB into the fresh cache (all-or-nothing, see _salvage_from)."""
        src, self._pending_salvage = self._pending_salvage, None
        if src is None or not src.exists():
            return
        try:
            self._salvage_from(src)
        except Exception:
            log.exception("salvage from %s failed; continuing with an empty cache (damaged file stays preserved)", src)

    def _salvage_from(self, src: Path) -> None:
        """Valid cached trades must not be thrown away silently. Work on a COPY (the preserved file stays untouched):
        read every table straight from its table b-tree (NOT INDEXED, so index-only damage cannot hurt) and merge
        them in one transaction - but only if EVERY table was read completely. A partial trades table would leave
        silent gaps in already-closed candle windows, so then nothing is merged and the cache is rebuilt from the
        floorsheet (the damaged file is kept). The -shm file is never copied: SQLite rebuilds it from the WAL."""
        tables = ("trades", "closed_windows", "partial_windows", "meta")
        with tempfile.TemporaryDirectory(prefix="floorsheet_salvage_") as tmp:
            work = Path(tmp) / "salvage.db"
            shutil.copy2(src, work)
            wal = Path(str(src) + "-wal")
            if wal.exists():
                shutil.copy2(wal, Path(str(work) + "-wal"))
            old = sqlite3.connect(str(work), timeout=30)
            try:
                collected: dict[str, tuple[list[str], list[tuple]]] = {}
                for t in tables:
                    try:
                        src_cols = [r[1] for r in old.execute(f"PRAGMA table_info({t})")]
                        dst_cols = [r[1] for r in self.con.execute(f"PRAGMA table_info({t})")]
                        cols = [c for c in dst_cols if c in src_cols]
                        rows = old.execute(f"SELECT {','.join(cols)} FROM {t} NOT INDEXED").fetchall() if cols else []
                    except sqlite3.DatabaseError as exc:
                        log.error("salvage: table %s is not completely readable (%s); NOTHING merged - the cache is "
                                  "rebuilt from the floorsheet. Damaged file kept: %s", t, exc, src)
                        return
                    collected[t] = (cols, rows)
            finally:
                old.close()
        counts = {}
        try:
            with self.con:
                for t, (cols, rows) in collected.items():
                    if not rows:
                        counts[t] = 0
                        continue
                    before = self.con.total_changes
                    self.con.executemany(
                        f"INSERT OR IGNORE INTO {t} ({','.join(cols)}) VALUES ({','.join('?' * len(cols))})", rows)
                    counts[t] = self.con.total_changes - before
        except sqlite3.Error as exc:
            log.error("salvage: merge failed (%s); rolled back, cache rebuilt from the floorsheet. Damaged file kept: %s",
                      exc, src)
            return
        log.warning("salvage: recovered %d trade(s), %d closed + %d partial window(s), %d meta row(s) from %s "
                    "(every table was fully readable; the damage was outside the table data)",
                    counts["trades"], counts["closed_windows"], counts["partial_windows"], counts["meta"], src)

    # ---- durability: checkpoint / snapshot / clean shutdown -------------
    def checkpoint(self, reason: str = "") -> bool:
        """PRAGMA wal_checkpoint(TRUNCATE): move every committed WAL frame into the main file and empty the WAL."""
        tag = f" [{reason}]" if reason else ""
        for attempt in range(1, CHECKPOINT_ATTEMPTS + 1):
            try:
                busy, wal_pages, moved = self.con.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            except sqlite3.Error as exc:
                log.error("WAL checkpoint(TRUNCATE)%s failed: %s", tag, exc)
                return False
            if busy == 0:
                wal = Path(str(self.path) + "-wal")
                log.info("WAL checkpoint(TRUNCATE)%s ok: busy=0 wal_pages=%s checkpointed_pages=%s wal_file=%s bytes",
                         tag, wal_pages, moved, wal.stat().st_size if wal.exists() else 0)
                return True
            log.warning("WAL checkpoint(TRUNCATE)%s busy (attempt %d/%d)", tag, attempt, CHECKPOINT_ATTEMPTS)
            time.sleep(0.5 * attempt)
        log.error("WAL checkpoint(TRUNCATE)%s did not complete; the WAL stays and is replayed on the next open", tag)
        return False

    def snapshot(self, reason: str = "") -> bool:
        """Write a VERIFIED, single-file copy of the live DB for the CI cache. Built beside the target with SQLite's
        online-backup API (a consistent view that includes the WAL), converted to journal_mode=DELETE, checked with
        PRAGMA integrity_check, fsynced, then swapped in atomically. Any problem keeps the previous snapshot."""
        tag = f" [{reason}]" if reason else ""
        self._last_snapshot_at = time.monotonic()
        tmp = self.snapshot_path.with_name(self.snapshot_path.name + ".tmp")
        self.snapshot_path.parent.mkdir(parents=True, exist_ok=True)

        def wipe() -> None:
            for f in (tmp, *sqlite_sidecars(tmp)):
                f.unlink(missing_ok=True)

        wipe()
        try:
            dest = sqlite3.connect(str(tmp), timeout=30)
            try:
                self.con.backup(dest)
            finally:
                dest.close()
            dest = sqlite3.connect(str(tmp), timeout=30)       # reopen: the header may still say "WAL"
            try:
                mode = dest.execute("PRAGMA journal_mode=DELETE").fetchone()[0]
                rows = dest.execute("PRAGMA integrity_check").fetchall()
                trades = dest.execute("SELECT COUNT(*) FROM trades").fetchone()[0]
            finally:
                dest.close()
            left = [f.name for f in sqlite_sidecars(tmp) if f.exists()]
            if len(rows) != 1 or rows[0][0] != "ok" or str(mode).lower() != "delete" or left:
                log.error("cache snapshot%s REJECTED (integrity_check=%s, journal_mode=%s, sidecars=%s); "
                          "previous snapshot kept", tag, [r[0] for r in rows[:3]], mode, left)
                wipe()
                return False
            with open(tmp, "rb") as fh:
                os.fsync(fh.fileno())
            os.replace(tmp, self.snapshot_path)
            log.info("cache snapshot%s written: %s (%d trade row(s), %.1f MB, integrity_check ok, single file)",
                     tag, self.snapshot_path, trades, self.snapshot_path.stat().st_size / 1e6)
            return True
        except Exception:
            log.exception("cache snapshot%s failed; previous snapshot kept", tag)
            wipe()
            return False

    def maybe_snapshot(self) -> None:
        """Periodic snapshot: first call right away, then every SNAPSHOT_INTERVAL_SECONDS."""
        if time.monotonic() - self._last_snapshot_at >= SNAPSHOT_INTERVAL_SECONDS:
            self.snapshot("periodic")

    def _create_schema(self) -> None:
        self.con.executescript("""
            CREATE TABLE IF NOT EXISTS trades (
                trade_date   TEXT    NOT NULL,
                contract_no  TEXT    NOT NULL,
                ord          INTEGER NOT NULL,
                sn           INTEGER NOT NULL DEFAULT 0,
                symbol       TEXT    NOT NULL,
                buyer        TEXT    NOT NULL,
                seller       TEXT    NOT NULL,
                qty          INTEGER NOT NULL,
                rate_c       INTEGER NOT NULL,
                amount_c     INTEGER NOT NULL,
                seen_at      TEXT    NOT NULL,
                bucket15     TEXT    NOT NULL,
                bucket60     TEXT    NOT NULL,
                daily_synced INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (trade_date, contract_no)
            );
            CREATE INDEX IF NOT EXISTS ix_trades_symbol ON trades (trade_date, symbol);
            CREATE INDEX IF NOT EXISTS ix_trades_b15 ON trades (bucket15);
            CREATE INDEX IF NOT EXISTS ix_trades_b60 ON trades (bucket60);
            CREATE INDEX IF NOT EXISTS ix_trades_unsynced ON trades (trade_date, symbol) WHERE daily_synced = 0;
            CREATE INDEX IF NOT EXISTS ix_trades_sym_ord ON trades (trade_date, symbol, ord);
            CREATE TABLE IF NOT EXISTS closed_windows (
                timeframe TEXT NOT NULL, bucket_start TEXT NOT NULL,
                PRIMARY KEY (timeframe, bucket_start)
            );
            CREATE TABLE IF NOT EXISTS partial_windows (
                timeframe TEXT NOT NULL, bucket_start TEXT NOT NULL,
                PRIMARY KEY (timeframe, bucket_start)
            );
            CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        """)
        if "sn" not in {r[1] for r in self.con.execute("PRAGMA table_info(trades)")}:
            self.con.execute("ALTER TABLE trades ADD COLUMN sn INTEGER NOT NULL DEFAULT 0")
        self.con.commit()

    # ---- trades ---------------------------------------------------------
    def seen_contracts(self, trade_date: date) -> set[str]:
        cur = self.con.execute("SELECT contract_no FROM trades WHERE trade_date = ?", (trade_date.isoformat(),))
        return {r[0] for r in cur}

    def previous_overlap(self, trade_date: date, contract_nos: list[str]) -> int:
        """How many of these contract numbers already exist on EARLIER dates."""
        total = 0
        for i in range(0, len(contract_nos), SQLITE_CHUNK):
            chunk = contract_nos[i : i + SQLITE_CHUNK]
            marks = ",".join("?" * len(chunk))
            total += self.con.execute(
                f"SELECT COUNT(*) FROM trades WHERE trade_date < ? AND contract_no IN ({marks})",
                (trade_date.isoformat(), *chunk),
            ).fetchone()[0]
        return total

    def insert_trades(self, trade_date: date, seen_at: datetime, rows: list[TradeRow]) -> int:
        b15 = bucket_start(seen_at, 15).isoformat()
        b60 = bucket_start(seen_at, 60).isoformat()
        before = self.con.total_changes
        self.con.executemany(
            "INSERT OR IGNORE INTO trades (trade_date, contract_no, ord, sn, symbol, buyer, seller, qty, "
            "rate_c, amount_c, seen_at, bucket15, bucket60) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [
                (trade_date.isoformat(), r.contract_no, r.ord, r.sn, r.symbol, r.buyer, r.seller, r.qty,
                 r.rate_c, r.amount_c, seen_at.isoformat(), b15, b60)
                for r in rows
            ],
        )
        self.con.commit()
        return self.con.total_changes - before

    def dates_with_trades(self) -> list[date]:
        cur = self.con.execute("SELECT DISTINCT trade_date FROM trades ORDER BY trade_date")
        return [date.fromisoformat(r[0]) for r in cur]

    def last_rates_before(self, trade_date: date, before_iso: str) -> dict[str, int]:
        """Last traded rate (paisa) per symbol among trades first seen before `before_iso`."""
        cur = self.con.execute(
            """WITH t AS (SELECT symbol, rate_c,
                                 ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY ord DESC) AS d
                          FROM trades WHERE trade_date = ? AND seen_at < ?)
               SELECT symbol, rate_c FROM t WHERE d = 1""",
            (trade_date.isoformat(), before_iso),
        )
        return {s: r for s, r in cur}

    def last_contract(self, trade_date: date) -> tuple[str, int] | None:
        """(contract_no, sn) of the newest stored trade of that day: the resume point."""
        return self.con.execute(
            "SELECT contract_no, sn FROM trades WHERE trade_date = ? ORDER BY ord DESC LIMIT 1",
            (trade_date.isoformat(),),
        ).fetchone()

    # ---- daily (market_snapshot) -----------------------------------------
    def unsynced_dates(self) -> list[date]:
        cur = self.con.execute("SELECT DISTINCT trade_date FROM trades WHERE daily_synced = 0 ORDER BY trade_date")
        return [date.fromisoformat(r[0]) for r in cur]

    def unsynced_symbols(self, trade_date: date) -> list[str]:
        cur = self.con.execute(
            "SELECT DISTINCT symbol FROM trades WHERE trade_date = ? AND daily_synced = 0",
            (trade_date.isoformat(),),
        )
        return [r[0] for r in cur]

    # Ordering of a day's trades: by contract number (sequential in time) => open = first trade, close = last trade.

    def daily_aggregates(self, trade_date: date, symbols: list[str]) -> dict[str, dict]:
        """Whole-day figures per symbol: open (first trade), ltp (last trade),
        high, low, volume, amount. Computed from ALL of that day's trades."""
        out: dict[str, dict] = {}
        for i in range(0, len(symbols), SQLITE_CHUNK):
            chunk = symbols[i : i + SQLITE_CHUNK]
            marks = ",".join("?" * len(chunk))
            cur = self.con.execute(
                f"""WITH t AS (
                        SELECT symbol, rate_c, qty, amount_c, seen_at,
                               ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY ord ASC)  AS a,
                               ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY ord DESC) AS d
                        FROM trades WHERE trade_date = ? AND symbol IN ({marks}))
                    SELECT symbol,
                           MAX(CASE WHEN a = 1 THEN rate_c END),
                           MAX(CASE WHEN d = 1 THEN rate_c END),
                           MAX(rate_c), MIN(rate_c), SUM(qty), SUM(amount_c), COUNT(*),
                           MAX(seen_at)
                    FROM t GROUP BY symbol""",
                (trade_date.isoformat(), *chunk),
            )
            for sym, o, last, hi, lo, vol, amt, cnt, seen in cur:
                out[sym] = {"open_c": o, "ltp_c": last, "high_c": hi, "low_c": lo, "volume": vol, "amount_c": amt,
                            "transactions": cnt, "last_seen": datetime.fromisoformat(seen)}
        return out

    def mark_synced(self, trade_date: date, symbols: list[str]) -> None:
        for i in range(0, len(symbols), SQLITE_CHUNK):
            chunk = symbols[i : i + SQLITE_CHUNK]
            marks = ",".join("?" * len(chunk))
            self.con.execute(
                f"UPDATE trades SET daily_synced = 1 WHERE trade_date = ? AND symbol IN ({marks})",
                (trade_date.isoformat(), *chunk),
            )
        self.con.commit()

    # ---- candle windows -------------------------------------------------
    def window_stats(self, column: str, bucket: str) -> list[tuple]:
        """Per symbol, ONLY from trades first seen inside this window:
        (symbol, open_c, high_c, low_c, close_c, volume, amount_c).
        'bucket1d' = the whole trading day (the window label starts with its date)."""
        assert column in ("bucket15", "bucket60", "bucket1d")
        where, param = ("trade_date = ?", bucket[:10]) if column == "bucket1d" else (f"{column} = ?", bucket)
        cur = self.con.execute(
            f"""WITH t AS (
                    SELECT symbol, rate_c, qty, amount_c,
                           ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY ord ASC)  AS a,
                           ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY ord DESC) AS d
                    FROM trades WHERE {where})
                SELECT symbol,
                       MAX(CASE WHEN a = 1 THEN rate_c END), MAX(rate_c), MIN(rate_c),
                       MAX(CASE WHEN d = 1 THEN rate_c END), SUM(qty), SUM(amount_c)
                FROM t GROUP BY symbol""",
            (param,),
        )
        return cur.fetchall()

    def is_closed(self, timeframe: str, bucket: str) -> bool:
        return self.con.execute(
            "SELECT 1 FROM closed_windows WHERE timeframe = ? AND bucket_start = ?", (timeframe, bucket)
        ).fetchone() is not None

    def mark_closed(self, timeframe: str, bucket: str) -> None:
        self.con.execute("INSERT OR IGNORE INTO closed_windows VALUES (?, ?)", (timeframe, bucket))
        self.con.commit()

    def is_partial(self, timeframe: str, bucket: str) -> bool:
        return self.con.execute(
            "SELECT 1 FROM partial_windows WHERE timeframe = ? AND bucket_start = ?", (timeframe, bucket)
        ).fetchone() is not None

    def mark_partial(self, timeframe: str, bucket: str) -> None:
        self.con.execute("INSERT OR IGNORE INTO partial_windows VALUES (?, ?)", (timeframe, bucket))
        self.con.commit()

    def day_has_partial(self, day: date) -> bool:
        """Any 15m / 1h window of this day flagged partial (used for the 1d candle)."""
        return self.con.execute(
            "SELECT 1 FROM partial_windows WHERE substr(bucket_start, 1, 10) = ? LIMIT 1", (day.isoformat(),)
        ).fetchone() is not None

    # ---- meta / housekeeping -------------------------------------------
    def get_last_ok(self) -> datetime | None:
        row = self.con.execute("SELECT value FROM meta WHERE key = 'last_ok_at'").fetchone()
        return datetime.fromisoformat(row[0]) if row else None

    def set_last_ok(self, when: datetime) -> None:
        self.con.execute("INSERT OR REPLACE INTO meta VALUES ('last_ok_at', ?)", (when.isoformat(),))
        self.con.commit()

    def purge(self, today: date) -> None:
        """Drop old cache rows atomically; rebuild cache if corruption is detected."""
        cutoff = (today - timedelta(days=RETENTION_DAYS)).isoformat()
        try:
            with self.con:
                self.con.execute("DELETE FROM trades WHERE trade_date < ?", (cutoff,))
                self.con.execute("DELETE FROM closed_windows WHERE substr(bucket_start, 1, 10) < ?", (cutoff,))
                self.con.execute("DELETE FROM partial_windows WHERE substr(bucket_start, 1, 10) < ?", (cutoff,))
                self.con.execute("DELETE FROM meta WHERE key LIKE 'presession:%'")     # legacy keys, no longer written
        except sqlite3.DatabaseError as exc:
            if "malformed" not in str(exc).lower() and "corrupt" not in str(exc).lower():
                raise
            log.exception("SQLite corruption detected during purge; rebuilding local cache")
            try:
                self.con.close()
            except Exception:
                pass
            self._pending_salvage = self._quarantine_corrupt_files(str(exc))
            self.con = sqlite3.connect(str(self.path), timeout=30)
            self.con.execute("PRAGMA busy_timeout=30000")
            self.con.execute("PRAGMA journal_mode=WAL")
            self.con.execute("PRAGMA synchronous=FULL")
            self.con.execute("PRAGMA temp_store=MEMORY")
            self._create_schema()
            self._salvage_pending()
            with self.con:
                self.con.execute("DELETE FROM trades WHERE trade_date < ?", (cutoff,))
                self.con.execute("DELETE FROM closed_windows WHERE substr(bucket_start, 1, 10) < ?", (cutoff,))
                self.con.execute("DELETE FROM partial_windows WHERE substr(bucket_start, 1, 10) < ?", (cutoff,))
                self.con.execute("DELETE FROM meta WHERE key LIKE 'presession:%'")     # legacy keys, no longer written

    def close(self) -> None:
        """Clean shutdown (idempotent): checkpoint + truncate the WAL, write a verified snapshot, close the
        connection, then confirm no WAL is left behind."""
        if self._closed:
            return
        self._closed = True
        try:
            self.checkpoint("shutdown")
            self.snapshot("shutdown")
        except Exception:
            log.exception("clean-shutdown steps failed")
        finally:
            try:
                self.con.close()
            except Exception:
                log.exception("closing the local SQLite connection failed")
        wal = Path(str(self.path) + "-wal")
        log.info("local SQLite store closed (wal_file=%s)",
                 f"{wal.stat().st_size} bytes" if wal.exists() else "absent")


# ==============================================================
# 5. PROVIDER (Selenium)
# ==============================================================

# --- helpers carried over from the original scraper (unchanged) -----------

def _log(msg=""):
    """Route the original scraper's print() messages into logging, keeping
    its [warn] / [error] tags as log levels."""
    text = str(msg).strip()
    if text.startswith("[error]"):
        log.error(text[len("[error]"):].strip())
    elif text.startswith("[warn]"):
        log.warning(text[len("[warn]"):].strip())
    elif text:
        log.info(text)


# ==================================================
# Chrome setup
# ==================================================

def build_driver():
    chrome_options = Options()
    if HEADLESS:
        chrome_options.add_argument("--headless=new")
    chrome_options.add_argument("--disable-gpu")
    chrome_options.add_argument("--no-sandbox")
    chrome_options.add_argument("--disable-dev-shm-usage")  # helps in CI containers
    chrome_options.add_argument("--window-size=1920,1080")
    chrome_options.add_argument(
        "--user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/151.0.0.0 Safari/537.36"
    )
    # nepalstock.com is an Angular SPA; obvious automation can get an
    # empty/partial page, so hide the usual automation flags.
    chrome_options.add_argument("--disable-blink-features=AutomationControlled")
    chrome_options.page_load_strategy = "eager"      # do not wait for images / subresources
    chrome_options.add_experimental_option("prefs", {"profile.managed_default_content_settings.images": 2})
    chrome_options.add_experimental_option("excludeSwitches", ["enable-automation"])
    chrome_options.add_experimental_option("useAutomationExtension", False)

    driver = webdriver.Chrome(options=chrome_options)
    driver.execute_cdp_cmd(
        "Page.addScriptToEvaluateOnNewDocument",
        {"source": "Object.defineProperty(navigator, 'webdriver', {get: () => undefined})"},
    )
    return driver


# ==================================================
# Helpers (unchanged from the original scraper)
# ==================================================


def dump_debug_artifacts(driver, tag):
    """Save a screenshot + full HTML of the current page so a CI failure can
    actually be diagnosed instead of just logging 'not found'. These get
    written next to the script; upload them as a workflow artifact (see the
    actions/upload-artifact step suggested in the accompanying notes)."""
    debug_dir = Path(__file__).resolve().parent / "_debug"
    debug_dir.mkdir(exist_ok=True)
    try:
        driver.save_screenshot(str(debug_dir / f"{tag}.png"))
        (debug_dir / f"{tag}.html").write_text(driver.page_source, encoding="utf-8")
        _log(f"  [debug] saved {tag}.png / {tag}.html -> {debug_dir}")
    except Exception as e:
        _log(f"  [debug] could not save debug artifacts: {e}")

def get_floorsheet_table(driver):
    """Find the floorsheet table robustly (class string in the live site
    doesn't match what the original script expected)."""
    soup = BeautifulSoup(driver.page_source, "html.parser")

    # Prefer the table inside the .table-responsive wrapper, since that's
    # unique to the floorsheet grid on this page.
    wrapper = soup.find("div", class_="table-responsive")
    table = wrapper.find("table") if wrapper else soup.find("table", class_="table")
    return table

def clean_number_text(text):
    """Normalize a numeric cell's raw text so pd.to_numeric parses it
    correctly. NEPSE renders quantity/rate/amount with thousands
    separators (e.g. "1,234.50") and sometimes non-breaking-space padding.
    The original code only stripped commas from the `amount` column, so
    any quantity or rate over 999 (extremely common) silently became NaN
    — i.e. "empty" — during the later numeric conversion, which is the
    main thing that was throwing off downstream calculations."""
    if text is None:
        return ""
    return text.replace("\xa0", " ").strip().replace(",", "")

# One browser round-trip returns the cell text; no page_source + BeautifulSoup parsing.
_TBODY_JS = ("const t = document.querySelector('div.table-responsive table') || document.querySelector('table.table');"
             " const b = t ? t.querySelector('tbody') : null;")
_ROWS_JS = _TBODY_JS + r"""
if (!b) return null;
return Array.from(b.querySelectorAll('tr')).map(tr =>
    Array.from(tr.querySelectorAll('td')).map(td => (td.textContent || '').replace(/\u00a0/g, ' ').trim()));
"""
_COUNT_JS = _TBODY_JS + " return b ? b.querySelectorAll('tr').length : 0;"
_FIRST_JS = _TBODY_JS + r"""
if (!b) return null;
const tr = b.querySelector('tr');
if (!tr) return null;
const td = tr.querySelectorAll('td');
return td.length >= 2 ? td[1].textContent.trim() : null;
"""


def get_first_transaction_no(driver):
    return driver.execute_script(_FIRST_JS)


# The page's data time: <div class="table__asofdate"><span>As of Nov 30, 2026, 10:45:00 AM</span></div>.
# (The old `.ticker__date` element now holds only the words "As of".)
ASOF_SELECTOR = ".table__asofdate span"
# Fallbacks stay tied to the table banner's class: a page-wide "As of" search could pick up another widget's time.
ASOF_SELECTORS = (ASOF_SELECTOR, ".table__asofdate", "[class*='asofdate']")


def _find_asof(driver) -> tuple[str, datetime | None]:
    """(banner text, parsed time). The first selector with a valid date + time wins; otherwise the first
    non-empty text (or '') and None. Never raises."""
    seen = ""
    for selector in ASOF_SELECTORS:
        try:
            for el in driver.find_elements(By.CSS_SELECTOR, selector):
                raw = (el.text or el.get_attribute("textContent") or "").strip()
                if not raw:
                    continue
                try:
                    return raw, parse_asof_text(raw)
                except ProviderError:
                    seen = seen or raw
        except Exception:
            continue            # element went stale while Angular re-rendered: the caller polls again
    return seen, None


def _asof_text(driver) -> str:
    """Raw banner text, or '' when the element is missing (change detection only - never raises)."""
    return _find_asof(driver)[0]


_DIAG_JS = r"""
const q = s => document.querySelector(s);
const sel = q('div.table__perpage select') || q('div.box__filter--field select');
const area = q('.table__asofdate') || q('.table__perpage') || q('div.table-responsive') || document.body;
const host = (area && area.parentElement) || area;
const pg = q('.pagination, pagination-controls');
return {readyState: document.readyState, pageSize: sel ? sel.value : null,
        pagination: pg ? pg.textContent.replace(/\s+/g, ' ').trim().slice(0, 300) : null,
        html: host ? host.outerHTML.slice(0, 2000) : null};
"""


def log_page_diagnostics(driver, tag: str, page_no: int | None = None) -> None:
    """Everything needed to tell a loading problem from changed HTML or an unexpected page. Never raises."""
    def get(fn):
        try:
            return fn()
        except Exception as e:
            return f"<unavailable: {e}>"
    log.warning("diagnostics [%s]: url=%s title=%r pagination_page=%s rows=%s first_contract=%s", tag,
                get(lambda: driver.current_url), get(lambda: driver.title), page_no,
                get(lambda: _current_row_count(driver)), get(lambda: get_first_transaction_no(driver)))
    log.warning("diagnostics [%s]: %s", tag, get(lambda: driver.execute_script(_DIAG_JS)))
    get(lambda: dump_debug_artifacts(driver, tag))


def find_next_button(driver):
    """Locate the 'Next' pagination link by its visible text, and make sure
    it isn't the disabled state."""
    try:
        candidates = driver.find_elements(
            By.XPATH,
            "//a[contains(normalize-space(.), 'Next')] | //li[contains(@class,'next')]//a"
        )
    except Exception:
        return None

    for el in candidates:
        try:
            parent_class = el.find_element(By.XPATH, "./..").get_attribute("class") or ""
            el_class = el.get_attribute("class") or ""
            if "disabled" in parent_class.lower() or "disabled" in el_class.lower():
                continue
            return el
        except Exception:
            continue

    return None

def _current_row_count(driver):
    """Row count of the floorsheet tbody right now (0 if not present)."""
    return driver.execute_script(_COUNT_JS) or 0


def wait_for_rows(driver, timeout=PAGE_LOAD_TIMEOUT):
    """Block until the floorsheet tbody actually has at least one <tr>.
    Presence of the <table> element is not enough — on this site the table
    shell renders immediately while the rows are filled in later by an
    async API call, and that call can be slower (or blocked) on a CI
    runner than on a local machine."""
    return WebDriverWait(driver, timeout, poll_frequency=DOM_POLL_SECONDS).until(
        lambda d: _current_row_count(d) > 0
    )


def wait_for_stable_table(driver, timeout=PAGE_LOAD_TIMEOUT, settle_time=DOM_POLL_SECONDS, required_stable_checks=2):
    """Block until the row count of the floorsheet tbody stops changing.

    `wait_for_rows` only proves rows exist — it doesn't prove the async
    render is *done*. On a slow connection (common for CI runners hitting
    this site) a page can transiently show a partial row set (e.g. 8 of
    ~50 rows) that satisfies "at least one row" but is not the final page,
    which is the main source of silently missed rows. This polls the row
    count and only returns once it has held steady for a few checks in a
    row, or returns False if it never stabilizes within `timeout`.
    """
    end_time = time.time() + timeout
    last_count = -1
    stable_checks = 0
    while time.time() < end_time:
        count = _current_row_count(driver)
        if count > 0 and count == last_count:
            stable_checks += 1
            if stable_checks >= required_stable_checks:
                return True
        else:
            stable_checks = 0
        last_count = count
        time.sleep(settle_time)
    return False


def _click_filter_submit_button(driver):
    """Some filter panels (business date / symbol / items-per-page, etc.)
    only actually apply once a 'Search'/'Filter'/'Apply' button next to the
    fields is clicked — the dropdown's own 'change' event isn't guaranteed
    to trigger the real data refetch on every such app. Confirmed via
    devtools: this app's button is `button.box__filter--search` (labeled
    "Filter") inside `div.box__filter--btns`. That's tried first; a
    generic Search/Filter/Apply text match is kept as a fallback in case
    the class ever changes. If neither is found, this is a no-op, so it
    never breaks a page where the dropdown already applies immediately on
    change."""
    try:
        btn = driver.find_element(By.CSS_SELECTOR, "button.box__filter--search")
        if btn.is_displayed() and btn.is_enabled():
            driver.execute_script("arguments[0].click();", btn)
            return True
    except Exception:
        pass

    xpath = (
        "//div[contains(@class,'box__filter')]"
        "//button[contains(translate(normalize-space(.),"
        "'ABCDEFGHIJKLMNOPQRSTUVWXYZ','abcdefghijklmnopqrstuvwxyz'),'search') "
        "or contains(translate(normalize-space(.),"
        "'ABCDEFGHIJKLMNOPQRSTUVWXYZ','abcdefghijklmnopqrstuvwxyz'),'filter') "
        "or contains(translate(normalize-space(.),"
        "'ABCDEFGHIJKLMNOPQRSTUVWXYZ','abcdefghijklmnopqrstuvwxyz'),'apply')]"
    )
    try:
        for btn in driver.find_elements(By.XPATH, xpath):
            try:
                if btn.is_displayed() and btn.is_enabled():
                    driver.execute_script("arguments[0].click();", btn)
                    return True
            except Exception:
                continue
    except Exception:
        pass
    return False


def _locate_items_per_page_dropdown(driver, timeout=PAGE_LOAD_TIMEOUT):
    """Locate the page-size <select>, trying locators from most to least
    specific.

    The real markup (confirmed via devtools) is:
        div.table__perpage > div.box__filter--field > select
    i.e. the wrapper class has a *double* dash (`box__filter--field`), not
    the single dash originally assumed — Angular/BEM-style class names are
    easy to mistype from a quick read, which is exactly what happened here.
    `div.table__perpage select` is tried first since it's the outermost,
    least-likely-to-drift container. `div.box__filter--field select` is
    tried next as the corrected direct-parent match. If both of those ever
    stop matching (further markup changes), fall back to matching any
    <select> that actually contains an `option value="500"` — tied to the
    real content we care about, not a class name.
    """
    locators = [
        (By.CSS_SELECTOR, "div.table__perpage select"),
        (By.CSS_SELECTOR, "div.box__filter--field select"),
        (By.XPATH, "//select[option[@value='500']]"),
        (By.XPATH, "//select[.//option[normalize-space(text())='500']]"),
    ]
    per_locator_timeout = max(5, timeout // len(locators))
    last_exc = None
    for by, selector in locators:
        try:
            return WebDriverWait(driver, per_locator_timeout).until(
                EC.presence_of_element_located((by, selector))
            )
        except TimeoutException as e:
            last_exc = e
            continue
    raise last_exc


def parse_asof_text(text):
    """Parse the banner text, e.g. 'As of Sep 7, 2026, 3:00:00 PM', into an
    aware NPT datetime. Raises ProviderError if date or time is missing."""
    match = re.search(
        r"([A-Za-z]{3,9}\s+\d{1,2},\s*\d{4})\s*,?\s*(\d{1,2}:\d{2}(?::\d{2})?\s*[AaPp][Mm])?",
        text or "",
    )
    if not match or not match.group(2):
        raise ProviderError(f"could not read date and time from 'As of' banner: {text!r}")
    normalized = re.sub(r"\s+", " ", f"{match.group(1)} {match.group(2)}").upper().replace(" ,", ",")
    normalized = normalized.title().replace("Pm", "PM").replace("Am", "AM")
    for fmt in ("%b %d, %Y %I:%M:%S %p", "%B %d, %Y %I:%M:%S %p",
                "%b %d, %Y %I:%M %p", "%B %d, %Y %I:%M %p"):
        try:
            return datetime.strptime(normalized, fmt).replace(tzinfo=NPT)
        except ValueError:
            continue
    raise ProviderError(f"unrecognised 'As of' format: {text!r}")


def get_asof_datetime(driver, timeout=ASOF_WAIT_SECONDS):
    """The page's 'As of' time as an aware NPT datetime. Waits up to `timeout` for a valid date + time; if none
    appears, logs diagnostics and raises ProviderError. The system clock is never used as a substitute."""
    end = time.monotonic() + timeout
    while True:
        raw, asof = _find_asof(driver)
        if asof is not None:
            log.debug("'As of' banner %r -> %s", raw, asof.isoformat())
            return asof
        if time.monotonic() >= end:
            break
        time.sleep(DOM_POLL_SECONDS)
    log_page_diagnostics(driver, "asof_missing")
    if raw:
        raise ProviderError(f"could not read date and time from 'As of' banner after {timeout}s: {raw!r}")
    raise ProviderError(f"'As of' banner not found after {timeout}s (tried {', '.join(ASOF_SELECTORS)})")


def extract_current_page(driver):
    """Return the rows on the current page as dicts of raw strings."""
    rows = driver.execute_script(_ROWS_JS)

    if rows is None:
        _log("Table not found")
        return []

    data = []
    skipped = 0

    for cells in rows:
        # A single-cell row is a placeholder ("No data available", loading
        # row), not a record.
        if len(cells) <= 1:
            continue

        # A decorative extra <td> (icon / spacer) can shift the count away
        # from 8; drop empty cells and re-check before giving up on the row.
        if len(cells) != 8:
            non_empty_cells = [c for c in cells if c]
            if len(non_empty_cells) == 8:
                cells = non_empty_cells

        if len(cells) != 8:
            skipped += 1
            _log(f"  [warn] skipped row with {len(cells)} cell(s), expected 8: [{' | '.join(cells)}]")
            continue

        # Columns: SN | Contract No. | Stock Symbol | Buyer | Seller | Quantity | Rate | Amount
        data.append({
            "sn": clean_number_text(cells[0]),
            "contract_no": cells[1],
            "symbol": cells[2],
            "buyer": cells[3],
            "seller": cells[4],
            "quantity": clean_number_text(cells[5]),
            "rate": clean_number_text(cells[6]),
            "amount": clean_number_text(cells[7]),
        })

    if skipped:
        _log(f"  [warn] skipped {skipped} row(s) with unexpected cell count on this page")

    return data


# --- live scraping --------------------------------------------------------

class SeleniumPager:
    """Thin wrapper over the page so the walking logic (collect_new_rows) can be
    tested without a browser. With WARM_PAGE the page stays open: refresh()
    clicks the site's Filter button and only falls back to a full load()."""

    def __init__(self, driver):
        self.driver = driver
        self.loaded = False          # page is open and usable for a warm refresh
        self.page_no = 0             # pagination page now shown (0 = nothing loaded)
        self.dirty = False           # last cycle walked past page 1 -> next refresh must reload
        self.warm = False            # the last refresh() was a warm one
        self.warm_count = 0

    def load(self) -> None:
        self.loaded = False                 # stays False unless the page is fully restored
        self.page_no = 0
        log.info("loading the floorsheet page")
        self.driver.get(URL)
        self.restore_page()
        self.loaded, self.dirty, self.warm, self.warm_count = True, False, False, 0

    def restore_page(self) -> None:
        """The single initialisation path after a full load (first start, reload, browser restart): URL, page
        ready, table, valid "As of", page size. Sort order is checked on the rows by collect_new_rows."""
        d = self.driver
        try:
            WebDriverWait(d, PAGE_LOAD_TIMEOUT, poll_frequency=DOM_POLL_SECONDS).until(
                lambda x: x.execute_script("return document.readyState") in ("interactive", "complete")
                and x.find_elements(By.CSS_SELECTOR, "table.table")
            )
        except TimeoutException as e:
            log_page_diagnostics(d, "table_not_loaded")
            raise ProviderError("floorsheet table did not load") from e
        self._check_url()
        get_asof_datetime(d)                # wait for Angular to render the banner
        self.page_no = 1
        if self.has_rows():                 # an empty floorsheet has nothing to resize
            self.set_page_size()
        log.info("page loading completed")

    def _check_url(self) -> None:
        url = self.driver.current_url
        if "floor-sheet" not in url:
            log_page_diagnostics(self.driver, "unexpected_page")
            raise ProviderError(f"unexpected page: {url}")

    def invalidate(self) -> None:
        """Force the next refresh() to be a full page load."""
        self.loaded = False

    def refresh(self) -> None:
        """Get fresh data: warm (Filter click) when possible, else a full load()."""
        self.warm_count += 1
        if WARM_PAGE and self.loaded and not self.dirty and self.warm_count <= WARM_FULL_RELOAD_EVERY:
            try:
                if self._warm_refresh():
                    self.warm = True
                    return
            except Exception as e:
                log.warning("warm refresh failed (%s); reloading the page", e)
        self.load()

    def _warm_refresh(self) -> bool:
        d = self.driver
        before = (get_first_transaction_no(d), _current_row_count(d), _asof_text(d))
        self._check_url()
        if not _click_filter_submit_button(d):
            return False
        log.info("page refreshed (Filter button)")
        end = time.time() + WARM_REFRESH_WAIT_SECONDS
        while time.time() < end:
            time.sleep(DOM_POLL_SECONDS)
            if (get_first_transaction_no(d), _current_row_count(d), _asof_text(d)) != before:
                break
        if not wait_for_stable_table(d, timeout=10):
            return False
        self.page_no = 1
        self.set_page_size()                # the refresh may have reset it to the site default
        # The banner is how we know the data really was refreshed.
        if is_market_open() and (npt_now() - get_asof_datetime(d)).total_seconds() > WARM_MAX_ASOF_AGE_SECONDS:
            return False
        return True

    def asof(self) -> datetime:
        return get_asof_datetime(self.driver)

    def has_rows(self) -> bool:
        try:
            wait_for_rows(self.driver, timeout=EMPTY_PAGE_WAIT_SECONDS)
            return True
        except TimeoutException:
            return False

    def _selected_page_size(self, dropdown=None) -> str | None:
        dropdown = dropdown or _locate_items_per_page_dropdown(self.driver, timeout=10)
        return Select(dropdown).first_selected_option.get_attribute("value")

    def _page_size_ok(self) -> bool:
        """Dropdown shows ITEMS_PER_PAGE and the table agrees: a page that has a Next page must be full."""
        try:
            if self._selected_page_size() != ITEMS_PER_PAGE:
                return False
            count = _current_row_count(self.driver)
            if count <= 0 or count > int(ITEMS_PER_PAGE):
                return False
            return count == int(ITEMS_PER_PAGE) or find_next_button(self.driver) is None
        except StaleElementReferenceException:
            return False

    def _wait_page_size_ok(self, timeout=PAGE_SIZE_WAIT_SECONDS) -> bool:
        try:
            WebDriverWait(self.driver, timeout, poll_frequency=DOM_POLL_SECONDS).until(
                lambda _: self._page_size_ok())
        except TimeoutException:
            return False
        # settle, then check again: the table may still be re-rendering
        return wait_for_stable_table(self.driver, timeout=10) and self._page_size_ok()

    def set_page_size(self) -> None:
        """Make sure page 1 really shows ITEMS_PER_PAGE rows per page, restoring it if the site reset it. Cheap
        when already correct. Raises ProviderError if it cannot be verified: never scrape with another size."""
        d = self.driver
        last_error = None
        for attempt in range(1, PAGE_SIZE_ATTEMPTS + 1):
            try:
                dropdown = _locate_items_per_page_dropdown(d, timeout=10)
                current = self._selected_page_size(dropdown)
                if current == ITEMS_PER_PAGE and self._wait_page_size_ok(timeout=3):
                    log.debug("page size already %s", ITEMS_PER_PAGE)
                    return
                log.info("current page size: %s, rows shown: %d", current, _current_row_count(d))
                log.info("restoring page size to %s (attempt %d/%d)", ITEMS_PER_PAGE, attempt, PAGE_SIZE_ATTEMPTS)
                Select(dropdown).select_by_value(ITEMS_PER_PAGE)
                d.execute_script(
                    "arguments[0].dispatchEvent(new Event('change', {bubbles: true}));"
                    "arguments[0].dispatchEvent(new Event('input', {bubbles: true}));",
                    dropdown,
                )
                _click_filter_submit_button(d)
                if self._wait_page_size_ok():
                    log.info("page size successfully verified: %s (%d rows shown)", ITEMS_PER_PAGE,
                             _current_row_count(d))
                    return
            except Exception as e:
                last_error = e
                log.warning("setting the page size failed (%d/%d): %s", attempt, PAGE_SIZE_ATTEMPTS, e)
                time.sleep(1)
        log_page_diagnostics(d, "page_size_failed", self.page_no)
        raise ProviderError(f"could not verify page size {ITEMS_PER_PAGE}"
                            + (f": {last_error}" if last_error else ""))

    def read_page(self) -> list[dict]:
        for attempt in range(1, MAX_RETRIES_PER_PAGE + 1):
            try:
                wait_for_stable_table(self.driver, timeout=PAGE_LOAD_TIMEOUT)
                rows = extract_current_page(self.driver)
                if rows:
                    if not self._wait_page_size_ok():
                        log_page_diagnostics(self.driver, "page_size_changed", self.page_no)
                        raise ProviderError(f"page size is no longer {ITEMS_PER_PAGE} on page {self.page_no}")
                    # extract again: the check may have waited for the table to finish rendering
                    rows = extract_current_page(self.driver)
                    log.info("pagination page %d: %d record(s)", self.page_no, len(rows))
                    return rows
                time.sleep(1)
            except StaleElementReferenceException:
                time.sleep(1)
        return []

    def next_page(self) -> bool:
        d = self.driver
        old_first = get_first_transaction_no(d)
        if old_first is None:
            return False
        button = find_next_button(d)
        if button is None:
            return False
        clicked = False
        for attempt in range(1, MAX_RETRIES_PER_PAGE + 1):
            try:
                d.execute_script("arguments[0].click();", button)
                clicked = True
                break
            except StaleElementReferenceException:
                button = find_next_button(d)
                if button is None:
                    break
            except Exception as e:
                log.warning("Next click failed (%d/%d): %s", attempt, MAX_RETRIES_PER_PAGE, e)
                time.sleep(1)
        if not clicked:
            raise ProviderError(f"could not click Next on page {self.page_no}: pagination incomplete")
        self.dirty = True                   # no longer on page 1: the next cycle reloads
        for attempt in range(1, MAX_RETRIES_PER_PAGE + 1):
            try:
                WebDriverWait(d, PAGE_LOAD_TIMEOUT, poll_frequency=DOM_POLL_SECONDS).until(
                    lambda x: get_first_transaction_no(x) != old_first
                )
                self.page_no += 1
                return True
            except TimeoutException:
                log.warning("page did not change after Next (check %d/%d)", attempt, MAX_RETRIES_PER_PAGE)
                time.sleep(2)
        log_page_diagnostics(d, "next_page_stuck", self.page_no)
        raise ProviderError(f"page {self.page_no} did not change after Next: pagination incomplete")


def _ord(contract_no: str) -> int | None:
    return int(contract_no) if contract_no.isdigit() else None


def detect_direction(page_rows: list[dict]) -> str:
    """'desc' = newest first (highest contract number on top)."""
    first, last = _ord(page_rows[0]["contract_no"]), _ord(page_rows[-1]["contract_no"])
    if first is None or last is None or first == last:
        return "single"
    return "desc" if first > last else "asc"


def collect_new_rows(
    pager,
    seen_for: Callable[[date], set[str]],
    expected_date: date | None,
    previous_day_check: Callable[[date, list[dict]], bool] | None = None,
) -> ScrapeResult:
    """Collect unseen contracts while tolerating a live, shifting NEPSE grid.

    The NEPSE page is a live offset-paginated table. New contracts can arrive
    while page 1/page 2 are being read, so a later page can temporarily have a
    different internal ordering. Treating that as a hard error caused repeated
    full-browser restarts and zero ingestion. We now:
      * use the first page to establish the normal direction;
      * on any later direction change, switch to a conservative full scan;
      * de-duplicate by contract number and never stop early in mixed-order mode;
      * verify the provider's As-of timestamp did not change during pagination;
      * fail the whole cycle if pagination is demonstrably incomplete.

    A failed/unstable cycle returns no rows to the caller, so it cannot advance
    the database resume point or create candles from a partial page walk.
    """
    pager.refresh()
    result = ScrapeResult(loaded_at=npt_now())
    result.asof = pager.asof()
    initial_asof = result.asof
    banner_stale = expected_date is not None and result.asof.date() != expected_date

    if not pager.has_rows():
        result.note = (f"page banner shows {result.asof.date()}, not today yet" if banner_stale
                       else "no rows on the page yet")
        return result

    target_date = expected_date or result.asof.date()
    prior_seen = seen_for(target_date)
    pager.set_page_size()
    result.asof = pager.asof()  # resizing can refresh/re-render the table
    initial_asof = result.asof

    cycle_seen: set[str] = set()
    page = 0
    stable_desc = False
    mixed_order = False
    previous_page_direction = ""

    while page < MAX_PAGES_PER_CYCLE:
        page_rows = pager.read_page()
        if not page_rows:
            if page:
                raise ProviderError(f"page {page + 1} returned no rows: pagination incomplete")
            break
        page += 1
        page_direction = detect_direction(page_rows)

        if page == 1:
            if pager.warm and prior_seen and not any(r["contract_no"] in prior_seen for r in page_rows):
                log.info("warm refresh did not show the newest rows; reloading the page")
                pager.load()
                result.asof = pager.asof()
                initial_asof = result.asof
                if not pager.has_rows():
                    result.note = "no rows on the page yet"
                    return result
                pager.set_page_size()
                page_rows = pager.read_page()
                if not page_rows:
                    break
                page_direction = detect_direction(page_rows)

            result.direction = page_direction
            if result.direction == "asc":
                log.warning("floorsheet lists oldest first; reloading the page once")
                pager.load()
                result.asof = pager.asof()
                initial_asof = result.asof
                if not pager.has_rows():
                    result.note = "no rows on the page yet"
                    return result
                pager.set_page_size()
                page_rows = pager.read_page()
                if not page_rows:
                    break
                page_direction = detect_direction(page_rows)
                result.direction = page_direction

            stable_desc = result.direction == "desc"
            previous_page_direction = page_direction
            if result.direction == "asc":
                log.warning("floorsheet still lists oldest first; every page must be scanned")
            elif result.direction == "single":
                stable_desc = False

            # Contract numbers, not the banner, decide whether today's session exists.
            result.page_dates = contract_date_counts(page_rows)
            banner_date = result.asof.date()
            if expected_date is not None:
                if result.page_dates and expected_date not in result.page_dates:
                    newest = max(result.page_dates)
                    result.note = (f"page shows previous trading day data (contracts dated {newest}, "
                                   f"banner {banner_date}, expected {expected_date})")
                    result.pages = page
                    return result
                if result.page_dates and banner_date != expected_date:
                    log.warning("page banner shows %s but contract numbers are dated %s: trusting contract numbers",
                                banner_date, ", ".join(str(d) for d in sorted(result.page_dates)))
            elif result.page_dates and banner_date not in result.page_dates:
                log.warning("page banner shows %s but contract numbers are dated %s",
                            banner_date, ", ".join(str(d) for d in sorted(result.page_dates)))

            if not prior_seen and previous_day_check and previous_day_check(target_date, page_rows):
                result.note = "page still shows the previous trading day"
                result.pages = page
                return result

        else:
            if page_direction not in (previous_page_direction, "single"):
                mixed_order = True
                stable_desc = False
                result.direction = "mixed"
                log.warning(
                    "page %d ordering differs from page %d (%s -> %s); switching to full de-duplicated scan",
                    page, page - 1, previous_page_direction, page_direction,
                )
            elif page_direction == "single" and previous_page_direction == "single":
                mixed_order = True
                stable_desc = False
            previous_page_direction = page_direction

        hit_prior = False
        added = 0
        for row in page_rows:
            contract_no = row["contract_no"]
            if contract_no in prior_seen:
                hit_prior = True
            elif contract_no not in cycle_seen:
                cycle_seen.add(contract_no)
                result.rows.append(row)
                added += 1

        # Early-stop is safe only when every page so far has retained the same
        # newest-first order. In mixed/oldest-first mode scan to the final page.
        if stable_desc and not mixed_order and hit_prior:
            break
        if added == 0 and not hit_prior:
            if mixed_order:
                # Offset pagination can overlap after live inserts. Keep walking
                # (the contract-number set prevents duplicate writes); the hard
                # page cap and next-page transition check prevent an infinite loop.
                log.warning("page %d contains only contracts already collected in this scan; continuing", page)
            else:
                raise ProviderError(f"page {page} only repeated earlier rows: pagination incomplete")
        if not pager.next_page():
            break

    else:
        raise ProviderError(f"pagination exceeded safety limit ({MAX_PAGES_PER_CYCLE} pages)")

    # The site can mutate its live result set while we are walking offset pages.
    # If its own As-of marker changed, discard this attempt and retry from page 1.
    final_asof = pager.asof()
    if final_asof != initial_asof:
        raise ProviderError(
            f"floorsheet changed during pagination (As-of {initial_asof} -> {final_asof}); retrying snapshot"
        )

    result.pages = page
    if mixed_order:
        result.note = (result.note + "; " if result.note else "") + "mixed page ordering; full scan de-duplicated"
    return result


class Browser:
    """Owns the Chrome instance; can be restarted at any time."""

    def __init__(self):
        self.driver = None

    def get(self):
        if self.driver is None:
            self.driver = build_driver()
        return self.driver

    def restart(self) -> None:
        self.close()

    def close(self) -> None:
        if self.driver is not None:
            try:
                self.driver.quit()
            except Exception:
                pass
            self.driver = None


# ==============================================================
# 6. VALIDATION
# ==============================================================

def _to_decimal(value) -> Decimal | None:
    try:
        d = Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        return None
    return d if d.is_finite() else None


def _cents(d: Decimal) -> int:
    return int((d * 100).quantize(Decimal(1), rounding=ROUND_HALF_UP))


def clean_rows(raw_rows: list[dict], invalid: Counter) -> list[TradeRow]:
    """Drop (and count) rows that fail validation."""
    clean: list[TradeRow] = []
    for raw in raw_rows:
        symbol = (raw.get("symbol") or "").strip().upper()
        contract_no = (raw.get("contract_no") or "").strip()
        buyer = (raw.get("buyer") or "").strip()
        seller = (raw.get("seller") or "").strip()

        if not symbol or len(symbol) > 20:
            invalid["bad_symbol"] += 1
            continue
        if not contract_no.isdigit() or len(contract_no) > 18:
            invalid["bad_contract_no"] += 1
            continue
        if contract_trade_date(contract_no) is None:      # < 8 digits or first 8 digits are not a real date
            invalid["bad_contract_date"] += 1
            continue
        if not buyer or not seller or len(buyer) > 10 or len(seller) > 10:
            invalid["bad_broker"] += 1
            continue
        qty = _to_decimal(raw.get("quantity"))
        if qty is None or qty <= 0 or qty != qty.to_integral_value():
            invalid["bad_quantity"] += 1
            continue
        rate = _to_decimal(raw.get("rate"))
        if rate is None or rate <= 0:
            invalid["bad_rate"] += 1
            continue
        amount = _to_decimal(raw.get("amount"))
        if amount is None or amount < 0:
            invalid["bad_amount"] += 1
            continue

        clean.append(TradeRow(
            contract_no=contract_no, ord=int(contract_no), symbol=symbol, buyer=buyer, seller=seller,
            sn=int(raw["sn"]) if str(raw.get("sn", "")).isdigit() else 0,
            qty=int(qty), rate_c=_cents(rate), amount_c=_cents(amount),
        ))
    return clean


def assign_trade_dates(rows: list[TradeRow], expected_date: date | None, banner_date: date | None,
                       dropped: Counter) -> dict[date, list[TradeRow]]:
    """Validation policy for the trading date of each row. The contract number is the source of truth:

      * live mode (expected_date = today in NPT): only rows whose contract date IS expected_date are kept.
        An older date -> 'stale_previous_day', a later date -> 'future_date': dropped and counted, never
        stored under today. (The page banner / system clock only gate the scrape; they never decide a row.)
      * --force (expected_date None): every row is kept under its OWN contract date (a past session can be
        replayed for tests) - a later date than the banner is still dropped as 'future_date'.
      * a banner that disagrees with the kept rows logs a WARNING; the contract date wins.
    Returns {trade_date: rows}."""
    out: dict[date, list[TradeRow]] = {}
    for r in rows:
        d = contract_trade_date(r.contract_no)
        if d is None:                                           # clean_rows already rejects these
            dropped["bad_contract_date"] += 1
        elif expected_date is not None and d < expected_date:
            dropped["stale_previous_day"] += 1
        elif (expected_date is not None and d > expected_date) or (banner_date is not None and d > banner_date):
            dropped["future_date"] += 1
        else:
            out.setdefault(d, []).append(r)
    if dropped.get("future_date"):
        log.warning("%d row(s) carry a contract date later than today/banner: dropped", dropped["future_date"])
    if out and banner_date is not None and banner_date not in out:
        log.warning("page banner date %s differs from contract dates %s: storing under the contract dates",
                    banner_date, ", ".join(str(d) for d in sorted(out)))
    return out


# ==============================================================
# 7. POSTGRES SINK
# ==============================================================

def _money(cents: int) -> Decimal:
    return (Decimal(cents) / 100).quantize(Decimal("0.01"))


def _pct_change(ltp_c: int, previous_close: Decimal | None) -> Decimal | None:
    """(ltp - previous_close) / previous_close * 100; None if there is no usable previous close."""
    if not previous_close:
        return None
    return ((_money(ltp_c) - previous_close) / previous_close * 100).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)


# market_snapshot: previous_close after the upsert. If the stored row is from an earlier day, yesterday's
# latest_price becomes the previous close; otherwise the stored value is kept (seed used when it is NULL).
_PREV_EXPR = ("CASE WHEN market_snapshot.trade_date < EXCLUDED.trade_date THEN market_snapshot.latest_price "
              "ELSE COALESCE(market_snapshot.previous_close, EXCLUDED.previous_close) END")

_SNAPSHOT_COLUMNS = ("stock_symbol", "latest_price", "open_price", "pct_change", "total_quantity",
                     "total_transactions", "total_amount", "previous_close", "trade_date", "last_trade_at")
_SNAPSHOT_TAIL = f"""
    ON CONFLICT (stock_symbol) DO UPDATE SET
        previous_close     = {_PREV_EXPR},
        pct_change         = CASE WHEN COALESCE({_PREV_EXPR}, 0) = 0 THEN NULL
                                  ELSE round((EXCLUDED.latest_price - ({_PREV_EXPR})) / ({_PREV_EXPR}) * 100, 4) END,
        latest_price       = EXCLUDED.latest_price,
        open_price         = EXCLUDED.open_price,
        total_quantity     = EXCLUDED.total_quantity,
        total_transactions = EXCLUDED.total_transactions,
        total_amount       = EXCLUDED.total_amount,
        trade_date         = EXCLUDED.trade_date,
        last_trade_at      = EXCLUDED.last_trade_at
    WHERE market_snapshot.trade_date <= EXCLUDED.trade_date
"""

_CANDLE_COLUMNS = ("stock_symbol", "timeframe", "candle_start", "open", "high", "low", "close", "volume")
_CANDLE_LITERALS = (("updated_at", "now()"),)
_CANDLE_TAIL = """
    ON CONFLICT (stock_symbol, timeframe, candle_start) DO UPDATE SET
        open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low, close = EXCLUDED.close,
        volume = EXCLUDED.volume, updated_at = now()
"""

_PREVIOUS_CLOSES = text("""
    SELECT DISTINCT ON (stock_symbol) stock_symbol, close
    FROM market_candles
    WHERE timeframe = :timeframe AND candle_start < :before AND candle_start >= :after
    ORDER BY stock_symbol, candle_start DESC
""")

# Stocks with no candle in the look-back (first days of a fresh install): use the snapshot row.
_PREVIOUS_CLOSE_FALLBACK = text("""
    SELECT stock_symbol, CASE WHEN trade_date < :day THEN latest_price ELSE previous_close END
    FROM market_snapshot
""")


class PgSink:
    """All PostgreSQL access (through the project's common/db.py)."""

    def __init__(self):
        from common.db import SessionLocal, close_database_connection
        self._session = SessionLocal
        self._dispose = close_database_connection

    def _bulk_upsert(self, table: str, columns: tuple[str, ...], tail: str, rows: list[dict],
                     literals: tuple[tuple[str, str], ...] = ()) -> None:
        """One multi-row INSERT ... ON CONFLICT per BULK_PAGE_SIZE rows.
        psycopg2: execute_values. Any other driver (e.g. psycopg3): executemany."""
        if not rows:
            return
        names = ", ".join([*columns, *(c for c, _ in literals)])
        with self._session() as db:
            if db.get_bind().dialect.driver == "psycopg2":
                from psycopg2.extras import execute_values
                template = "(" + ",".join(["%s"] * len(columns) + [v for _, v in literals]) + ")"
                cur = db.connection().connection.cursor()
                try:
                    execute_values(cur, f"INSERT INTO {table} ({names}) VALUES %s {tail}",
                                   [tuple(r[c] for c in columns) for r in rows],
                                   template=template, page_size=BULK_PAGE_SIZE)
                finally:
                    cur.close()
            else:
                binds = ",".join([f":{c}" for c in columns] + [v for _, v in literals])
                db.execute(text(f"INSERT INTO {table} ({names}) VALUES ({binds}) {tail}"),
                           [{c: r[c] for c in columns} for r in rows])
            db.commit()

    def upsert_snapshots(self, rows: list[dict]) -> None:
        self._bulk_upsert("market_snapshot", _SNAPSHOT_COLUMNS, _SNAPSHOT_TAIL, rows)

    def upsert_candles(self, rows: list[dict]) -> None:
        self._bulk_upsert("market_candles", _CANDLE_COLUMNS, _CANDLE_TAIL, rows, _CANDLE_LITERALS)

    def previous_closes(self, timeframe: str, before: datetime, day: date) -> dict[str, Decimal]:
        after = before - timedelta(days=PREVIOUS_CLOSE_LOOKBACK_DAYS)
        with self._session() as db:
            out = {s: c for s, c in db.execute(_PREVIOUS_CLOSES,
                                               {"timeframe": timeframe, "before": before, "after": after})}
            for s, c in db.execute(_PREVIOUS_CLOSE_FALLBACK, {"day": day}):
                if c is not None:
                    out.setdefault(s, c)
        return out

    def close(self) -> None:
        self._dispose()


# ==============================================================
# 8. ENGINE
# ==============================================================

def mark_gap_partials(store: LocalStore, last_ok: datetime | None, now: datetime) -> None:
    """If we were not scraping for a while, trades found now may belong to
    earlier windows. Flag every window between the last good cycle and now as
    'partial' (per timeframe) so downstream code knows they are approximate."""
    day = now.date()
    open_dt = at(day, MARKET_OPEN)
    fresh_day = not (last_ok and last_ok.astimezone(NPT).date() == day)
    ref = open_dt if fresh_day else last_ok
    ref = max(ref.astimezone(NPT), open_dt)
    # First scrape of the day AFTER the open (late start): it holds every trade since the open, whose time is
    # unknown, so the windows from the open up to now (the current one included) are never trusted.
    unseen_start = fresh_day and (now - open_dt).total_seconds() > BOUNDARY_SLACK_SECONDS
    if not unseen_start and (now - ref).total_seconds() <= GAP_SECONDS:
        return
    for name, minutes, _col in ALL_TIMEFRAMES:      # always tracked, whatever --timeframes selects
        first, last = bucket_start(ref, minutes), bucket_start(now, minutes)
        if first == last and not unseen_start:
            continue
        for start, _end in window_schedule(day, minutes):
            if first <= start <= last:
                store.mark_partial(name, start.isoformat())


class Engine:
    def __init__(self, store: LocalStore, sink: PgSink | None, force: bool = False):
        self.store = store
        self.sink = sink
        self.force = force
        self.browser = Browser()
        self.pager: SeleniumPager | None = None
        self.last_new_rows_at = time.monotonic()
        self.trade_date: date | None = None                         # trade date of the last good scrape
        self.last_result: ScrapeResult | None = None                # last good scrape (for state classification)
        self.last_state: MarketState | None = None
        self.last_asof: datetime | None = None                      # survives browser restarts
        self._resume_pending = False
        self.day_status: DayStatus = DayStatus.UNKNOWN              # market-day detection state of today
        self._probe_failures = 0                                    # consecutive failed market-day checks
        self._seen: dict[date, set[str]] = {}                       # contract numbers already stored, per day
        self._prev_seed: dict[date, dict[str, Decimal]] = {}        # previous closes for brand-new symbols

    # ---- scraping -------------------------------------------------------
    def seen_for(self, d: date) -> set[str]:
        """Today's stored contract numbers: loaded from SQLite once, then kept up to date in memory."""
        if d not in self._seen:
            self._seen[d] = self.store.seen_contracts(d)
            for old in [k for k in self._seen if k < d - timedelta(days=RETENTION_DAYS)]:
                del self._seen[old]
        return self._seen[d]

    def get_pager(self) -> SeleniumPager:
        if self.pager is None:
            self.pager = SeleniumPager(self.browser.get())
        return self.pager

    def _resume_point(self) -> tuple[str, int] | None:
        """(contract_no, sn) of the newest stored trade: where scraping resumes after a restart."""
        d = self.trade_date or next(iter(reversed(self.store.dates_with_trades())), None)
        return self.store.last_contract(d) if d else None

    def restart_browser(self, reason: str = "unspecified") -> None:
        last = self._resume_point()
        log.info("restarting the browser (reason: %s); resuming after %s", reason,
                 f"stored contract {last[0]} (SN {last[1]})" if last else "nothing stored yet")
        self._resume_pending = True
        self.browser.restart()
        self.pager = None               # the pager is bound to the old driver

    def _previous_day_check(self, trade_date: date, rows: list[dict]) -> bool:
        contracts = [r["contract_no"] for r in rows]
        if len(contracts) < 10:
            return False
        return self.store.previous_overlap(trade_date, contracts) / len(contracts) >= 0.9

    def fetch(self, expected_date: date | None) -> ScrapeResult:
        """One scrape attempt (overridable in tests)."""
        return collect_new_rows(self.get_pager(), self.seen_for, expected_date, self._previous_day_check)

    def fetch_with_retry(self, expected_date: date | None) -> ScrapeResult | None:
        for attempt, wait in enumerate(CYCLE_BACKOFF_SECONDS, start=1):
            try:
                return self.fetch(expected_date)
            except Exception as e:
                log.warning("scrape attempt %d/%d failed: %s", attempt, len(CYCLE_BACKOFF_SECONDS), e)
                if attempt == 1 and self.pager is not None:
                    self.pager.invalidate()         # attempt 2: full page reload in the same Chrome
                else:
                    self.restart_browser(f"scrape attempt {attempt} failed: {e}")   # fresh Chrome
                time.sleep(wait)
        log.error("scrape failed %d times; skipping this cycle", len(CYCLE_BACKOFF_SECONDS))
        return None

    # ---- one cycle ------------------------------------------------------
    def scrape_and_sync(self) -> int | None:
        """scrape -> local store -> market_snapshot -> close finished candle windows.
        Returns the number of NEW trades stored, or None when the scrape failed."""
        started = npt_now()
        expected = None if self.force else started.date()
        t_scrape = time.monotonic()
        res = self.fetch_with_retry(expected)
        scrape_s = time.monotonic() - t_scrape
        if res is None:
            self.last_state = None
            return None

        previous = self.last_asof
        res.asof_changed = previous is not None and res.asof != previous
        log.info("previous As-of: %s | current As-of: %s%s", previous or "none", res.asof,
                 " | As-of timestamp changed" if res.asof_changed else "")
        self.last_asof = res.asof

        invalid: Counter = Counter()
        rows = clean_rows(res.rows, invalid)
        banner_date = res.asof.date()
        by_date = assign_trade_dates(rows, expected, banner_date, invalid)    # contract number decides the date
        trade_date = max(by_date) if by_date else (expected or banner_date)
        self.trade_date = trade_date
        self.last_result = res
        inserted = 0
        # Windows between the last good scrape and now were not watched live -> partial.
        # Checked on every successful scrape, not only when rows arrive.
        last_ok = self.store.get_last_ok()
        mark_gap_partials(self.store, last_ok, res.loaded_at)
        stamp = boundary_stamp(res.loaded_at, last_ok)
        for d, day_rows in sorted(by_date.items()):
            inserted += self.store.insert_trades(d, stamp, day_rows)
            self.seen_for(d).update(r.contract_no for r in day_rows)
        if inserted:
            self.last_new_rows_at = time.monotonic()
        self.store.set_last_ok(res.loaded_at)
        last = self._resume_point()
        if last:
            log.info("%slast stored contract %s (SN %s)",
                     "resume position restored; " if self._resume_pending else "", last[0], last[1])
        self._resume_pending = False
        self.last_state = classify_market_state(res.loaded_at, res.page_dates, banner_date, inserted,
                                                len(self.seen_for(trade_date)))

        age = (res.loaded_at - res.asof).total_seconds()
        if is_market_open(res.loaded_at) and self.last_state != MarketState.PREVIOUS_DAY_DATA and age > STALE_BANNER_SECONDS:
            log.warning("page 'As of' time is %.0fs old", age)

        log.info(
            "cycle %s | asof=%s scraped=%d new=%d invalid=%s pages=%d order=%s state=%s date=%s%s",
            res.loaded_at.strftime("%H:%M:%S"), res.asof.strftime("%Y-%m-%d %H:%M:%S"), len(res.rows), inserted,
            dict(invalid) or 0, res.pages, res.direction or "-", self.last_state.value, trade_date,
            f" | {res.note}" if res.note else "",
        )

        t_db = time.monotonic()
        self.safe(self.sync_daily, "market_snapshot sync")
        self.safe(lambda: self.close_windows(npt_now()), "candle close")
        log.info("cycle %s timing | scrape=%.1fs db=%.1fs",
                 res.loaded_at.strftime("%H:%M:%S"), scrape_s, time.monotonic() - t_db)
        return inserted

    def market_over(self) -> bool:
        now = npt_now()
        return not self.force and now >= at(now.date(), dtime(CLOSE_AT_HOUR, CLOSE_AT_MINUTE))

    def no_trading_today(self) -> bool:
        """No session today, decided from the floorsheet itself: past NO_TRADE_DECISION the page still lists only
        earlier days (no contract number dated today) and no trade of today is stored."""
        now = npt_now()
        return (not self.force and now >= at(now.date(), NO_TRADE_DECISION)
                and self.last_state == MarketState.PREVIOUS_DAY_DATA and not self.seen_for(now.date()))

    def run_cycle(self) -> bool:
        inserted = self.scrape_and_sync()
        if inserted is None:
            return False
        if inserted or self.no_trading_today() or not (self.force or is_market_open(npt_now())):
            return True

        # No new trades: re-check after 3s, 5s, 8s, then 1 minute.
        for wait in (*IDLE_WAITS_SECONDS, IDLE_FINAL_WAIT_SECONDS):
            if self.market_over() or self.no_trading_today():
                return True
            if not self.force:
                close_dt = at(npt_now().date(), dtime(CLOSE_AT_HOUR, CLOSE_AT_MINUTE))
                wait = min(wait, max(0.0, (close_dt - npt_now()).total_seconds()))
            log.info("no new trades; checking again in %ss", wait)
            time.sleep(wait)
            inserted = self.scrape_and_sync()
            if inserted:
                return True

        # Still nothing: restart the browser and resume from the stored records.
        log.warning("no new trades after %s + %ss", "/".join(f"{w}s" for w in IDLE_WAITS_SECONDS),
                    IDLE_FINAL_WAIT_SECONDS)
        self.restart_browser("no new trades after the idle re-checks")
        if not (self.market_over() or self.no_trading_today()):
            self.scrape_and_sync()
        return True

    @staticmethod
    def safe(fn: Callable[[], None], what: str) -> None:
        try:
            fn()
        except Exception:
            log.exception("%s failed; local data is kept and it will be retried", what)

    # ---- market_snapshot ------------------------------------------------
    def _previous_close_seed(self, d: date) -> dict[str, Decimal]:
        """Closing price before day d (longest selected timeframe), used for symbols that have no
        snapshot row yet. Cached per day."""
        if d not in self._prev_seed:
            name = max(TIMEFRAMES, key=lambda t: t[1])[0]
            self._prev_seed[d] = self.sink.previous_closes(name, to_utc(at(d, MARKET_OPEN)), d)
        return self._prev_seed[d]

    def sync_daily(self) -> None:
        """Push the day totals of every symbol that traded since the last sync. Totals are computed
        from ALL of the day's local trades, so the upsert is idempotent (quantity / amount are
        'added every time' without any risk of double counting)."""
        if self.sink is None:
            return
        for d in self.store.unsynced_dates():
            symbols = self.store.unsynced_symbols(d)
            aggregates = self.store.daily_aggregates(d, symbols)
            previous = self._previous_close_seed(d)
            snapshots = []
            for symbol, a in aggregates.items():
                prev = previous.get(symbol)
                snapshots.append({
                    "stock_symbol": symbol,
                    "latest_price": _money(a["ltp_c"]), "open_price": _money(a["open_c"]),
                    "pct_change": _pct_change(a["ltp_c"], prev),     # INSERT path; the upsert recomputes it in SQL
                    "total_quantity": a["volume"], "total_transactions": a["transactions"],
                    "total_amount": _money(a["amount_c"]),
                    "previous_close": prev,                          # only used when the symbol has no row yet
                    "trade_date": d, "last_trade_at": to_utc(a["last_seen"]),
                })
            self.sink.upsert_snapshots(snapshots)   # idempotent; retried next cycle on failure
            self.store.mark_synced(d, symbols)
            log.info("market_snapshot: %d symbol(s) updated for %s", len(snapshots), d)

    # ---- candles --------------------------------------------------------
    def close_windows(self, now: datetime, final: bool = False) -> None:
        """Write every window that has ended and is not closed yet. The last
        window of the day (also the whole 1d window) waits for post-close
        scrapes unless final=True."""
        if self.sink is None:
            return
        for d in self.store.dates_with_trades():
            if d < NEW_SCHEDULE_FROM:
                continue            # built on the old 11:00 grid when it was live; never rebuilt on the new grid
            final_cutoff = at(d, dtime(FINAL_WINDOWS_CLOSE_HOUR, FINAL_WINDOWS_CLOSE_MINUTE))
            for name, minutes, column in TIMEFRAMES:
                for start, end in window_schedule(d, minutes):
                    if end > now:
                        continue
                    label = start.isoformat()
                    if self.store.is_closed(name, label):
                        continue
                    if end.time() == MARKET_CLOSE and now < final_cutoff and not final:
                        continue
                    self.write_window(name, column, start, label)

    def write_window(self, timeframe: str, column: str, start: datetime, label: str) -> None:
        daily = column == "bucket1d"
        # 1d: partial when any 15m / 1h window of that day was partial (informational only).
        is_partial = self.store.day_has_partial(start.date()) if daily else self.store.is_partial(timeframe, label)
        if is_partial and not daily:
            # Not watched live: its trades were first seen later, so their times are unknown.
            # Writing it (or a flat candle) would be misleading -> skip, never retry.
            self.store.mark_closed(timeframe, label)
            log.info("candles %s %s skipped: window was not watched live (partial)",
                     timeframe, start.strftime("%H:%M"))
            return

        candle_start = to_utc(start)
        rows: list[dict] = []
        traded: set[str] = set()
        for symbol, o, h, l, c, vol, amt in self.store.window_stats(column, label):
            traded.add(symbol)
            rows.append({
                "stock_symbol": symbol, "timeframe": timeframe, "candle_start": candle_start,
                "open": _money(o), "high": _money(h), "low": _money(l), "close": _money(c), "volume": vol,
            })

        # Watched live and no trade: flat candle (volume 0) at the previous price. Today's last traded
        # price wins over an older candle close.
        previous = self.sink.previous_closes(timeframe, candle_start, start.date())
        previous.update({s: _money(rc) for s, rc in
                         self.store.last_rates_before(start.date(), start.isoformat()).items()})
        flat = 0
        for symbol, prev_close in previous.items():
            if symbol in traded:
                continue
            flat += 1
            rows.append({
                "stock_symbol": symbol, "timeframe": timeframe, "candle_start": candle_start,
                "open": prev_close, "high": prev_close, "low": prev_close, "close": prev_close, "volume": 0,
            })

        self.sink.upsert_candles(rows)
        self.store.mark_closed(timeframe, label)
        log.info("candles %s %s closed: %d traded, %d flat%s",
                 timeframe, start.strftime("%H:%M"), len(traded), flat, " (built from a partial day)" if is_partial else "")

    # ---- main loop ------------------------------------------------------
    def settle_old_days(self) -> None:
        """Push anything left over from earlier runs (crash, Postgres outage)."""
        self.safe(self.sync_daily, "market_snapshot sync")
        self.safe(lambda: self.close_windows(npt_now()), "candle close")

    def verify_day(self) -> None:
        """Completeness check: re-read the WHOLE floorsheet of today and compare with the local store.
        Missing trades are logged as a WARNING and stored (they only affect the 1d candle and the
        snapshot, because the intraday windows are already closed)."""
        d = self.trade_date
        if d is None or d != npt_now().date():
            return
        res = None
        for attempt in (1, 2):
            try:
                res = collect_new_rows(self.get_pager(), lambda _d: set(), d)   # empty "seen" = full walk
                break
            except Exception as e:
                log.warning("completeness check attempt %d/2 failed: %s", attempt, e)
                self.restart_browser()
        if res is None or not res.rows:
            log.error("COMPLETENESS CHECK COULD NOT RUN for %s%s", d, f" ({res.note})" if res and res.note else "")
            return
        dropped: Counter = Counter()
        site = assign_trade_dates(clean_rows(res.rows, dropped), d, d, dropped).get(d, [])
        if dropped:
            log.warning("completeness check ignored rows that are not %s trades: %s", d, dict(dropped))
        if not site:
            log.error("COMPLETENESS CHECK COULD NOT RUN for %s (no %s trades on the page)", d, d)
            return
        seen = self.seen_for(d)
        stored_before = len(seen)
        missing = [r for r in site if r.contract_no not in seen]
        site_total = len(site)
        site_max_sn = max(r.sn for r in site)
        site_last = max(site, key=lambda r: r.ord).contract_no
        if missing:
            self.store.insert_trades(d, npt_now(), missing)
            seen.update(r.contract_no for r in missing)
            log.warning("COMPLETENESS WARNING %s: site has %d trades (max SN %d, last contract %s) but the local "
                        "store had %d -> %d trade(s) were MISSING and are now stored (first missing contract %s)",
                        d, site_total, site_max_sn, site_last, stored_before, len(missing),
                        min(missing, key=lambda r: r.ord).contract_no)
        else:
            log.info("completeness OK %s: all %d site trades are stored (max SN %d, last contract %s)",
                     d, site_total, site_max_sn, site_last)
        extra = len(seen) - site_total
        if extra > 0:
            log.warning("local store has %d trade(s) for %s that the site no longer lists", extra, d)
        if site_max_sn != site_total:
            log.warning("SN is not contiguous: max SN %d vs %d rows read from the site", site_max_sn, site_total)

    def catch_up(self) -> None:
        """Started after the close of a trading day: one full scrape stores every trade of the day."""
        if self.scrape_and_sync() is None:
            log.error("catch-up scrape failed; today's trades were NOT stored")
        elif self.last_state == MarketState.PREVIOUS_DAY_DATA:
            log.info("floorsheet has no trades dated %s: not a trading day", npt_now().date())

    def finish(self, verify: bool = True) -> None:
        if verify and not self.force:
            self.safe(self.verify_day, "completeness check")
        self.safe(self.sync_daily, "market_snapshot sync")
        self.safe(lambda: self.close_windows(npt_now(), final=True), "final candle close")
        self.browser.close()
        self.pager = None
        self.store.purge(npt_now().date())
        self.safe(lambda: self.store.checkpoint("end of session"), "WAL checkpoint")

    @staticmethod
    def _sleep_until(deadline: datetime) -> None:
        while True:
            remaining = (deadline - npt_now()).total_seconds()
            if remaining <= 0:
                return
            time.sleep(min(remaining, 30))

    # ---- market-day detection ------------------------------------------
    def _set_day_status(self, status: DayStatus, why: str) -> None:
        if status != self.day_status:
            log.info("market day: %s -> %s (%s)", self.day_status.value, status.value, why)
            self.day_status = status

    def probe_market_day(self, today: date) -> Probe:
        """READ-ONLY look at page 1 of the floorsheet (nothing is stored): is any contract number dated `today`?
        A page that loaded but has none (empty, or earlier days only) is NO_TODAY. Any browser / network / website
        error is FAILED - never NO_TODAY: the first failure reloads the page, later ones restart Chrome."""
        try:
            pager = self.get_pager()
            pager.refresh()
            rows = pager.read_page() if pager.has_rows() else []
        except Exception as e:
            self._probe_failures += 1
            log.warning("market-day check failed (%d in a row): %s", self._probe_failures, e)
            if self.pager is not None:
                if self._probe_failures == 1:
                    self.pager.invalidate()
                else:
                    self.restart_browser(f"market-day check failed: {e}")
            return Probe.FAILED
        self._probe_failures = 0
        return classify_probe(today, rows)

    def confirm_market_day(self, today: date) -> bool:
        """Market-day check at the 10:45 open (or at once on a later start). True = run the regular engine,
        False = confirmed no trading data today (stop).
          - contract dated today found                      -> CONFIRMED
          - nothing found / failed on every try, but today's contracts are already in the local store -> CONFIRMED
          - last check read the page and found no contract dated today:
              * before NO_TRADE_DECISION (10:50): too early to say - the first trades of the day can take a little
                while to appear on the floorsheet -> True, the regular engine runs and its own rule decides;
              * later (a late start) -> NO_TRADING (False)
          - last check FAILED -> unverifiable: NOT declared a no-trading day; True, the regular engine runs and the
            10:50 rule (no_trading_today) decides from its own scrapes."""
        res = Probe.FAILED
        for wait in (0, *CONFIRM_RETRY_WAITS_SECONDS):
            if wait:
                time.sleep(wait)
            res = self.probe_market_day(today)
            if res == Probe.TODAY_FOUND:
                self._set_day_status(DayStatus.CONFIRMED, f"{MARKET_OPEN.strftime('%H:%M')} check found a contract dated {today}")
                return True
            log.info("confirmation check: %s (contract dated %s not seen); re-checking", res.value, today)
        if self.seen_for(today):
            self._set_day_status(DayStatus.CONFIRMED, f"{len(self.seen_for(today))} trade(s) of {today} are already stored")
            return True
        if res == Probe.FAILED:
            log.error("market-day confirmation could not be verified (website / network failure); NOT declaring a "
                      "no-trading day - the regular engine continues and decides at %s", NO_TRADE_DECISION.strftime("%H:%M"))
            return True
        if npt_now() < at(today, NO_TRADE_DECISION):
            log.info("no contract dated %s yet, %s is too early for a verdict - the regular engine continues and "
                     "decides at %s", today, npt_now().strftime("%H:%M:%S"), NO_TRADE_DECISION.strftime("%H:%M"))
            return True
        self._set_day_status(DayStatus.NO_TRADING, f"no contract dated {today} on the floorsheet at confirmation")
        return False

    def run_session(self, once: bool = False) -> None:
        """One trading session: regular 10:45-15:00, final scrapes until 15:05. Nothing is scraped before the open."""
        today = npt_now().date()
        self.day_status = DayStatus.UNKNOWN             # market-day detection starts fresh every session
        self.store.purge(today)
        self.settle_old_days()

        last = self._resume_point()
        if last:
            log.info("local store: %d trade(s) for today, newest contract %s (SN %s)",
                     len(self.seen_for(today)), last[0], last[1])

        close_dt = at(today, dtime(CLOSE_AT_HOUR, CLOSE_AT_MINUTE))
        if not self.force:
            if npt_now() >= close_dt:
                log.info("market closed for today; catch-up scrape of the full floorsheet")
                self.catch_up()                 # the catch-up is itself a full walk: no second check needed
                self.finish(verify=False)
                return
            open_dt = at(today, MARKET_OPEN)
            if npt_now() < open_dt:
                log.info("waiting for the market to open at %s NPT", MARKET_OPEN.strftime("%H:%M"))
                self._sleep_until(open_dt - timedelta(seconds=START_BROWSER_BEFORE_OPEN_SECONDS))
                self.browser.get()              # have Chrome ready
                self._sleep_until(open_dt)
            if not self.confirm_market_day(today):      # contract dates must confirm today
                log.info("no contract dated %s on the floorsheet at confirmation: no trading data today; scraping "
                         "stopped for %s, next detection tomorrow %s NPT", today, today, MARKET_OPEN.strftime("%H:%M"))
                self.finish(verify=False)
                return

        log.info("floorsheet engine running (force=%s, db=%s)", self.force, self.sink is not None)
        phase = None
        while True:
            if not self.force and npt_now() >= close_dt:
                break
            cycle_wall = npt_now()
            if schedule_phase(cycle_wall) != phase:
                phase = schedule_phase(cycle_wall)
                log.info("phase: %s", phase.value)    # regular -> finalization at 15:00: scraping continues to 15:05
            try:
                self.run_cycle()
            except Exception:
                log.exception("unexpected error in cycle; continuing")
            self.safe(self.store.maybe_snapshot, "local cache snapshot")
            if self.no_trading_today():
                self._set_day_status(DayStatus.NO_TRADING, f"no trades dated {today} after {NO_TRADE_DECISION.strftime('%H:%M')}")
                log.info("floorsheet has no trades dated %s after %s NPT: not a trading day; nothing to do",
                         today, NO_TRADE_DECISION.strftime("%H:%M"))
                break
            if once:
                break
            ref_start = cycle_wall
            if (npt_now() - cycle_wall).total_seconds() >= POLL_SECONDS:         # idle chain drifted: back to :03
                ref_start = npt_now() - timedelta(seconds=MIN_CYCLE_GAP_SECONDS)
            pause = (next_cycle_slot(ref_start) - npt_now()).total_seconds()     # hh:mm:03 every minute
            if not self.force:
                pause = min(pause, (close_dt - npt_now()).total_seconds())
            if pause > 0:
                time.sleep(pause)

        log.info("session over; finalizing")
        self.finish()

    def _started_too_early(self, max_wait_minutes: float | None) -> bool:
        """--single-day (CI) guard: more than `max_wait_minutes` before the open -> do not idle.
        A manual dispatch at night used to sleep until the open and was killed by the job timeout (the log ends at
        'waiting for the market to open'). Negative / None disables the guard."""
        if max_wait_minutes is None or max_wait_minutes < 0:
            return False
        now = npt_now()
        first = at(now.date(), MARKET_OPEN)
        lead = (first - now).total_seconds() / 60
        if lead <= max_wait_minutes:
            return False
        earliest = first - timedelta(minutes=max_wait_minutes)
        msg = (f"started {now:%H:%M:%S} NPT ({to_utc(now):%H:%M:%S} UTC), {lead:.0f} min before the "
               f"open at {MARKET_OPEN:%H:%M} NPT (limit {max_wait_minutes:g} min). Exiting WITHOUT waiting so "
               f"the job timeout is not consumed. The scheduled run starts at 10:00 NPT; start a manual run from "
               f"{earliest:%H:%M} NPT, or pass --max-wait-minutes -1 to wait anyway.")
        log.warning(msg)
        if os.environ.get("GITHUB_ACTIONS") == "true":
            print(f"::warning title=Floorsheet engine did not wait::{msg}", flush=True)
        return True

    def run(self, once: bool = False, single_day: bool = False,
            max_wait_minutes: float | None = MAX_WAIT_BEFORE_FIRST_SLOT_MINUTES) -> None:
        """Session after session: sleeps through the nights; a day without trades ends itself early."""
        if single_day and not once and not self.force and self._started_too_early(max_wait_minutes):
            return
        while True:
            self.run_session(once)
            if once or single_day or self.force:
                return
            nxt = next_session_start(npt_now())
            log.info("next session check %s NPT", nxt.strftime("%a %Y-%m-%d %H:%M"))
            self._sleep_until(nxt - timedelta(seconds=2 * START_BROWSER_BEFORE_OPEN_SECONDS))


# ==============================================================
# 9. ENTRY POINT
# ==============================================================

def setup_logging(level: str = "INFO") -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
    )


def log_run_context() -> None:
    """First log lines of every run: the clock in UTC and NPT, the process timezone (log timestamps are in LOCAL
    time, i.e. NPT only when TZ=Asia/Kathmandu is set), and how GitHub started the run."""
    now_u, now_n, now_local = utc_now(), npt_now(), datetime.now().astimezone()
    log.info("startup clock: UTC %s | NPT %s | process local time %s (TZ=%r) - log timestamps are LOCAL time",
             now_u.strftime("%Y-%m-%d %H:%M:%S"), now_n.strftime("%Y-%m-%d %H:%M:%S"),
             now_local.strftime("%H:%M:%S%z"), os.environ.get("TZ"))
    if now_local.utcoffset() != now_n.utcoffset():
        log.warning("process timezone offset %s differs from NPT %s: log timestamps are NOT NPT "
                    "(scheduling itself always uses NPT)", now_local.utcoffset(), now_n.utcoffset())
    env = os.environ.get
    event = env("GITHUB_EVENT_NAME")
    if not event:
        log.info("run context: not running under GitHub Actions")
        return
    started = env("RUN_STARTED_AT")
    log.info("run context: event=%s run_id=%s attempt=%s actor=%s ref=%s cron=%s run_started_at=%s",
             event, env("GITHUB_RUN_ID"), env("GITHUB_RUN_ATTEMPT"), env("GITHUB_ACTOR"), env("GITHUB_REF_NAME"),
             env("RUN_SCHEDULE_CRON") or "-", started or "unknown")
    if event == "schedule" and started:
        try:
            began = datetime.fromisoformat(started.replace("Z", "+00:00")).astimezone(NPT)
            delay = (began - at(began.date(), dtime(10, 0))).total_seconds() / 60
            log.info("scheduled run began %s NPT = %+.0f min vs the 10:00 NPT cron", began.strftime("%H:%M:%S"), delay)
        except ValueError:
            log.warning("could not parse RUN_STARTED_AT=%r", started)
    elif event != "schedule":
        log.info("this is a %s run (not the 10:00 NPT cron): it can start at any time of day", event)


_SHUTDOWN_REQUESTED = False


def install_signal_handlers() -> None:
    """GitHub cancels / times out a job with SIGINT, then SIGTERM a few seconds later, then SIGKILL. SIGTERM used to
    kill the process with the WAL still open. Both signals now raise KeyboardInterrupt once, so main() can close the
    store cleanly; a repeated signal during that cleanup is ignored."""
    def handler(signum, _frame):
        global _SHUTDOWN_REQUESTED
        if _SHUTDOWN_REQUESTED:
            return
        _SHUTDOWN_REQUESTED = True
        raise KeyboardInterrupt(f"signal {signum}")
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, handler)
        except (ValueError, OSError):       # not the main thread / unsupported platform
            pass


def main() -> int:
    global TIMEFRAMES
    parser = argparse.ArgumentParser(description="NEPSE live floorsheet engine")
    parser.add_argument("--no-db", action="store_true", help="do not touch PostgreSQL (scrape + local store only)")
    parser.add_argument("--force", action="store_true", help="ignore trading-day / market-hours gating (testing)")
    parser.add_argument("--once", action="store_true", help="run a single cycle and finish")
    parser.add_argument("--local-db", default=str(LOCAL_DB_PATH), help="path of the local SQLite file")
    parser.add_argument("--timeframes", default=",".join(t[0] for t in TIMEFRAMES),
                        help="candle timeframes to write, comma separated (15m, 1h, 1d)")
    parser.add_argument("--single-day", action="store_true", help="run today's session only, then exit")
    parser.add_argument("--max-wait-minutes", type=float, default=MAX_WAIT_BEFORE_FIRST_SLOT_MINUTES,
                        help="with --single-day: exit at once when started more than this many minutes before the "
                             "10:45 NPT open (default %(default)s; negative = wait however long it takes)")
    parser.add_argument("--verify-snapshot", action="store_true",
                        help="only run integrity_check on the CI cache snapshot (exit 0 = clean single file) and exit")
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args()
    try:
        TIMEFRAMES = parse_timeframes(args.timeframes)
    except ValueError as e:
        parser.error(str(e))

    setup_logging(args.log_level)
    if args.verify_snapshot:
        snap = default_snapshot_path(args.local_db)
        ok, detail = verify_sqlite_file(snap, full=True)
        stray = [f.name for f in sqlite_sidecars(snap) if f.exists()]
        log.info("snapshot %s: integrity_check=%s sidecars=%s", snap, detail, stray or "none")
        return 0 if ok and not stray else 1
    log_run_context()
    install_signal_handlers()
    store = LocalStore(args.local_db)
    sink = None if args.no_db else PgSink()
    engine = Engine(store, sink, force=args.force)
    try:
        engine.run(once=args.once, single_day=args.single_day, max_wait_minutes=args.max_wait_minutes)
    except KeyboardInterrupt:
        log.info("stopped by user / signal: closing the local store first, then the browser")
        store.close()                       # data first; Chrome's quit() can hang
        try:
            engine.browser.close()
        except Exception:
            log.exception("closing the browser failed")
    finally:
        store.close()                       # idempotent
        if sink is not None:
            sink.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())