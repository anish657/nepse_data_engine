"""
NEPSE Live Floorsheet Engine
============================
The NEPSE timetable (Asia/Kathmandu) drives the engine; the start time never moves a session boundary:

    10:30-10:45  pre-open trading (at NEPSE; the engine is idle)
    ~10:52       pre-open transactions appear on the floorsheet -> fetched and stored with session_type = PRE_OPEN
    10:52-11:00  idle (retries while the publication is delayed, until PREOPEN_DEADLINE = 11:00)
    11:00-15:00  CONTINUOUS trading: every minute only the NEW floorsheet rows are scraped (session_type = CONTINUOUS)
    15:00-15:05  final scrapes, completeness check, finalization, PostgreSQL synchronization, resources released
    next day     wait (persistent mode) or exit (github mode)

No weekday / holiday calendar: a day is a trading day only when the floorsheet shows contract numbers dated today
(YYYYMMDD prefix). Every minute it scrapes ONLY the new floorsheet
rows (SN | Contract No. | Symbol | Buyer | Seller | Qty | Rate | Amount), keeps them in a local
SQLite file, and pushes PostgreSQL tables (create them with market_tables.sql first):

  * market_snapshot  one row per stock = its latest summary. Updated every minute from the
                     whole day's trades (pre-open INCLUDED: they are real trades and decide the day's open price):
                     latest_price = last trade, open_price = first trade,
                     total_quantity / total_transactions / total_amount = day totals,
                     last_trade_at = when the newest trade was scraped. A stock that has not
                     traded today keeps its previous values; on its first trade of a new day the
                     row moves to that date and previous_close = the old latest_price.
  * symbol_daily_prices  one row per symbol AND trading date (create it with sql/symbol_daily_prices.sql; the engine also
                     runs CREATE TABLE IF NOT EXISTS). first / latest traded price with the contract number that
                     decides "latest", previous_close, closing_price, pct_change, is_final. latest = the trade with the
                     HIGHEST contract number (the execution sequence), never the last row a page returned. Whole-day
                     figures (pre-open included), like market_snapshot. See Engine._previous_for for the
                     source-of-truth hierarchy and Engine.finalize_day for finalization.
  * pre-open record  the PRE_OPEN rows are in the local SQLite `trades` table (LocalStore.preopen_summary), marked by
                     session_type there and in the PostgreSQL backup below.
  * floorsheet_trades / floorsheet_meta  durable backup of every individual trade and of the recovery markers
                     (floorsheet_backup.py, db/migrations/001_floorsheet_backup.sql). SQLite stays the working
                     database; after a restart it is rebuilt from these tables where rows are missing.

Session classification (the floorsheet has NO trade time and NO session field - see classify_session)
  - first seen by a scrape read before 11:00                          -> PRE_OPEN
  - first seen after the pre-open data was seen published (a 10:52-11:00 scrape stored PRE_OPEN rows) -> CONTINUOUS
  - contract number <= a proven PRE_OPEN one / >= a proven CONTINUOUS one -> that session (the engine already
    treats the contract number as the execution sequence)
  - no publication evidence: CONTINUOUS only for a contract number above everything stored, seen after a good
    scrape at/after 11:00 (a late-published pre-open batch has LOWER numbers, so it is never taken for continuous)
  - everything else -> UNCLASSIFIED = unknown. Kept in the daily snapshot. NULL session_type (rows stored before this
    schema change) is treated like UNCLASSIFIED.
  Limitation: a start after 11:00 without a pre-open snapshot, or a pre-open publication later than 11:00, leaves the
  affected trades UNCLASSIFIED (never guessed).

Run (venv active, common/db.py available for Postgres):

    python floorsheet_engine.py                      # persistent mode: a daily loop, sleeps through the nights
    python floorsheet_engine.py --mode github        # today's cycle, finalize, release, exit (same as --single-day)
    python floorsheet_engine.py --no-db              # scrape + local store only
    python floorsheet_engine.py --once --force --no-db   # one test cycle, any time
    FLOORSHEET_NEW_SCHEDULE_FROM=2026-12-01 ...      # first trading date that carries a session_type (default 2026-12-02)

Daily lifecycle (one cycle, any start time)
  - Before 10:52:    sleeps (interruptible, no busy loop) holding NOTHING: no SQLite, PostgreSQL or Chrome. Resources are
                     opened RESOURCE_LEAD_SECONDS (90s) before 10:52, startup recovery runs, Chrome starts 60s before,
                     the pre-open fetch runs at 10:52 and the engine idles until 11:00.
  - 10:52-11:00:     pre-open fetch at once (stored rows are never duplicated), idle until 11:00.
  - 11:00-15:05:     market-day check, then the regular loop (a new scrape every minute).
  - after 15:05:     one catch-up scrape + completeness check + finalization.
  - After finalization / a confirmed no-trading day: complete PostgreSQL sync, WAL checkpoint + verified snapshot, close
    SQLite, PostgreSQL and Chrome, clear in-memory caches (release_resources). Durable data (trades, recovery
    metadata, pending sync) stays in SQLite. The next cycle reopens everything.
  - The cycle is marked done (meta cycle_done:<date>) only when synchronization completed; a rerun the same day
    skips it, an incomplete one is retried.
  - SIGINT / SIGTERM: sleeps wake at once, the local store is checkpointed + snapshotted, everything is released.
  - A lock file (<local db>.lock) stops a second engine from using the same local database.

Behaviour
  - "As of" banner: the page shows its data time in `.table__asofdate span` ('As of Nov 30, 2026, 11:00:00 AM');
    it is parsed by parse_asof_text and drives the stale-page checks. It is awaited, never replaced by the clock.
  - Pagination: every walk is staged and validated (ScanValidator) and ends with a ScanReport (verified_stable /
    incremental_ok / uncertain / failed; also in the scan_log table). A structural failure (skipped / repeated page,
    wrong page size, numbering jump) stores NOTHING; a moved As-of or odd ordering stores the valid rows but marks the
    scan uncertain. The provider has no snapshot id, so after the close up to FINAL_VERIFY_ATTEMPTS full scans decide
    whether the day is confirmed (a verified scan, or two agreeing ones) - only then are closing prices final.
  - Page state: after every load, refresh and browser restart the page size is verified (restored to 500 if the
    site reset it). A walk that cannot be completed fails as a whole and stores nothing, so no gap is left
    behind the resume point.
  - Trading date: the trade date of a row is the first 8 digits of its contract number (YYYYMMDD), cross-checked
    against the page banner (see contract_trade_date / assign_trade_dates / classify_market_state).
  - Starting early never makes the engine exit: it waits. Optional CI guard: --max-wait-minutes N (github mode)
    exits at once when started more than N minutes before 10:52 NPT, so a manual dispatch at night cannot burn the
    job timeout (default: off).
  - Local store durability: WAL is checkpointed (TRUNCATE) at the end of the session and on every clean shutdown
    (SIGINT / SIGTERM included); a verified single-file snapshot (<db dir>/cache/<db stem>.snapshot.db) is written
    every SNAPSHOT_INTERVAL_SECONDS and at shutdown - that snapshot, never the live db/-wal/-shm, is what CI caches.
  - Market-day detection (no weekday / holiday calendar): published pre-open data confirms the day. Otherwise (late
    start, or nothing published by 11:00) a READ-ONLY check looks for a contract number dated today (NPT). A delayed
    pre-open publication, a failed request, a website error, a not-yet-started session and a quiet session are NEVER
    read as "no trading"; only a page that loaded fine and still has no contract dated today at/after
    NO_TRADE_DECISION (11:05) is. The evidence is logged with NO_TRADING_CONFIRMED.
  - New rows only: each contract is stored once (PRIMARY KEY on trade_date + contract_no; the
    floorsheet SN is stored too). The scraper walks pages only until it reaches stored rows.
  - Data finished (no new rows)? Re-check after 3s, 5s, 8s, then 1 minute. Still nothing ->
    the browser is restarted and scraping resumes from the stored contracts / SN.
  - Any failure: 3 attempts with 2s / 4s / 8s backoff (browser restarted), then the cycle is
    skipped and the loop goes on. A failed cycle never touches market_snapshot.
  - Postgres down? Data stays in SQLite flagged unsynced (pg_synced / daily_synced) and is pushed on a later cycle.
    Trades not yet backed up are never purged.
  - Started after 15:05 on a trading day? One catch-up scrape reads the full floorsheet, then the
    daily snapshot / prices are written. Started late in the session? Same, from the first scrape.
  - After 15:05 NPT a completeness check re-reads the whole floorsheet, logs a WARNING for every
    trade the local store was missing (and stores it), then the day is finalized.
  - Browser restarts log the contract no. / SN the scrape resumes after.
  - Smart resume (RESUME_SKIP_ENABLED, --no-resume-skip) is INACTIVE: _walk_once never calls the planner. Normal
    polling stops after CONFIRM_KNOWN_PAGES pages with nothing new, and recovery / post-close walks read every page.
  - Cycles run at hh:mm:03 every minute.
  - Structured events (grep EVENT=): ENGINE_STARTED CURRENT_TIME_CHECK WAITING_FOR_PREOPEN_DATA PREOPEN_DATA_CHECK
    PREOPEN_DATA_AVAILABLE PREOPEN_DATA_STORED PREOPEN_DATA_DELAYED WAITING_FOR_CONTINUOUS_SESSION
    CONTINUOUS_SESSION_STARTED SCRAPING RECOVERY_STARTED RECOVERY_COMPLETED
    FINALIZING_SESSION DATABASE_SYNC_STARTED DATABASE_SYNC_COMPLETED NO_TRADING_CONFIRMED RESOURCES_RELEASED
    SLEEPING_UNTIL_NEXT_DAY ENGINE_SHUTDOWN.

Needs: selenium, beautifulsoup4, sqlalchemy, tzdata, common/db.py, psycopg2 (bulk upserts).
"""

import argparse
import gc
import json
import logging
import os
import re
import shutil
import signal
import sqlite3
import sys
import tempfile
import threading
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
sys.path.insert(1, str(Path(__file__).resolve().parent))
import floorsheet_backup
from common.chrome_flags import apply_lean_args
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
MAX_PAGES_PER_CYCLE = 400        # safety stop for first-time / reconciliation full scans
CONFIRM_KNOWN_PAGES = 3          # normal polling: stop after this many pages in a row with no new contract
DOM_POLL_SECONDS = 0.2           # poll / settle interval while waiting for the table

# Warm page: keep the page open and refresh it with its Filter button instead of driver.get()
WARM_PAGE = True                 # False = full page load every cycle (the old behaviour)
WARM_REFRESH_WAIT_SECONDS = 3    # how long to wait for the table to react to the Filter click
WARM_MAX_ASOF_AGE_SECONDS = 90   # market hours: older "As of" banner after a warm refresh -> full reload
WARM_FULL_RELOAD_EVERY = 30      # safety net: full reload after this many warm refreshes

# Schedule (NPT)
POLL_SECONDS = 60
SCRAPE_SECOND = 3                # cycles are aligned to hh:mm:03
MIN_CYCLE_GAP_SECONDS = 10       # never start two cycles closer than this when aligning
START_BROWSER_BEFORE_OPEN_SECONDS = 60
RESOURCE_LEAD_SECONDS = 90       # resources (SQLite, PostgreSQL, Chrome) are opened this long before they are needed
SLEEP_CHUNK_SECONDS = 30         # interruptible sleeps wake at least this often (signals / date change)
CLOSE_AT_HOUR, CLOSE_AT_MINUTE = 15, 5         # process exits here

# Recovery
IDLE_WAITS_SECONDS = (3, 5, 8)      # no new rows: re-check after 3s, 5s, 8s ...
IDLE_FINAL_WAIT_SECONDS = 60        # ... then 1 minute; still nothing -> restart the browser and resume
STALE_BANNER_SECONDS = 300          # warn when the page "As of" time is older than this
CYCLE_BACKOFF_SECONDS = (2, 4, 8)   # 3 attempts per cycle

# Local storage
LOCAL_DB_PATH = Path(__file__).with_name("floorsheet_local.db")
RETENTION_DAYS = 3
SQLITE_CHUNK = 400
SNAPSHOT_INTERVAL_SECONDS = 900      # verified cache snapshot at most this often (CI cache source)
CHECKPOINT_ATTEMPTS = 3              # wal_checkpoint(TRUNCATE) retries when another connection holds the WAL

# OPTIONAL CI guard (github mode only): refuse to idle longer than this many minutes before the first slot (the 10:52
# pre-open fetch). DISABLED by default (None): the engine must be able to start at any time of day and never exits
# just because it started early. Enable it to protect the CI job timeout, e.g. --max-wait-minutes 60 (earliest
# accepted start 09:52 NPT) or FLOORSHEET_MAX_WAIT_MINUTES=60. A negative value also disables it.
MAX_WAIT_BEFORE_FIRST_SLOT_MINUTES: float | None = (float(os.environ["FLOORSHEET_MAX_WAIT_MINUTES"])
                                                    if os.environ.get("FLOORSHEET_MAX_WAIT_MINUTES") else None)

# Pre-open retrieval (10:52). Environment variables override the defaults (no code change needed).
PREOPEN_RETRY_SECONDS = float(os.environ.get("FLOORSHEET_PREOPEN_RETRY_SECONDS", "15"))   # pause between two checks
PREOPEN_MAX_ATTEMPTS = 40                      # hard cap of checks, whatever the clock says
PREOPEN_LOG_EVERY = 4                          # log every n-th "still delayed" check (no log spam)

# Postgres
BULK_PAGE_SIZE = 1000              # rows per INSERT statement
FULL_WALK_MAX_ATTEMPTS = 3         # after a restore: failed full reconciliation walks before going back to incremental
BACKUP_RETRY_SECONDS = 300         # persistent mode: retry a pending trade backup this often between sessions
BACKUP_SHUTDOWN_BUDGET_SECONDS = 10   # time for one last backup while releasing resources / on SIGTERM

# Scan validation (ScanValidator) and the post-close reconciliation
REPEATED_PAGE_OVERLAP = 0.9        # a page sharing >= this share of its contracts with the page before it is a repeated page
FINAL_VERIFY_ATTEMPTS = 3          # full scans tried after the close to get one that is verified (As-of stable)

# INACTIVE (never called by _walk_once). Smart resume of deep walks (ResumePlan / _walk_once / SeleniumPager.goto_page). Environment FLOORSHEET_RESUME_SKIP=0
# or --no-resume-skip turns it off: every deep walk then reads every page from page 1, exactly as before.
RESUME_SKIP_ENABLED = os.environ.get("FLOORSHEET_RESUME_SKIP", "1").strip().lower() not in ("0", "false", "no", "off")
RESUME_MIN_LAST_PAGE = 8           # avoid jumping on small floorsheets; use direct resume for deeper scans
RESUME_OVERLAP_PAGES = 3           # re-read only the final 3 known pages as a safety overlap
RESUME_CHECKPOINT_VERSION = 1


# ==============================================================
# 2. TIME & CALENDAR
# ==============================================================

NPT = ZoneInfo("Asia/Kathmandu")  # UTC+05:45

# Actual NEPSE timetable (NPT). ONE constant per event: nothing here is derived from another.
PREOPEN_START = dtime(10, 30)        # pre-open order entry opens
PREOPEN_END = dtime(10, 45)          # pre-open trading ends
PREOPEN_FETCH = dtime(10, 52)        # pre-open transactions show up on the floorsheet around now -> fetch them
# Last moment a "pre-open data not published yet" check keeps retrying. At this time the continuous session starts
# whether or not pre-open data was found (it must never be blocked by a delayed publication).
PREOPEN_DEADLINE = dtime.fromisoformat(os.environ.get("FLOORSHEET_PREOPEN_DEADLINE", "11:00"))
PREOPEN_FINAL_CHECK_SECONDS = 20     # one more pre-open scrape this long before the open (late additions stay PRE_OPEN)
MARKET_OPEN = dtime(11, 0)           # CONTINUOUS trading starts
MARKET_CLOSE = dtime(15, 0)
# First trading date whose trades carry a session_type (PRE_OPEN / CONTINUOUS / UNCLASSIFIED). Earlier days keep
# session_type NULL and are never classified. Override with FLOORSHEET_NEW_SCHEDULE_FROM=YYYY-MM-DD.
NEW_SCHEDULE_FROM = date.fromisoformat(os.environ.get("FLOORSHEET_NEW_SCHEDULE_FROM", "2026-12-02"))
# No weekday / holiday calendar: the contract numbers on the floorsheet say whether today trades. If the page
# still lists only earlier days at this time and nothing of today is stored, there is no session today.
# The pre-open fetch (10:52) can still find nothing when publication is late, so a "no trading" verdict is never
# given before this time - and never from a failed request.
NO_TRADE_DECISION = dtime(11, 5)

SESSION_PRE_OPEN, SESSION_CONTINUOUS, SESSION_UNCLASSIFIED = "PRE_OPEN", "CONTINUOUS", "UNCLASSIFIED"
CONFIRM_RETRY_WAITS_SECONDS = (5, 10, 20)   # market-day check found nothing / failed -> re-check (5s / 10s / 20s)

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
    """Clock window of the CONTINUOUS session only (11:00-15:00 NPT). The pre-open session is not 'open' here.
    Whether today trades at all is decided by the contract numbers."""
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
    WAIT_OPEN = "wait_open"                     # before 10:52: nothing to fetch yet (pre-open trading 10:30-10:45 runs at NEPSE)
    PREOPEN = "preopen"                         # 10:52 - 11:00: pre-open data retrieval, then idle until the open
    REGULAR = "regular"                         # 11:00 - 15:00 continuous trading
    FINALIZATION = "finalization"               # 15:00 - 15:05
    DONE = "done"                               # 15:05 onwards


def schedule_phase(now: datetime) -> Phase:
    now = now.astimezone(NPT)
    t = now.time()
    if t < PREOPEN_FETCH:
        return Phase.WAIT_OPEN
    if t < MARKET_OPEN:
        return Phase.PREOPEN
    if t < MARKET_CLOSE:
        return Phase.REGULAR
    if t < dtime(CLOSE_AT_HOUR, CLOSE_AT_MINUTE):
        return Phase.FINALIZATION
    return Phase.DONE


class MarketState(str, Enum):
    NOT_STARTED = "not_started"                 # before the first trade of today / page not updated yet
    PREOPEN_DATA = "preopen_trades"             # before 11:00: today's (pre-open) trades are on the page
    REGULAR_SESSION = "regular_trades"          # new trades arrived 11:00 - 15:05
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
        # Before the continuous session: today's contracts on the page are PRE-OPEN trades; nothing at all means the
        # pre-open data is not published yet (or there is no session) - the clock alone never says which.
        return MarketState.PREOPEN_DATA if (new_rows > 0 or stored_today > 0) else MarketState.NOT_STARTED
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
    PREOPEN_PENDING = "preopen_data_pending"    # pre-open data not published yet: NOT a holiday, retrying
    CONFIRMED = "confirmed_trading_day"         # pre-open data / the market-day check / today's stored trades confirmed it
    NO_TRADING = "no_trading_data_day"          # confirmed: no contract dated today


def classify_probe(today: date, rows: list[dict]) -> Probe:
    """Pure decision from the raw rows of a successfully loaded page. Reuses contract_date_counts /
    contract_trade_date: invalid contract numbers are ignored, an empty list is NO_TODAY, and earlier days'
    contracts never count as today."""
    return Probe.TODAY_FOUND if today in contract_date_counts(rows or []) else Probe.NO_TODAY


def classify_session(loaded_at: datetime, prior_ok: datetime | None, preopen_evidenced: bool, ord_: int,
                     pre_max: int | None, cont_min: int | None, newest_ord: int | None = None) -> str:
    """Session of a trade FIRST seen by a scrape read at `loaded_at`. The floorsheet carries no trade time and no
    session field, so the evidence is the clock, the observation interval and the contract sequence - never a guess:

      1. read before MARKET_OPEN (11:00)               -> PRE_OPEN. Continuous trading cannot have produced it yet.
      2. contract number <= the newest proven PRE_OPEN one -> PRE_OPEN (sequence: it precedes a proven pre-open trade).
      3. `preopen_evidenced` (a scrape between PREOPEN_FETCH and the open already SAW and stored today's pre-open
         rows, i.e. the pre-open data was published): whatever is new now came after it -> CONTINUOUS.
      4. contract number >= the oldest proven CONTINUOUS one -> CONTINUOUS.
      5. no evidence that the pre-open data was ever published. A previous good scrape at/after the open plus a
         contract number ABOVE everything stored so far (`newest_ord`) -> CONTINUOUS (a strictly newer trade in an
         already-running continuous session). A late-published pre-open batch has LOWER numbers than the continuous
         trades already stored, so it is never taken for continuous trading.
      6. everything else -> UNCLASSIFIED: honest 'unknown'.
    Rules 2-5 rely on the assumption the engine already uses everywhere: the contract number is the execution sequence.
    Rows stored before sessions existed keep session_type NULL and are treated like UNCLASSIFIED."""
    loaded_at = loaded_at.astimezone(NPT)
    open_dt = at(loaded_at.date(), MARKET_OPEN)
    if loaded_at < open_dt:
        return SESSION_PRE_OPEN
    if pre_max is not None and ord_ <= pre_max:
        return SESSION_PRE_OPEN
    if preopen_evidenced:
        return SESSION_CONTINUOUS
    if cont_min is not None and ord_ >= cont_min:
        return SESSION_CONTINUOUS
    if (prior_ok is not None and prior_ok.astimezone(NPT) >= open_dt and newest_ord is not None
            and ord_ > newest_ord):
        return SESSION_CONTINUOUS
    return SESSION_UNCLASSIFIED


_LOG_CTX: dict = {"date": None, "stage": "-", "session": "-"}


def set_log_context(**kw) -> None:
    """Fields every structured event repeats: trading date, processing stage, session type."""
    _LOG_CTX.update(kw)


def ev(event: str, msg: str = "", *, level: int = logging.INFO, session: str | None = None, stage: str | None = None,
       window: tuple[datetime, datetime] | None = None, error: object = None, **fields) -> None:
    """One structured log line: EVENT=<NAME> npt=<Nepal time> date=<trading date> session=<type> stage=<stage>
    [window=<start>-<end>] [key=value ...] [error=...] | free text. Greppable, one line per event."""
    now = npt_now()
    parts = [f"EVENT={event}", f"npt={now:%Y-%m-%d %H:%M:%S}", f"date={_LOG_CTX.get('date') or now.date()}",
             f"session={session or _LOG_CTX.get('session', '-')}", f"stage={stage or _LOG_CTX.get('stage', '-')}"]
    if window:
        parts.append(f"window={window[0].astimezone(NPT):%H:%M}-{window[1].astimezone(NPT):%H:%M}")
    parts.extend(f"{k}={v}" for k, v in fields.items())
    if error is not None:
        parts.append(f"error={error}")
    log.log(level, " ".join(parts) + (f" | {msg}" if msg else ""))


_STOP_EVENT = threading.Event()        # set by SIGINT / SIGTERM (install_signal_handlers) or by a test


def interruptible_sleep(seconds: float) -> None:
    """Sleep without a busy loop; a shutdown request wakes it at once (KeyboardInterrupt -> clean shutdown)."""
    if _STOP_EVENT.wait(max(0.0, seconds)):
        raise KeyboardInterrupt("shutdown requested")


def next_session_start(now: datetime) -> datetime:
    """Tomorrow's first slot: the pre-open fetch (10:52). Every calendar day is a candidate: a day without trades is
    found out from the contract numbers inside run_session and costs one short wake-up."""
    return at(now.date() + timedelta(days=1), PREOPEN_FETCH)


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


class ScanStatus(str, Enum):
    """What ONE pagination walk can honestly claim. There is deliberately no 'complete': the provider offers no
    snapshot id, so the strongest claim is 'verified_stable' (see ScanValidator.finish)."""
    VERIFIED_STABLE = "verified_stable"   # walked to the final page, every check passed, As-of identical at start and end
    INCREMENTAL_OK = "incremental_ok"     # stopped on stored rows; structure sound, As-of unchanged
    UNCERTAIN = "uncertain"               # the rows are valid, but completeness cannot be claimed (see warnings / notes)
    FAILED = "failed"                     # structural failure: NOTHING from this walk is stored


@dataclass
class PageStat:
    page_no: int
    rows: int
    first_contract: str
    last_contract: str
    desc_steps: int                       # adjacent row pairs with a falling contract number
    asc_steps: int                        # adjacent row pairs with a rising contract number
    sn_first: int | None
    sn_last: int | None
    known: int = 0                        # contracts of this page that were already stored / known
    new: int = 0                          # contracts of this page that were not stored yet

    @property
    def direction(self) -> str:
        if self.desc_steps and self.asc_steps:
            return "mixed"                # the page is NOT sorted by contract number
        return "desc" if self.desc_steps else "asc" if self.asc_steps else "single"


@dataclass
class ScanReport:
    """Everything one walk found out about itself (logged every cycle, stored in scan_log)."""
    kind: str = "incremental"             # 'full' = reached the final page, 'incremental' = stopped on stored rows
    status: ScanStatus = ScanStatus.UNCERTAIN
    pages: int = 0
    rows_read: int = 0
    unique_contracts: int = 0
    new_contracts: int = 0                # not stored yet
    previously_seen: int = 0              # already stored (or known-rejected)
    duplicate_rows: int = 0               # a contract listed again inside the same walk (live shifts overlap pages)
    backfilled: int = 0                   # new contracts older than the newest stored one (arrived late)
    repeated_pages: list[int] = field(default_factory=list)
    transition_errors: list[str] = field(default_factory=list)
    non_monotonic_pages: list[int] = field(default_factory=list)
    direction_flips: int = 0
    invalid_contracts: int = 0
    final_page_reached: bool = False
    asof_start: datetime | None = None
    asof_end: datetime | None = None
    asof_changed: bool = False            # inside THIS walk (not between two cycles)
    sn_mode: str = "unknown"              # 'global' (SN runs across pages), 'per_page' or 'unknown'
    pages_scanned: int = 0                # pages actually read (less than `pages` when a resume skipped some)
    site_rows: int | None = None          # rows the site lists, from the final page: (pages - 1) * size + rows on it
    resume: str = "off"                   # off | not_applicable | skipped_pages | full_after_fallback
    resume_last_page: int | None = None   # estimated last successfully scraped page the plan was built on
    resume_start_page: int | None = None  # page the walk jumped to
    resume_skipped_pages: int = 0
    page_stats: list[PageStat] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)    # need attention
    notes: list[str] = field(default_factory=list)       # expected in live trading

    def summary(self) -> str:
        return (f"scan {self.kind}/{self.status.value}: pages={self.pages} read={self.rows_read} "
                f"unique={self.unique_contracts} new={self.new_contracts} known={self.previously_seen} "
                f"dup={self.duplicate_rows} backfilled={self.backfilled} repeated_pages={len(self.repeated_pages)} "
                f"transition_errors={len(self.transition_errors)} unordered_pages={len(self.non_monotonic_pages)} "
                f"flips={self.direction_flips} invalid={self.invalid_contracts} "
                f"final_page={'yes' if self.final_page_reached else 'no'} sn={self.sn_mode} "
                f"scanned={self.pages_scanned} resume={self.resume}"
                f"{f'(start={self.resume_start_page},skipped={self.resume_skipped_pages})' if self.resume_start_page else ''} "
                f"as-of {self.asof_start} -> {self.asof_end}")


@dataclass(frozen=True)
class PrevClose:
    """Reference price of a symbol for a trading date."""
    price: Decimal | None
    trade_date: date | None               # trading date the price closed on (None for the legacy fallback)
    source: str                           # 'daily_final' | 'daily_provisional' | 'fallback'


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
    report: ScanReport | None = None   # validation report of the walk (None when no walk happened)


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


# trades.bucket15 / trades.bucket60 are legacy columns of the existing local SQLite schema (NOT NULL, so they cannot be
# dropped or left out of an INSERT on an existing database file). Nothing computes or reads candle buckets any more:
# new rows just get this constant.
_LEGACY_BUCKET = ""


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
        silent gaps in the stored trades, so then nothing is merged and the cache is rebuilt from the
        floorsheet (the damaged file is kept). The -shm file is never copied: SQLite rebuilds it from the WAL."""
        tables = ("trades", "meta")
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
        log.warning("salvage: recovered %d trade(s), %d meta row(s) from %s "
                    "(every table was fully readable; the damage was outside the table data)",
                    counts["trades"], counts["meta"], src)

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
                seen_since   TEXT,
                bucket15     TEXT    NOT NULL,
                bucket60     TEXT    NOT NULL,
                session_type TEXT,                -- PRE_OPEN | CONTINUOUS | UNCLASSIFIED; NULL = stored before sessions existed
                daily_synced INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (trade_date, contract_no)
            );
            CREATE INDEX IF NOT EXISTS ix_trades_symbol ON trades (trade_date, symbol);
            CREATE INDEX IF NOT EXISTS ix_trades_b15 ON trades (bucket15);
            CREATE INDEX IF NOT EXISTS ix_trades_b60 ON trades (bucket60);
            CREATE INDEX IF NOT EXISTS ix_trades_unsynced ON trades (trade_date, symbol) WHERE daily_synced = 0;
            CREATE INDEX IF NOT EXISTS ix_trades_sym_ord ON trades (trade_date, symbol, ord);
            CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS scan_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT, trade_date TEXT, started_at TEXT NOT NULL,
                kind TEXT NOT NULL, status TEXT NOT NULL, pages INTEGER, rows_read INTEGER,
                new_contracts INTEGER, previously_seen INTEGER, duplicate_rows INTEGER, backfilled INTEGER,
                repeated_pages INTEGER, transition_errors INTEGER, invalid_contracts INTEGER,
                unordered_pages INTEGER, direction_flips INTEGER, asof_start TEXT, asof_end TEXT, details TEXT
            );
        """)
        have = {r[1] for r in self.con.execute("PRAGMA table_info(trades)")}
        if "sn" not in have:
            self.con.execute("ALTER TABLE trades ADD COLUMN sn INTEGER NOT NULL DEFAULT 0")
        if "seen_since" not in have:        # NULL = unknown interval (rows stored before recovery existed): treated as ambiguous
            self.con.execute("ALTER TABLE trades ADD COLUMN seen_since TEXT")
        if "session_type" not in have:      # migration: nullable, no default - existing rows are NOT classified by assumption
            self.con.execute("ALTER TABLE trades ADD COLUMN session_type TEXT")
        if "pg_synced" not in have:         # 1 = PostgreSQL committed this trade (floorsheet_trades)
            self.con.execute("ALTER TABLE trades ADD COLUMN pg_synced INTEGER NOT NULL DEFAULT 0")
        self.con.execute("CREATE INDEX IF NOT EXISTS ix_trades_pg_pending ON trades (trade_date, ord) "
                         "WHERE pg_synced = 0")
        self.con.execute("CREATE INDEX IF NOT EXISTS ix_trades_session ON trades (trade_date, session_type)")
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

    def insert_trades(self, trade_date: date, seen_at: datetime, rows: list[TradeRow],
                      seen_since: datetime | None = None, session_type: str | None = None) -> int:
        """Store new trades. seen_at = stamp of the scrape that first saw them; seen_since = the previous good
        scrape (the trades happened somewhere in [seen_since, seen_at]). None = interval unknown.
        session_type = PRE_OPEN | CONTINUOUS | UNCLASSIFIED (None only for days that are not on the session grid).
        INSERT OR IGNORE on (trade_date, contract_no): a re-scraped trade is never duplicated nor re-classified."""
        since = min(seen_since, seen_at).isoformat() if seen_since is not None else None
        before = self.con.total_changes
        self.con.executemany(
            "INSERT OR IGNORE INTO trades (trade_date, contract_no, ord, sn, symbol, buyer, seller, qty, "
            "rate_c, amount_c, seen_at, seen_since, bucket15, bucket60, session_type) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [
                (trade_date.isoformat(), r.contract_no, r.ord, r.sn, r.symbol, r.buyer, r.seller, r.qty,
                 r.rate_c, r.amount_c, seen_at.isoformat(), since, _LEGACY_BUCKET, _LEGACY_BUCKET, session_type)
                for r in rows
            ],
        )
        self.con.commit()
        return self.con.total_changes - before

    def dates_with_trades(self) -> list[date]:
        cur = self.con.execute("SELECT DISTINCT trade_date FROM trades ORDER BY trade_date")
        return [date.fromisoformat(r[0]) for r in cur]

    def last_contract(self, trade_date: date) -> tuple[str, int] | None:
        """(contract_no, sn) of the newest stored trade of that day: the resume point."""
        return self.con.execute(
            "SELECT contract_no, sn FROM trades WHERE trade_date = ? ORDER BY ord DESC LIMIT 1",
            (trade_date.isoformat(),),
        ).fetchone()

    def record_scan(self, trade_date: date | None, rep: ScanReport) -> None:
        """One row per walk (also failed ones): the reconciliation history across scans."""
        self.con.execute(
            "INSERT INTO scan_log (trade_date, started_at, kind, status, pages, rows_read, new_contracts, previously_seen, "
            "duplicate_rows, backfilled, repeated_pages, transition_errors, invalid_contracts, unordered_pages, "
            "direction_flips, asof_start, asof_end, details) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (trade_date.isoformat() if trade_date else None, utc_now().isoformat(), rep.kind, rep.status.value,
             rep.pages, rep.rows_read, rep.new_contracts, rep.previously_seen, rep.duplicate_rows, rep.backfilled,
             len(rep.repeated_pages), len(rep.transition_errors), rep.invalid_contracts,
             len(rep.non_monotonic_pages), rep.direction_flips,
             rep.asof_start.isoformat() if rep.asof_start else None,
             rep.asof_end.isoformat() if rep.asof_end else None,
             " | ".join([*rep.warnings, *rep.notes])[:2000]))
        self.con.commit()

    # ---- daily (market_snapshot / symbol_daily_prices) --------------------
    def all_symbols(self, trade_date: date) -> list[str]:
        cur = self.con.execute("SELECT DISTINCT symbol FROM trades WHERE trade_date = ?", (trade_date.isoformat(),))
        return [r[0] for r in cur]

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
                        SELECT symbol, rate_c, qty, amount_c, seen_at, ord, contract_no,
                               ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY ord ASC)  AS a,
                               ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY ord DESC) AS d
                        FROM trades WHERE trade_date = ? AND symbol IN ({marks}))
                    SELECT symbol,
                           MAX(CASE WHEN a = 1 THEN rate_c END),
                           MAX(CASE WHEN d = 1 THEN rate_c END),
                           MAX(rate_c), MIN(rate_c), SUM(qty), SUM(amount_c), COUNT(*),
                           MAX(seen_at),
                           MAX(CASE WHEN a = 1 THEN ord END), MAX(CASE WHEN a = 1 THEN contract_no END),
                           MAX(CASE WHEN d = 1 THEN ord END), MAX(CASE WHEN d = 1 THEN contract_no END),
                           MAX(CASE WHEN d = 1 THEN seen_at END)
                    FROM t GROUP BY symbol""",
                (trade_date.isoformat(), *chunk),
            )
            for sym, o, last, hi, lo, vol, amt, cnt, seen, f_ord, f_no, l_ord, l_no, l_seen in cur:
                out[sym] = {"open_c": o, "ltp_c": last, "high_c": hi, "low_c": lo, "volume": vol, "amount_c": amt,
                            "transactions": cnt, "last_seen": datetime.fromisoformat(seen),
                            # chronological identity of the first / last trade (contract number = sequence)
                            "first_ord": f_ord, "first_contract": f_no, "last_ord": l_ord, "last_contract": l_no,
                            "last_trade_seen": datetime.fromisoformat(l_seen)}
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

    # ---- sessions ------------------------------------------------------
    def session_counts(self, day: date) -> dict[str, int]:
        """{session_type: trades}; rows stored before sessions existed are counted under 'LEGACY'."""
        cur = self.con.execute("SELECT COALESCE(session_type, 'LEGACY'), COUNT(*) FROM trades WHERE trade_date = ? "
                               "GROUP BY 1", (day.isoformat(),))
        return {k: n for k, n in cur}

    def sequence_bounds(self, day: date) -> tuple[int | None, int | None]:
        """(newest PRE_OPEN contract ord, oldest CONTINUOUS contract ord) of the day: the proven ends of the sequence."""
        return tuple(self.con.execute(
            "SELECT MAX(CASE WHEN session_type = 'PRE_OPEN' THEN ord END), "
            "MIN(CASE WHEN session_type = 'CONTINUOUS' THEN ord END) FROM trades WHERE trade_date = ?",
            (day.isoformat(),)).fetchone())

    def preopen_summary(self, day: date) -> dict:
        """The separately stored pre-open record of a day (rows stay in `trades`, classified PRE_OPEN)."""
        n, syms, first, last, qty, amt = self.con.execute(
            "SELECT COUNT(*), COUNT(DISTINCT symbol), MIN(contract_no), MAX(contract_no), COALESCE(SUM(qty), 0), "
            "COALESCE(SUM(amount_c), 0) FROM trades WHERE trade_date = ? AND session_type = 'PRE_OPEN'",
            (day.isoformat(),)).fetchone()
        return {"trades": n, "symbols": syms, "first_contract": first, "last_contract": last,
                "quantity": qty, "amount_c": amt}

    # ---- meta / housekeeping -------------------------------------------
    def get_last_ok(self) -> datetime | None:
        row = self.con.execute("SELECT value FROM meta WHERE key = 'last_ok_at'").fetchone()
        return datetime.fromisoformat(row[0]) if row else None

    def get_meta(self, key: str) -> str | None:
        row = self.con.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return row[0] if row else None

    def set_meta(self, key: str, value: str) -> None:
        self.con.execute("INSERT OR REPLACE INTO meta VALUES (?, ?)", (key, value))
        self.con.commit()

    def is_day_final(self, day: date) -> bool:
        return self.get_meta(f"final:{day.isoformat()}") == "1"

    def set_last_ok(self, when: datetime) -> None:
        self.con.execute("INSERT OR REPLACE INTO meta VALUES ('last_ok_at', ?)", (when.isoformat(),))
        self.con.commit()

    def purge(self, today: date, keep_unbacked: bool = False) -> None:
        """Drop old cache rows atomically; rebuild cache if corruption is detected.
        keep_unbacked: a PostgreSQL backup is configured, so old trades it has not committed yet are kept."""
        cutoff = (today - timedelta(days=RETENTION_DAYS)).isoformat()
        delete_trades = "DELETE FROM trades WHERE trade_date < ?" + (" AND pg_synced = 1" if keep_unbacked else "")
        try:
            with self.con:
                self.con.execute(delete_trades, (cutoff,))
                self.con.execute("DELETE FROM meta WHERE key LIKE 'presession:%'")     # legacy keys, no longer written
                self.con.execute("DELETE FROM scan_log WHERE substr(started_at, 1, 10) < ?", (cutoff,))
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
                self.con.execute(delete_trades, (cutoff,))
                self.con.execute("DELETE FROM meta WHERE key LIKE 'presession:%'")     # legacy keys, no longer written
                self.con.execute("DELETE FROM scan_log WHERE substr(started_at, 1, 10) < ?", (cutoff,))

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

def build_driver(perf_log: bool = False):
    chrome_options = Options()
    if perf_log:                                   # --probe-provider only: record the page's network traffic
        chrome_options.set_capability("goog:loggingPrefs", {"performance": "ALL"})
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
    apply_lean_args(chrome_options)                  # memory-lean switches (NEPSE_CHROME_LEAN=0 disables them)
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
    if os.environ.get("NEPSE_DEBUG_ARTIFACTS", "0").strip().lower() not in ("1", "true", "yes", "on"):
        return          # off by default: a 500-row page is megabytes of HTML and Render's disk is small
    debug_dir = Path(__file__).resolve().parent / "_debug"
    debug_dir.mkdir(exist_ok=True)
    try:
        driver.save_screenshot(str(debug_dir / f"{tag}.png"))
        (debug_dir / f"{tag}.html").write_text(driver.page_source, encoding="utf-8")
        _log(f"  [debug] saved {tag}.png / {tag}.html -> {debug_dir}")
        old = sorted((p for p in debug_dir.iterdir() if p.suffix in (".png", ".html")),
                     key=lambda p: p.stat().st_mtime)
        for p in old[:-10]:                          # keep only the 10 newest files
            p.unlink(missing_ok=True)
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


def find_previous_button(driver):
    """Locate an enabled Previous pagination control; return None if unavailable."""
    try:
        candidates = driver.find_elements(
            By.XPATH,
            "//a[contains(normalize-space(.), 'Previous')] | "
            "//a[contains(normalize-space(.), 'Prev')] | "
            "//a[@aria-label='Previous'] | //button[@aria-label='Previous'] | "
            "//li[contains(@class,'previous')]//a | //li[contains(@class,'previous')]//button"
        )
    except Exception:
        return None
    for el in candidates:
        try:
            parent_class = el.find_element(By.XPATH, "./..").get_attribute("class") or ""
            el_class = el.get_attribute("class") or ""
            aria_disabled = (el.get_attribute("aria-disabled") or "").lower()
            disabled_attr = el.get_attribute("disabled")
            if ("disabled" in parent_class.lower() or "disabled" in el_class.lower()
                    or aria_disabled == "true" or disabled_attr is not None):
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
            "symbol": sys.intern(cells[2]),      # repeated thousands of times per walk: share one string object
            "buyer": sys.intern(cells[3]),
            "seller": sys.intern(cells[4]),
            "quantity": clean_number_text(cells[5]),
            "rate": clean_number_text(cells[6]),
            "amount": clean_number_text(cells[7]),
        })

    if skipped:
        _log(f"  [warn] skipped {skipped} row(s) with unexpected cell count on this page")

    return data


# --- live scraping --------------------------------------------------------

# Numbered pagination (ngx-pagination: <pagination-controls><ul class="ngx-pagination"><li class="current">..).
# Nothing here is assumed to exist: when the numbers cannot be read, goto_page raises and the walk stays sequential.
_PAGER_ROOT_JS = ("const pc = document.querySelector('pagination-controls') || document.querySelector('ul.ngx-pagination')"
                  " || document.querySelector('.pagination');")
_PAGER_ITEMS_JS = _PAGER_ROOT_JS + r"""
if (!pc) return null;
return Array.from(pc.querySelectorAll('li')).map((li, i) => {
  const a = li.querySelector('a, button');
  const spans = li.querySelectorAll('span');
  const label = (li.textContent || '').replace(/\s+/g, ' ').trim();
  const cand = spans.length ? (spans[spans.length - 1].textContent || '').trim() : label;
  let num = /^\d+$/.test(cand) ? parseInt(cand, 10) : null;
  const cls = (li.className || '').toLowerCase();
  const cur = cls.includes('current') || cls.includes('active')
              || li.querySelector('[aria-current="page"]') !== null
              || (a && a.getAttribute('aria-current') === 'page');
  return {i: i, num: num, current: !!cur, disabled: cls.includes('disabled'), hasLink: !!a && !cls.includes('ellipsis')};
});
"""
_PAGER_CLICK_JS = _PAGER_ROOT_JS + r"""
if (!pc) return false;
const li = pc.querySelectorAll('li')[arguments[0]];
const a = li ? li.querySelector('a, button') : null;
if (!a) return false;
a.click();
return true;
"""


def pagination_items(driver) -> list[dict]:
    """The <li> entries of the pagination control: {i, num, current, disabled, hasLink}. [] when absent."""
    try:
        return driver.execute_script(_PAGER_ITEMS_JS) or []
    except Exception:
        return []


def displayed_page_number(driver) -> int | None:
    """The page number the pagination control marks as current, or None when it cannot be read unambiguously."""
    nums = {it["num"] for it in pagination_items(driver) if it.get("current") and it.get("num") is not None}
    return nums.pop() if len(nums) == 1 else None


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
        if WARM_PAGE and self.loaded and self.warm_count <= WARM_FULL_RELOAD_EVERY:
            try:
                # A previous cycle may have stopped on page N. Return to page 1 using
                # the site's Previous control, then refresh in-place. If the control
                # is absent or navigation is uncertain, fall back to a clean load.
                if self.dirty and not self.return_to_first_page():
                    log.info("could not safely return to page 1; using full page load")
                elif self._warm_refresh():
                    self.warm = True
                    self.dirty = False
                    return
            except Exception as e:
                log.warning("warm refresh failed (%s); reloading the page", e)
        self.load()

    def return_to_first_page(self) -> bool:
        """Move back to page 1 without reloading; fail closed if navigation is ambiguous."""
        if self.page_no <= 1:
            self.page_no = 1
            self.dirty = False
            return True
        d = self.driver
        for _ in range(min(self.page_no - 1, MAX_PAGES_PER_CYCLE)):
            old_first = get_first_transaction_no(d)
            button = find_previous_button(d)
            if button is None or old_first is None:
                return False
            try:
                d.execute_script("arguments[0].click();", button)
                WebDriverWait(d, PAGE_LOAD_TIMEOUT, poll_frequency=DOM_POLL_SECONDS).until(
                    lambda x: get_first_transaction_no(x) != old_first
                )
            except (TimeoutException, StaleElementReferenceException):
                log_page_diagnostics(d, "previous_page_stuck", self.page_no)
                return False
            self.page_no -= 1
        if self.page_no != 1:
            return False
        self.dirty = False
        log.info("returned to page 1 using pagination controls")
        return True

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
        self.dirty = False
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

    def goto_page(self, target: int) -> int:
        """Jump FORWARD to page `target` by clicking the pagination's numbered links (several hops when the control
        shows only a window of numbers). Every hop is verified: the control must mark the clicked number as current
        AND the table must have changed. Retries use MAX_RETRIES_PER_PAGE like next_page. Raises ProviderError when
        the page numbers cannot be read, no link leads towards the target, or a hop does not land - the caller then
        falls back to the sequential walk. Returns the page now displayed."""
        d = self.driver
        shown = displayed_page_number(d)
        if shown is None:
            log_page_diagnostics(d, "page_number_unreadable", self.page_no)
            raise ProviderError("the displayed page number cannot be read: not jumping")
        if shown != self.page_no:
            raise ProviderError(f"pager state inconsistent: counted page {self.page_no}, control shows page {shown}")
        if target <= shown:
            raise ProviderError(f"goto_page only moves forward (on page {shown}, asked for page {target})")
        hops, started = 0, time.monotonic()
        max_hops = target - shown + 5      # worst case: the control offers a window of numbers and every hop moves one page
        while shown < target:
            hops += 1
            if hops > max_hops:
                raise ProviderError(f"page {target} not reached after {max_hops} hops (stopped on {shown})")
            reachable = [it for it in pagination_items(d) if it.get("num") is not None and it.get("hasLink")
                         and not it.get("disabled") and not it.get("current") and shown < it["num"] <= target]
            if not reachable:
                log_page_diagnostics(d, "jump_no_link", shown)
                raise ProviderError(f"no numbered link between page {shown} and page {target}: page {target} is "
                                    f"outside the current page range or the control has changed")
            shown = self._click_numbered(max(it["num"] for it in reachable), shown)
            self.page_no = shown
            self.dirty = True                # no longer on page 1: the next cycle reloads
        log.info("[RESUME] navigation reached page %d in %d hop(s), %.1fs", shown, hops, time.monotonic() - started)
        return shown

    def _click_numbered(self, num: int, before: int) -> int:
        d = self.driver
        old_first = get_first_transaction_no(d)
        for attempt in range(1, MAX_RETRIES_PER_PAGE + 1):
            item = next((it for it in pagination_items(d) if it.get("num") == num and it.get("hasLink")), None)
            try:
                clicked = bool(item) and d.execute_script(_PAGER_CLICK_JS, item["i"])
            except Exception as e:
                log.warning("[RESUME] click on page %d failed (%d/%d): %s", num, attempt, MAX_RETRIES_PER_PAGE, e)
                clicked = False
            if clicked:
                try:
                    WebDriverWait(d, PAGE_LOAD_TIMEOUT, poll_frequency=DOM_POLL_SECONDS).until(
                        lambda x: displayed_page_number(x) == num and get_first_transaction_no(x) != old_first)
                    wait_for_stable_table(d, timeout=10)
                    return num
                except TimeoutException:
                    log.warning("[RESUME] page %d did not open after the click (retry %d/%d, was page %d)", num,
                                attempt, MAX_RETRIES_PER_PAGE, before)
            time.sleep(2)
        log_page_diagnostics(d, "jump_stuck", before)
        raise ProviderError(f"could not open page {num} from page {before}")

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


def _sn(raw: dict) -> int | None:
    s = str(raw.get("sn", ""))
    return int(s) if s.isdigit() else None


def page_stat(page_no: int, rows: list[dict]) -> PageStat:
    """Ordering evidence of ONE page, from EVERY adjacent pair of rows (not just first vs last)."""
    ords = [o for o in (_ord(r["contract_no"]) for r in rows) if o is not None]
    return PageStat(
        page_no=page_no, rows=len(rows), first_contract=rows[0]["contract_no"], last_contract=rows[-1]["contract_no"],
        desc_steps=sum(a > b for a, b in zip(ords, ords[1:])), asc_steps=sum(a < b for a, b in zip(ords, ords[1:])),
        sn_first=_sn(rows[0]), sn_last=_sn(rows[-1]))


def detect_direction(page_rows: list[dict]) -> str:
    """'desc' = newest first, 'asc' = oldest first, 'single' = nothing to compare, 'mixed' = page not sorted."""
    return page_stat(1, page_rows).direction


class ResumeFallback(Exception):
    """The smart resume cannot be trusted any more (jump failed, wrong page, SN / numbering / count mismatch): the
    walk is repeated as a normal walk from page 1 (_walk_pages). Never escapes collect_new_rows."""


@dataclass(frozen=True)
class ResumePlan:
    """Where a deep walk may start. ok=False means: no usable checkpoint, scan from page 1 (reason says why)."""
    ok: bool
    reason: str = ""
    last_page: int | None = None          # estimated last successfully scraped page
    start_page: int = 1                   # page to jump to (1 = no jump)
    known_count: int = 0
    checkpoint: dict | None = None


def resume_checkpoint_key(d: date) -> str:
    return f"resume_ckpt:{d.isoformat()}"


def estimate_last_page(known_count: int, page_size: int) -> int | None:
    """Last page the stored contracts of the day fill: ceil(known / page size). None = nothing stored."""
    if known_count <= 0 or page_size <= 0:
        return None
    return -(-known_count // page_size)


def resume_start_page(last_page: int) -> int:
    """Small overlap rule. Pages 1..8 -> 1; 9 -> 6; 30 -> 27; 60 -> 57; 80 -> 77."""
    if last_page > RESUME_MIN_LAST_PAGE:
        return max(1, last_page - RESUME_OVERLAP_PAGES)
    return 1


def plan_resume(target_date: date, known_count: int, page_size: int, raw_checkpoint: str | None,
                max_pages: int | None = None) -> ResumePlan:
    """Validate the persistent checkpoint against the live store and compute the start page. Pure function.
    The checkpoint is written ONLY after a walk that reached the final page was persisted (Engine._save_resume_
    checkpoint), so 'no checkpoint' / 'invalid checkpoint' simply mean: scan from page 1."""
    max_pages = MAX_PAGES_PER_CYCLE if max_pages is None else max_pages
    if not raw_checkpoint:
        return ResumePlan(False, "no checkpoint stored for this day")
    try:
        ck = json.loads(raw_checkpoint)
        if not isinstance(ck, dict):
            raise ValueError("not an object")
        ck_date, ck_size = date.fromisoformat(ck["date"]), int(ck["page_size"])
        ck_last, ck_known, ck_rows = int(ck["last_page"]), int(ck["known_count"]), int(ck["site_rows"])
        version = int(ck.get("v", 0))
    except (ValueError, KeyError, TypeError) as e:
        return ResumePlan(False, f"checkpoint unreadable ({type(e).__name__}: {e})")
    if version != RESUME_CHECKPOINT_VERSION:
        return ResumePlan(False, f"checkpoint version {version} is not {RESUME_CHECKPOINT_VERSION}")
    if ck_date != target_date:
        return ResumePlan(False, f"checkpoint is for {ck_date}, not {target_date}")
    if ck_size != page_size:
        return ResumePlan(False, f"checkpoint page size {ck_size} differs from the current page size {page_size}")
    if ck_last < 1 or ck_rows < 1 or ck_last != -(-ck_rows // ck_size):
        return ResumePlan(False, f"checkpoint is inconsistent (last page {ck_last}, site rows {ck_rows})")
    if known_count < ck_known:
        return ResumePlan(False, f"store holds {known_count} contract(s), fewer than the {ck_known} at the checkpoint")
    est = estimate_last_page(known_count, page_size)
    if est is None or est < ck_last:
        return ResumePlan(False, f"estimated last page {est} is below the checkpoint page {ck_last}")
    if est > max_pages:
        return ResumePlan(False, f"estimated last page {est} is outside the page range (max {max_pages})")
    return ResumePlan(True, "", last_page=est, start_page=resume_start_page(est), known_count=known_count,
                      checkpoint=ck)


class _ResumeRun:
    """Mutable state of the smart resume inside ONE _walk_once call."""
    def __init__(self):
        self.attempted = False        # the plan was asked for (once per walk)
        self.active = False           # the walk jumped: failures now mean 'repeat as a full walk'
        self.landing: int | None = None   # page to check once it has been read (SN / numbering evidence)
        self.plan: ResumePlan | None = None
        self.skipped = 0
        self.note = ""                # why the plan was not used (for the report)


class ScanValidator:
    """Staging + validation of ONE pagination walk. Nothing here touches the store: collect_new_rows feeds it page
    by page and hands the caller `new_rows` only together with a ScanReport.

    Structural failures (fatal -> the walk raises, NOTHING is stored): page numbering jumps, a page larger than the
    page size, a non-final page that is not full, a repeated page, a whole page skipped (SN jump).
    Soft findings: structural/order observations and As-of movement are recorded for diagnostics. Mixed ordering
    alone does not force a full walk during normal incremental polling.

    Why valid rows may be stored from an UNCERTAIN walk: a trade is immutable and keyed by its contract number, so
    storing it can never be wrong. What can be wrong is the claim "nothing is missing" - which is why the status
    exists, and why the post-close full scans (Engine.verify_day) decide whether a day is confirmed."""

    def __init__(self, asof_start: datetime | None, known: set[str], target_date: date | None,
                 page_size: int = int(ITEMS_PER_PAGE)):
        self.report = ScanReport(asof_start=asof_start, asof_end=asof_start)
        self.known = known
        self.target_date = target_date
        self.page_size = page_size
        self.rows: dict[str, dict] = {}         # staging: contract -> raw row (first occurrence wins)
        self.new_rows: list[dict] = []          # staged rows that are not stored yet
        self.fatal: list[str] = []
        self.anomalies: list[str] = []
        self._stats: list[PageStat] = []
        self._signatures: dict[tuple, int] = {}
        self._last_set: set[str] = set()
        self._saw_known = False
        self._sn_global: bool | None = None
        self._expected_next = 1                 # the page number the next add_page must carry (moves on a resume jump)

    def begin_segment(self, page_no: int) -> None:
        """A resume jump: the next page is `page_no`, not previous + 1. Sequential numbering is required from here on
        (add_page still fails on any further jump), and the 'same as the page before' test starts afresh."""
        self._expected_next = page_no
        self._last_set = set()

    def check_landing(self, page_no: int, stat: PageStat) -> str | None:
        """First page read after a jump: the SN column is an independent witness of WHICH page the site really
        showed. SN is the row's rank in the live listing, so a global page starts at (page - 1) * size + 1.
        -> None when consistent, else the reason the jump cannot be trusted."""
        rep, size = self.report, self.page_size
        if stat.sn_first is None or stat.sn_last is None:
            rep.notes.append(f"page {page_no}: SN column unreadable, page identity rests on the pagination indicator")
            return None
        expected_first = (page_no - 1) * size + 1
        if stat.sn_first == expected_first:
            if stat.sn_last - stat.sn_first + 1 != stat.rows:
                return (f"page {page_no}: SN {stat.sn_first}..{stat.sn_last} is not contiguous for {stat.rows} row(s)")
            self._sn_global, rep.sn_mode = True, "global"
            return None
        if stat.sn_first == 1:
            self._sn_global, rep.sn_mode = False, "per_page"
            rep.notes.append(f"SN restarts on every page: page {page_no} identified by the pagination indicator only")
            return None
        return (f"page {page_no} starts at SN {stat.sn_first}: expected {expected_first} (global SN) or 1 (per-page "
                f"SN) - the site did not show page {page_no}")

    def fail(self, why: str) -> None:
        self.fatal.append(why)
        self.report.transition_errors.append(why)

    def add_page(self, page_no: int, rows: list[dict]) -> tuple[PageStat, bool]:
        """Validate and stage one page. -> (its PageStat, whether it contains an already known contract)."""
        rep = self.report
        expected = self._expected_next
        if page_no != expected:
            self.fail(f"page numbering jumped: expected page {expected}, got {page_no}")
        stat = page_stat(page_no, rows)
        prev = self._stats[-1] if self._stats else None
        rep.pages = max(rep.pages, page_no)
        rep.rows_read += len(rows)
        if len(rows) > self.page_size:
            self.fail(f"page {page_no} has {len(rows)} rows, more than the page size {self.page_size}")

        # --- repeated page: same first/last/size as an earlier page, or (almost) the same rows as the page before
        cset = {r["contract_no"] for r in rows}
        sig = (stat.first_contract, stat.last_contract, len(rows))
        if sig in self._signatures:
            rep.repeated_pages.append(page_no)
            self.fail(f"page {page_no} repeats page {self._signatures[sig]}")
        elif self._last_set and len(cset & self._last_set) >= REPEATED_PAGE_OVERLAP * len(cset):
            rep.repeated_pages.append(page_no)
            self.fail(f"page {page_no} is {len(cset & self._last_set)}/{len(cset)} identical to page {page_no - 1}")
        self._signatures.setdefault(sig, page_no)
        self._last_set = cset

        # --- SN calibration: SN either runs across pages (1..500, 501..1000) or restarts on every page.
        if prev is not None and page_no == 2 and prev.page_no == 1:
            self._sn_global = (prev.sn_last is not None and prev.sn_first == 1
                               and stat.sn_first == prev.sn_last + 1)
            rep.sn_mode = "global" if self._sn_global else "per_page"
        elif (prev is not None and prev.page_no == page_no - 1      # contiguous pages only: a resume jump is checked
              and self._sn_global and prev.sn_last is not None        # by check_landing, not by the SN gap rule
              and stat.sn_first is not None):
            gap = stat.sn_first - (prev.sn_last + 1)
            if gap:
                if gap % self.page_size == 0:
                    self.fail(f"page {page_no} starts at SN {stat.sn_first}, expected {prev.sn_last + 1}: "
                              f"{abs(gap) // self.page_size} page(s) skipped or repeated")
                else:
                    self.anomalies.append(f"page {page_no}: SN jumps from {prev.sn_last} to {stat.sn_first}")

        # --- ordering evidence
        direction = stat.direction
        if direction == "mixed":
            rep.non_monotonic_pages.append(page_no)
            # NEPSE's live table is not reliably sorted by contract number within a page.
            # This is useful diagnostic information, but not a reason to scan every page.
            rep.notes.append(f"page {page_no} has mixed contract ordering "
                             f"({stat.desc_steps} falling / {stat.asc_steps} rising steps)")
        if prev is not None:
            before = prev.direction
            if before in ("asc", "desc") and direction in ("asc", "desc") and before != direction:
                rep.direction_flips += 1
                rep.notes.append(f"page {page_no} ordering changed to {direction} after page {page_no - 1} {before}")
        log.log(logging.INFO if (direction in ("desc", "single") or page_no == 1) and not self.anomalies else logging.WARNING,
                "page %d ordering: %s first=%s last=%s falling=%d rising=%d SN %s..%s", page_no, direction,
                stat.first_contract, stat.last_contract, stat.desc_steps, stat.asc_steps, stat.sn_first, stat.sn_last)

        # --- staging
        hit_known, valid, added, below_known = False, 0, 0, 0
        page_known = page_new = 0
        for r in rows:
            cn = r["contract_no"]
            cd = contract_trade_date(cn)
            if cd is None:
                rep.invalid_contracts += 1
                self.new_rows.append(r)             # clean_rows counts and drops it, exactly as before
                continue
            valid += 1
            if cn in self.rows:
                rep.duplicate_rows += 1
                continue
            self.rows[cn] = r
            added += 1
            if cn in self.known:
                rep.previously_seen += 1
                page_known += 1
                hit_known = self._saw_known = True
            else:
                self.new_rows.append(r)
                page_new += 1
                if direction == "desc" and self._saw_known and cd == self.target_date:
                    below_known += 1
        if valid and added == 0 and page_no not in rep.repeated_pages:
            rep.repeated_pages.append(page_no)
            self.fail(f"page {page_no} only repeated contracts already collected in this walk")
        if below_known:
            # NEPSE publishes the newest trades at the TOP of the listing. A page can therefore
            # contain the newest unseen rows followed by the first already-stored contract and
            # (occasionally) additional unseen rows lower on that SAME page. This is not evidence
            # that pagination is oldest-first and must never trigger a walk to the bottom. Keep the
            # rows already present on this page, record the observation, and let _walk_once stop
            # at the stored boundary. The next poll starts again at page 1 and catches later rows.
            rep.notes.append(f"page {page_no}: {below_known} unseen contract(s) appeared below the stored "
                             f"boundary on a newest-first page; no older pages were requested")
        stat.known, stat.new = page_known, page_new
        self._stats.append(stat)
        self._expected_next = page_no + 1
        return stat, hit_known

    def note_transition(self, page_no: int, moved: bool) -> None:
        """Called after the pager tried to open the page after `page_no`."""
        if moved and self._stats and self._stats[-1].rows != self.page_size:
            self.fail(f"page {page_no} has {self._stats[-1].rows} rows but a next page exists "
                      f"(page size {self.page_size})")

    def finish(self, final_page_reached: bool, stopped_early: bool, asof_end: datetime | None) -> ScanReport:
        rep = self.report
        rep.asof_end = asof_end if asof_end is not None else rep.asof_end
        rep.asof_changed = rep.asof_end != rep.asof_start
        rep.final_page_reached = final_page_reached
        rep.kind = "full" if final_page_reached else "incremental"
        rep.unique_contracts, rep.new_contracts = len(self.rows), len(self.new_rows)
        rep.pages_scanned = len(self._stats)
        if final_page_reached and self._stats:       # the final page tells how many rows the site lists
            last = self._stats[-1]
            rep.site_rows = (last.page_no - 1) * self.page_size + last.rows
        rep.warnings.extend(self.anomalies)
        if rep.invalid_contracts:
            rep.warnings.append(f"{rep.invalid_contracts} row(s) have an unusable contract number and are not stored")
        if rep.asof_changed:
            rep.notes.append(f"As-of moved during the walk ({rep.asof_start} -> {rep.asof_end}): "
                             f"the provider has no stable snapshot, so a missed trade cannot be ruled out")
        if not (final_page_reached or stopped_early) and not self.fatal:
            rep.warnings.append("walk ended without reaching the final page or an intentional incremental stop")
        if rep.duplicate_rows:
            rep.notes.append(f"{rep.duplicate_rows} contract(s) listed more than once (pages overlapped)")
        if self.fatal:
            rep.status = ScanStatus.FAILED
            rep.warnings.extend(self.fatal)
        elif rep.warnings or rep.asof_changed:
            rep.status = ScanStatus.UNCERTAIN
        else:
            rep.status = ScanStatus.VERIFIED_STABLE if final_page_reached else ScanStatus.INCREMENTAL_OK
        return rep


def collect_new_rows(
    pager,
    seen_for: Callable[[date], set[str]],
    expected_date: date | None,
    previous_day_check: Callable[[date, list[dict]], bool] | None = None,
    resume_planner: Callable[[date, set[str]], ResumePlan] | None = None,
) -> ScrapeResult:
    """Walk the floorsheet pages and return the contracts that are not stored yet, plus a ScanReport.

    The NEPSE page is a live, offset-paginated table. Instead of guessing from the first and last row of a page,
    every page goes through a ScanValidator (staging): numbering, size, repeats, skipped pages and ordering are
    checked, and the walk is trusted only as far as the report says:

      * structural failure            -> ProviderError (report attached as .report), nothing is stored;
      * ordering anomaly              -> the walk continues to the final page (no early stop), report UNCERTAIN;
      * As-of moved during the walk   -> NO retry loop and NO discard: the valid rows are returned, the report is
                                         UNCERTAIN, and the post-close full scans reconcile the day;
      * normal incremental polling stops after CONFIRM_KNOWN_PAGES pages in a row with nothing new (no page cap);
      * unseen rows below a stored boundary on the same page are retained, not treated as an ordering anomaly;
      * first-time collection and explicit post-close reconciliation remain full scans.
    """
    holder: dict = {}
    try:
        return _walk_pages(pager, seen_for, expected_date, previous_day_check, holder, resume_planner)
    except ProviderError as e:
        v = holder.get("validator")
        if v is not None and getattr(e, "report", None) is None:
            v.report.status = ScanStatus.FAILED
            v.report.warnings.append(str(e))
            e.report = v.report
        raise


def _walk_pages(pager, seen_for, expected_date, previous_day_check, holder, resume_planner=None) -> ScrapeResult:
    """One walk. If the smart resume was used and cannot be trusted (ResumeFallback), the staged data of that walk is
    discarded and the walk is repeated as a normal full walk from page 1: a failed resume never yields a falsely
    successful or incomplete scrape."""
    try:
        return _walk_once(pager, seen_for, expected_date, previous_day_check, holder, resume_planner)
    except ResumeFallback as fb:
        log.warning("[RESUME] Checkpoint could not be validated")
        log.warning("[RESUME] Reason: %s", fb)
        log.warning("[RESUME] Falling back to full scan from page 1")
        holder.pop("validator", None)
        pager.invalidate()              # clean load of page 1; walking back with Previous would be slow and uncertain
        result = _walk_once(pager, seen_for, expected_date, previous_day_check, holder, None)
        if result.report is not None:
            result.report.resume = "full_after_fallback"
            result.report.notes.append(f"resume fallback to a full scan from page 1: {fb}")
        return result


def _fatal_in_walk(v: ScanValidator, rs: _ResumeRun) -> None:
    """Raise for a structural failure: after a resume jump it means 'repeat as a full walk', otherwise it fails the walk
    exactly as before."""
    if v.fatal:
        if rs.active:
            raise ResumeFallback("; ".join(v.fatal))
        raise ProviderError("; ".join(v.fatal))


def _resume_jump(pager, v: ScanValidator, rs: _ResumeRun, planner, target_date: date, prior_seen: set[str],
                 page: int) -> int | None:
    """A deep walk is needed and `page` has just been validated. Ask for the plan and, when it says so, jump forward.
    -> the page jumped to, or None (no jump: the walk simply goes on with the next page, which is the existing full
    scan). Raises ResumeFallback when the jump itself cannot be trusted."""
    try:
        plan = planner(target_date, prior_seen)
    except Exception as e:                          # an unreadable checkpoint must never break the scrape
        plan = ResumePlan(False, f"checkpoint lookup failed: {e}")
    rs.plan = plan
    if not plan.ok:
        rs.note = plan.reason
        log.info("[RESUME] Checkpoint could not be validated")
        log.info("[RESUME] Reason: %s", plan.reason)
        log.info("[RESUME] Falling back to full scan from page 1")
        return None
    log.info("[RESUME] Last successful page: %d (estimated from %d stored contract(s), checkpoint valid)",
             plan.last_page, plan.known_count)
    if plan.start_page <= page + 1:
        rs.note = (f"estimated last page {plan.last_page} needs no jump (start page {plan.start_page}, "
                   f"already on page {page})")
        log.info("[RESUME] Estimated last page %d is not above %d (or the walk is already there): normal scan",
                 plan.last_page, RESUME_MIN_LAST_PAGE)
        return None
    log.info("[RESUME] Resume strategy: %d-page overlap (re-read only the tail)", RESUME_OVERLAP_PAGES)
    log.info("[RESUME] Starting page: %d", plan.start_page)
    log.info("[RESUME] Jumping directly to page %d (skipping %d already-stored page(s))", plan.start_page,
             max(0, plan.start_page - page - 1))
    v.note_transition(page, True)                   # the page we leave must be a full page, or a next page cannot exist
    _fatal_in_walk(v, rs)
    try:
        landed = pager.goto_page(plan.start_page)
    except ProviderError as e:
        raise ResumeFallback(f"resume page {plan.start_page} could not be loaded: {e}") from e
    if landed != plan.start_page:
        raise ResumeFallback(f"requested page {plan.start_page} but the site shows page {landed}")
    v.begin_segment(plan.start_page)
    rs.active, rs.landing, rs.skipped = True, plan.start_page, plan.start_page - page - 1
    return plan.start_page


def _resume_prove(v: ScanValidator, rs: _ResumeRun, prior_seen: set[str], target_date: date,
                  asof_changed: bool) -> str | None:
    """The skipped pages were never read. They are accounted for by COUNT: every row the site lists is either one of
    the known contracts or one that this walk read as new. -> None when the numbers agree, a note when the difference
    is explained by a moving As-of (new arrivals; the next cycle reads them from page 1), else ResumeFallback."""
    if not v._stats:
        raise ResumeFallback("no page was read after the jump")
    last, size = v._stats[-1], v.page_size
    site_rows = (last.page_no - 1) * size + last.rows
    foreign = sum(1 for cn in v.rows if contract_trade_date(cn) != target_date)
    if foreign:
        raise ResumeFallback(f"{foreign} contract(s) dated other than {target_date} were read: the row count cannot "
                             f"account for the skipped pages")
    new_target = sum(1 for r in v.new_rows if contract_trade_date(r["contract_no"]) == target_date)
    accounted = len(prior_seen) + new_target
    if v._sn_global and last.sn_last is not None and last.sn_last != site_rows:
        raise ResumeFallback(f"final page {last.page_no} ends at SN {last.sn_last} but the site lists {site_rows} "
                             f"row(s): SN range inconsistent")
    log.info("[RESUME] Row count check: site lists %d, known %d + new %d = %d", site_rows, len(prior_seen),
             new_target, accounted)
    if site_rows == accounted:
        return None
    if site_rows > accounted:
        gap = site_rows - accounted
        if asof_changed:
            return (f"{gap} row(s) listed by the site are not read yet; As-of moved during the walk, so they are new "
                    f"arrivals expected on page 1 of the next cycle")
        raise ResumeFallback(f"{gap} row(s) listed by the site are neither stored nor read: possible gap in the "
                             f"{rs.skipped} skipped page(s)")
    raise ResumeFallback(f"stored + read contracts ({accounted}) exceed the {site_rows} row(s) the site lists")


def _walk_once(pager, seen_for, expected_date, previous_day_check, holder, resume_planner=None) -> ScrapeResult:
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

    v: ScanValidator | None = None
    page = 0
    full_walk = not prior_seen          # nothing stored yet: every page is needed
    final_reached = False
    stopped_on_known = False
    known_streak = 0                    # pages in a row that held only stored contracts
    rs = _ResumeRun()

    while page < MAX_PAGES_PER_CYCLE:
        page_rows = pager.read_page()
        if not page_rows:
            if page:
                if rs.active:
                    raise ResumeFallback(f"page {page + 1} returned no rows after the jump")
                if v is not None:
                    v.fail(f"page {page + 1} returned no rows: pagination incomplete")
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
                if result.direction == "asc":
                    log.warning("floorsheet still lists oldest first; every page must be scanned")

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

            v = ScanValidator(initial_asof, prior_seen, target_date, page_size=int(ITEMS_PER_PAGE))
            holder["validator"] = v

        stat, hit_known = v.add_page(page, page_rows)
        _fatal_in_walk(v, rs)
        if rs.attempted:
            log.info("[SCAN] Scanning page %d: rows=%d existing=%d new=%d", page, stat.rows, stat.known, stat.new)
        if rs.landing == page:
            why = v.check_landing(page, stat)
            if why:
                raise ResumeFallback(why)
            log.info("[RESUME] Page %d loaded and validated (requested %d, displayed %d, SN %s..%s)", page,
                     rs.landing, page, stat.sn_first, stat.sn_last)
            rs.landing = None
        # Newest trades are listed first. Stop only after CONFIRM_KNOWN_PAGES pages in a row hold nothing new; any new
        # row restarts the count. No page cap, so a large gap (restart, outage) is followed until stored rows are reached.
        # Not used when the site lists oldest first. An empty store and the post-close check still read every page.
        known_streak = known_streak + 1 if stat.known and not stat.new else 0
        if prior_seen and result.direction != "asc" and known_streak >= CONFIRM_KNOWN_PAGES:
            stopped_on_known = True
            v.report.notes.append(f"{known_streak} pages in a row hold only stored contracts: stopped at page {page}")
            log.info("[SCAN] Stored data confirmed at page %d (%d new row(s)); stopping", page, len(v.new_rows))
            break

        # A deep walk with stored rows: skip the pages the store already holds (smart resume, once per walk).
        if full_walk and prior_seen and resume_planner is not None and not rs.attempted:
            rs.attempted = True
            jumped = _resume_jump(pager, v, rs, resume_planner, target_date, prior_seen, page)
            if jumped:
                page = jumped - 1               # the loop adds 1 and reads the landing page
                continue
        try:
            moved = pager.next_page()
        except ProviderError as e:
            if rs.active:
                raise ResumeFallback(f"navigation failed after the jump: {e}") from e
            raise
        v.note_transition(page, moved)
        _fatal_in_walk(v, rs)
        if not moved:
            final_reached = True
            break
    else:
        raise ProviderError(f"pagination exceeded safety limit ({MAX_PAGES_PER_CYCLE} pages)")

    result.pages = page
    if v is None:                       # the first page never had rows: nothing was walked
        return result

    # The provider has no snapshot id. A changed As-of is recorded in the report, never turned into a retry loop.
    asof_end = pager.asof()
    resume_note = None
    if rs.active:
        if not final_reached:
            raise ResumeFallback("the resumed walk ended without reaching the final page")
        resume_note = _resume_prove(v, rs, prior_seen, target_date, asof_end != initial_asof)
    report = v.finish(final_reached, stopped_on_known, asof_end)
    if rs.plan is not None:
        report.resume_last_page = rs.plan.last_page
    if rs.active:
        report.kind, report.resume = "resumed", "skipped_pages"
        report.resume_start_page, report.resume_skipped_pages = rs.plan.start_page, rs.skipped
        if resume_note:
            report.notes.append(resume_note)
            if report.status in (ScanStatus.VERIFIED_STABLE, ScanStatus.INCREMENTAL_OK):
                report.status = ScanStatus.UNCERTAIN
        elif report.status == ScanStatus.VERIFIED_STABLE:
            report.status = ScanStatus.INCREMENTAL_OK     # structure sound, but not every page was read
        log.info("[RESUME] Sequential scan completed successfully")
        log.info("[RESUME] Pages scanned: %d (final page %d, %d page(s) skipped) | unique records: %d | existing: %d | "
                 "new: %d", report.pages_scanned, report.pages, rs.skipped, report.unique_contracts,
                 report.previously_seen, report.new_contracts)
    elif rs.attempted:
        report.resume = "not_applicable"
        if rs.note:
            report.notes.append(f"resume not used: {rs.note}")
    result.report = report
    result.rows = v.new_rows
    if report.direction_flips or report.non_monotonic_pages:
        result.direction = "mixed"
    if report.status == ScanStatus.UNCERTAIN:
        result.note = (result.note + "; " if result.note else "") + "scan uncertain"
    return result


# --- provider API probe (--probe-provider) ---------------------------------------------------
# Evidence for "does the backend support stable / cursor pagination?" must come from the site's REAL network
# requests. This records them; it never assumes an endpoint, parameter or field name.

_PAGING_HINTS = ("total", "size", "number", "sort", "pageable", "last", "first", "page", "count", "cursor", "next",
                 "prev", "snapshot", "version", "asof", "as_of", "date", "offset", "limit", "id")


def summarize_api_payload(payload, depth: int = 0, max_depth: int = 2) -> dict:
    """Describe the SHAPE of a JSON response (keys, list lengths, paging / sorting looking scalars, the first and last
    value of any contract-like field), never its bulk. Pure: unit-tested without a browser."""
    if isinstance(payload, list):
        return _summarize_list(payload)
    if not isinstance(payload, dict):
        return {"type": type(payload).__name__}
    out: dict = {}
    for key, value in payload.items():
        if isinstance(value, list):
            out[key] = _summarize_list(value)
        elif isinstance(value, dict):
            out[key] = summarize_api_payload(value, depth + 1, max_depth) if depth < max_depth else {"keys": sorted(value)[:20]}
        elif any(h in str(key).lower() for h in _PAGING_HINTS):
            out[key] = value
    return out


def _summarize_list(items: list) -> dict:
    info: dict = {"list_len": len(items)}
    dicts = [i for i in items if isinstance(i, dict)]
    if dicts:
        info["item_keys"] = sorted(dicts[0])[:30]
        for key in dicts[0]:
            if "contract" in str(key).lower():
                info[f"first_{key}"], info[f"last_{key}"] = dicts[0].get(key), dicts[-1].get(key)
    return info


def probe_provider(report_path: Path | None = None) -> dict:
    """Open the floorsheet with network logging, change the page size and press Next twice, and report every
    XHR / fetch request: method, URL, request body, status and the SHAPE of the JSON answer. Read the report to decide
    whether the backend offers a stable sort, offset or cursor paging, a total count or a snapshot id."""
    driver = build_driver(perf_log=True)
    requests: dict[str, dict] = {}
    try:
        pager = SeleniumPager(driver)
        pager.load()
        steps = ["page 1 (page size set to %s)" % ITEMS_PER_PAGE]
        for n in (2, 3):
            try:
                if not pager.next_page():
                    break
                steps.append(f"page {n}")
            except Exception as e:
                steps.append(f"page {n} failed: {e}")
                break
        for entry in driver.get_log("performance"):
            try:
                msg = json.loads(entry["message"])["message"]
            except (KeyError, ValueError):
                continue
            p = msg.get("params", {})
            if msg.get("method") == "Network.requestWillBeSent" and p.get("type") in ("XHR", "Fetch"):
                r = p["request"]
                requests[p["requestId"]] = {"method": r.get("method"), "url": r.get("url"),
                                            "post_data": (r.get("postData") or "")[:1000]}
            elif msg.get("method") == "Network.responseReceived" and p.get("requestId") in requests:
                requests[p["requestId"]]["status"] = p["response"].get("status")
        for rid, info in requests.items():
            try:
                body = driver.execute_cdp_cmd("Network.getResponseBody", {"requestId": rid})["body"]
                info["response_shape"] = summarize_api_payload(json.loads(body))
            except Exception as e:
                info["response_shape"] = f"unreadable: {e}"
        report = {"captured_at": npt_now().isoformat(), "steps": steps, "requests": list(requests.values())}
    finally:
        try:
            driver.quit()
        except Exception:
            pass
    path = report_path or Path(__file__).resolve().parent / "_debug" / "provider_probe.json"
    path.parent.mkdir(exist_ok=True)
    path.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    log.info("provider probe: %d XHR/fetch request(s) captured -> %s", len(requests), path)
    for info in requests.values():
        log.info("  %s %s status=%s body=%s", info["method"], info["url"], info.get("status"), info["post_data"][:200])
    return report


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
    if previous_close is None or previous_close <= 0:      # never divide by zero / a missing reference
        return None
    return ((_money(ltp_c) - previous_close) / previous_close * 100).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)


# market_snapshot.previous_close / pct_change come from the engine (build_day_rows): the previous trading day's
# close, one formula, written identically to symbol_daily_prices. The upsert only stores what it is given.
_SNAPSHOT_COLUMNS = ("stock_symbol", "latest_price", "open_price", "pct_change", "total_quantity",
                     "total_transactions", "total_amount", "previous_close", "trade_date", "last_trade_at")
_SNAPSHOT_TAIL = """
    ON CONFLICT (stock_symbol) DO UPDATE SET
        previous_close     = EXCLUDED.previous_close,
        pct_change         = EXCLUDED.pct_change,
        latest_price       = EXCLUDED.latest_price,
        open_price         = EXCLUDED.open_price,
        total_quantity     = EXCLUDED.total_quantity,
        total_transactions = EXCLUDED.total_transactions,
        total_amount       = EXCLUDED.total_amount,
        trade_date         = EXCLUDED.trade_date,
        last_trade_at      = EXCLUDED.last_trade_at
    WHERE market_snapshot.trade_date <= EXCLUDED.trade_date
"""

# symbol_daily_prices: one row per symbol and trading date (see sql/symbol_daily_prices.sql, identical DDL).
_DAILY_PRICES_DDL = (
    """CREATE TABLE IF NOT EXISTS symbol_daily_prices (
        stock_symbol          varchar(20)   NOT NULL,
        trade_date            date          NOT NULL,
        first_price           numeric(14,2),
        first_contract_no     varchar(18),
        first_ord             bigint,
        latest_price          numeric(14,2),
        latest_contract_no    varchar(18),
        latest_ord            bigint,
        latest_seen_at        timestamptz,
        previous_close        numeric(14,2),
        previous_close_date   date,
        previous_close_source varchar(20),
        closing_price         numeric(14,2),
        pct_change            numeric(12,4),
        is_final              boolean       NOT NULL DEFAULT false,
        trade_count           integer       NOT NULL DEFAULT 0,
        updated_at            timestamptz   NOT NULL DEFAULT now(),
        PRIMARY KEY (stock_symbol, trade_date),
        CHECK (latest_price IS NULL OR latest_price > 0),
        CHECK (NOT is_final OR closing_price IS NOT NULL)
    )""",
    "CREATE INDEX IF NOT EXISTS ix_symbol_daily_prices_date ON symbol_daily_prices (trade_date)",
)

_DAILY_PRICE_COLUMNS = ("stock_symbol", "trade_date", "first_price", "first_contract_no", "first_ord", "latest_price",
                        "latest_contract_no", "latest_ord", "latest_seen_at", "previous_close", "previous_close_date",
                        "previous_close_source", "closing_price", "pct_change", "is_final", "trade_count")
_DAILY_PRICE_LITERALS = (("updated_at", "CURRENT_TIMESTAMP"),)
# Idempotent and monotonic. The chronological key is latest_ord (the contract number = execution sequence):
#   * a row is only replaced by data that is at least as LATE (latest_ord >=): a rebuilt / partial local cache can never
#     move the latest price backwards, and re-processing the same trades changes nothing;
#   * a later trade (higher latest_ord) always wins, also over a final row (the day is re-opened: is_final follows the
#     incoming row, closing_price becomes NULL until the day is finalized again);
#   * the same latest_ord may finalize a provisional row but never un-finalize a final one;
#   * first_* only moves EARLIER (an earlier trade discovered late), trade_count never shrinks.
_DAILY_PRICE_TAIL = """
    ON CONFLICT (stock_symbol, trade_date) DO UPDATE SET
        first_price           = CASE WHEN EXCLUDED.first_ord <= COALESCE(symbol_daily_prices.first_ord, EXCLUDED.first_ord)
                                     THEN EXCLUDED.first_price ELSE symbol_daily_prices.first_price END,
        first_contract_no     = CASE WHEN EXCLUDED.first_ord <= COALESCE(symbol_daily_prices.first_ord, EXCLUDED.first_ord)
                                     THEN EXCLUDED.first_contract_no ELSE symbol_daily_prices.first_contract_no END,
        first_ord             = CASE WHEN EXCLUDED.first_ord <= COALESCE(symbol_daily_prices.first_ord, EXCLUDED.first_ord)
                                     THEN EXCLUDED.first_ord ELSE symbol_daily_prices.first_ord END,
        latest_price          = EXCLUDED.latest_price,
        latest_contract_no    = EXCLUDED.latest_contract_no,
        latest_ord            = EXCLUDED.latest_ord,
        latest_seen_at        = EXCLUDED.latest_seen_at,
        previous_close        = EXCLUDED.previous_close,
        previous_close_date   = EXCLUDED.previous_close_date,
        previous_close_source = EXCLUDED.previous_close_source,
        closing_price         = EXCLUDED.closing_price,
        pct_change            = EXCLUDED.pct_change,
        is_final              = EXCLUDED.is_final,
        trade_count           = CASE WHEN EXCLUDED.trade_count >= symbol_daily_prices.trade_count
                                     THEN EXCLUDED.trade_count ELSE symbol_daily_prices.trade_count END,
        updated_at            = CURRENT_TIMESTAMP
    WHERE COALESCE(symbol_daily_prices.latest_ord, -1) < EXCLUDED.latest_ord
       OR (symbol_daily_prices.latest_ord = EXCLUDED.latest_ord
           AND (EXCLUDED.is_final OR NOT symbol_daily_prices.is_final))
"""

# The latest EARLIER row of every symbol (portable window function). Days without a row of that symbol are skipped,
# so a stock that did not trade keeps its last real close; a missing / zero price is never used.
_DAILY_PREVIOUS_CLOSES = text("""
    WITH ranked AS (
        SELECT stock_symbol, trade_date, closing_price, latest_price, is_final,
               ROW_NUMBER() OVER (PARTITION BY stock_symbol ORDER BY trade_date DESC) AS rn
        FROM symbol_daily_prices
        WHERE trade_date < :day AND COALESCE(closing_price, latest_price) > 0)
    SELECT stock_symbol, COALESCE(closing_price, latest_price), trade_date, is_final FROM ranked WHERE rn = 1
""")

# Legacy previous-close seed (symbols without symbol_daily_prices history, e.g. the first days after that table was
# introduced): the market_snapshot row.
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
        self._daily_ok: bool | None = None         # symbol_daily_prices usable? (None = not checked yet)
        self.backup = floorsheet_backup.PgBackup(SessionLocal, self._bulk_upsert)    # raw trades + recovery markers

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

    def ensure_daily_prices(self) -> bool:
        """Create symbol_daily_prices when missing (CREATE ... IF NOT EXISTS, safe to repeat). If the DB user may not run
        DDL, the table must already exist (sql/symbol_daily_prices.sql). Otherwise the engine keeps its previous
        behaviour (legacy previous-close seeds, no daily price history) and says so once."""
        if self._daily_ok is None:
            try:
                with self._session() as db:
                    for statement in _DAILY_PRICES_DDL:
                        db.execute(text(statement))
                    db.commit()
                self._daily_ok = True
            except Exception as exc:
                log.warning("could not create symbol_daily_prices (%s); checking whether it already exists", exc)
                try:
                    with self._session() as db:
                        db.execute(text("SELECT 1 FROM symbol_daily_prices LIMIT 1"))
                    self._daily_ok = True
                except Exception:
                    log.error("symbol_daily_prices is NOT available: run sql/symbol_daily_prices.sql. Daily closing "
                              "prices are not tracked until then; market_snapshot keeps the legacy previous close.")
                    self._daily_ok = False
        return self._daily_ok

    def upsert_daily_prices(self, rows: list[dict]) -> None:
        self._bulk_upsert("symbol_daily_prices", _DAILY_PRICE_COLUMNS, _DAILY_PRICE_TAIL, rows, _DAILY_PRICE_LITERALS)

    def daily_previous_closes(self, day: date) -> dict[str, PrevClose]:
        """Previous-close reference per symbol for trading date `day`, from the engine's own daily history."""
        with self._session() as db:
            return {s: PrevClose(Decimal(str(price)), d, "daily_final" if final else "daily_provisional")
                    for s, price, d, final in db.execute(_DAILY_PREVIOUS_CLOSES, {"day": day})}

    def previous_closes(self, day: date) -> dict[str, Decimal]:
        """Legacy previous-close seed per symbol, from the market_snapshot row (see _PREVIOUS_CLOSE_FALLBACK)."""
        with self._session() as db:
            return {s: c for s, c in db.execute(_PREVIOUS_CLOSE_FALLBACK, {"day": day}) if c is not None}

    def close(self) -> None:
        self._dispose()


# ==============================================================
# 8. ENGINE
# ==============================================================

def usable_close(price) -> Decimal | None:
    """A close that may serve as a reference: a positive number. None / 0 / negative -> unavailable."""
    if price is None:
        return None
    price = Decimal(str(price))
    return price if price > 0 else None


def build_day_rows(day: date, aggregates: dict[str, dict], previous: dict[str, PrevClose],
                   final: bool) -> tuple[list[dict], list[dict]]:
    """(symbol_daily_prices rows, market_snapshot rows) of one trading day, from the day's aggregates.

    The latest price is the price of the chronologically LAST trade (highest contract number), never the last row
    a page happened to return. previous_close / pct_change are computed once here and written identically to both
    tables; pct_change is None (unavailable) without a positive previous close. `final` writes the closing price."""
    price_rows, snapshots = [], []
    for symbol, a in aggregates.items():
        prev = previous.get(symbol)
        prev_price = usable_close(prev.price) if prev else None
        latest = _money(a["ltp_c"])
        pct = _pct_change(a["ltp_c"], prev_price)
        price_rows.append({
            "stock_symbol": symbol, "trade_date": day,
            "first_price": _money(a["open_c"]), "first_contract_no": a["first_contract"], "first_ord": a["first_ord"],
            "latest_price": latest, "latest_contract_no": a["last_contract"], "latest_ord": a["last_ord"],
            "latest_seen_at": to_utc(a["last_trade_seen"]),      # when the trade was first SEEN (no execution time exists)
            "previous_close": prev_price,
            "previous_close_date": prev.trade_date if prev_price is not None else None,
            "previous_close_source": prev.source if prev_price is not None else None,
            "closing_price": latest if final else None, "pct_change": pct, "is_final": final,
            "trade_count": a["transactions"],
        })
        snapshots.append({
            "stock_symbol": symbol, "latest_price": latest, "open_price": _money(a["open_c"]), "pct_change": pct,
            "total_quantity": a["volume"], "total_transactions": a["transactions"],
            "total_amount": _money(a["amount_c"]), "previous_close": prev_price,
            "trade_date": day, "last_trade_at": to_utc(a["last_seen"]),
        })
    return price_rows, snapshots


_UNSET = object()


class Engine:
    def __init__(self, store: LocalStore | None, sink: PgSink | None, force: bool = False, *,
                 store_factory: Callable[[], LocalStore] | None = None,
                 sink_factory: Callable[[], PgSink | None] | None = None):
        """With factories the SQLite store, the PostgreSQL sink and Chrome are opened on first use and closed by
        release_resources() after every daily cycle (nothing is held while the engine waits for the next day / the
        10:52 fetch). Without factories (tests, embedding) the given objects are used as before and are never closed
        by the engine."""
        self._store = store
        self._store_factory = store_factory
        self._sink = _UNSET if (sink is None and sink_factory is not None) else sink
        self._sink_factory = sink_factory
        self.force = force
        self._done_dates: set[date] = set()                         # daily cycles finished by THIS process
        self._evidence: list[str] = []                              # why today was classified as trading / non-trading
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
        self._prev_daily: dict[date, dict[str, PrevClose]] = {}     # previous-close reference per symbol, per day
        self._day_confirmed: dict[date, bool] = {}                  # last completeness verdict per trading day
        self._rejected: dict[date, set[str]] = {}                   # contracts read but invalid: never stored, never "new"
        self._recovered = False                                     # SQLite reconciled with the PostgreSQL backup
        self._backup_pending = False                                # the last backup attempt left trades behind
        self._meta_sent: dict[str, str] = {}                        # recovery markers already mirrored
        self._full_walk_day: date | None = None                     # restored from backup: re-read the whole day once
        self._full_walk_tries = 0
        self.last_cycle_ok = True            # False = the last daily cycle failed (drives the exit code)

    # ---- lazily opened resources ---------------------------------------
    @property
    def store(self) -> LocalStore:
        if self._store is None:
            if self._store_factory is None:
                raise RuntimeError("the local store was released and there is no factory to reopen it")
            self._store = self._store_factory()
            ev("RESOURCE_OPENED", resource="sqlite", msg=f"local store opened ({self._store.path})")
        return self._store

    @store.setter
    def store(self, value: LocalStore | None) -> None:
        self._store = value

    @property
    def sink(self) -> PgSink | None:
        if self._sink is _UNSET:
            self._sink = self._sink_factory() if self._sink_factory else None
            if self._sink is not None:
                ev("RESOURCE_OPENED", resource="postgres", msg="PostgreSQL sink created (connects on first use)")
        return self._sink

    @sink.setter
    def sink(self, value: PgSink | None) -> None:
        self._sink = value

    def resources_open(self) -> dict[str, bool]:
        return {"sqlite": self._store is not None, "postgres": self._sink not in (None, _UNSET),
                "browser": self.browser.driver is not None}

    def release_resources(self, reason: str = "") -> None:
        """Idempotent, safe to call at any time (also from the shutdown path). Durable data is NEVER deleted here:
        pending PostgreSQL sync / recovery metadata stay in SQLite; only handles and caches are released.
        Order: SQLite first (WAL checkpoint + verified snapshot, because Chrome's quit() can hang), then PostgreSQL,
        then the browser. Opened-by-factory objects are dropped so the next cycle recreates them."""
        released = []
        if self._store is not None and self._sink not in (None, _UNSET):
            self.backup_trades(BACKUP_SHUTDOWN_BUDGET_SECONDS)       # before the store is closed and snapshotted
        self._recovered = False                                      # the next session reconciles again
        self._meta_sent.clear()
        if self._store is not None:
            try:
                self._store.close()                 # checkpoint (TRUNCATE) + snapshot + close; idempotent
                released.append("sqlite")
            except Exception as exc:
                ev("RESOURCE_RELEASE_FAILED", level=logging.ERROR, resource="sqlite", error=exc)
            if self._store_factory is not None:
                self._store = None
        if self._sink not in (None, _UNSET):
            try:
                self._sink.close()
                released.append("postgres")
            except Exception as exc:
                ev("RESOURCE_RELEASE_FAILED", level=logging.ERROR, resource="postgres", error=exc)
            if self._sink_factory is not None:
                self._sink = _UNSET
        if self.browser.driver is not None:
            try:
                self.browser.close()
                released.append("browser")
            except Exception as exc:
                ev("RESOURCE_RELEASE_FAILED", level=logging.ERROR, resource="browser", error=exc)
        self.pager = None
        # temporary memory only: everything below is rebuilt from SQLite / PostgreSQL on demand
        for cache in (self._seen, self._prev_seed, self._prev_daily, self._day_confirmed, self._rejected):
            cache.clear()
        self.last_result = None
        self.last_state = None
        self.trade_date = None
        gc.collect()
        if released:
            ev("RESOURCES_RELEASED", stage="cleanup", msg=f"released {', '.join(released)}"
               + (f" ({reason})" if reason else "") + "; caches cleared; durable data kept")

    # ---- durable trade backup / restart recovery ------------------------
    @property
    def backup(self):
        """The PostgreSQL trade backup, or None (--no-db / a sink without one). Never raises."""
        try:
            return getattr(self.sink, "backup", None)
        except Exception:
            log.exception("PostgreSQL sink could not be created; trades stay in SQLite")
            self._backup_pending = True
            return None

    def _purge(self, today: date) -> None:
        keep = self._sink_factory is not None or getattr(self._sink, "backup", None) is not None
        self.store.purge(today, keep_unbacked=keep)

    def recover_from_backup(self, today: date) -> bool:
        """Restore trades and markers SQLite lost (restart, missing / corrupt file). Retried until it succeeds; scraping
        is never blocked by it."""
        backup = self.backup
        if backup is None or self._recovered:
            return self._recovered
        try:
            backup.ensure()
            result = floorsheet_backup.restore(self.store, backup, today - timedelta(days=RETENTION_DAYS))
        except Exception as exc:
            log.error("RECOVERY INCOMPLETE: the PostgreSQL backup could not be read (%s: %.300s). Scraping continues with "
                      "the local data only; earlier days may be missing. Recovery is retried every cycle",
                      type(exc).__name__, exc)
            return False
        self._recovered = True
        for cache in (self._seen, self._day_confirmed):
            cache.clear()
        ev("BACKUP_RESTORE_COMPLETED", stage="recovery",
           msg=f"restored {sum(result.restored.values())} trade(s) from PostgreSQL {result.restored or ''}")
        if today.isoformat() in result.restored:
            self._full_walk_day = today     # trades made while down / never backed up: re-read the whole floorsheet
            self._full_walk_tries = 0
        for day in result.incomplete:
            if day == today.isoformat():
                log.warning("completeness of %s is not yet established: a full floorsheet walk will reconcile it", day)
            else:
                log.warning("COMPLETENESS UNKNOWN %s: restored from the backup, but that session never finished and its "
                            "floorsheet cannot be assumed available. Trades scraped after the last backup, or never "
                            "scraped, may be missing; closing prices not already final stay provisional", day)
        return True

    def backup_trades(self, budget_seconds: float | None = None) -> bool:
        """Push pending trades (then the recovery markers) to PostgreSQL. False = something is still only in SQLite."""
        backup = self.backup
        if backup is None:
            return not self._backup_pending
        try:
            if not floorsheet_backup.pending_count(self.store) and self._meta_unchanged():
                self._backup_pending = False
                return True
            backup.ensure()
            left = floorsheet_backup.push_trades(self.store, backup, budget_seconds)
            # Markers only after their trades, and only after recovery (a fresh cache must not overwrite better ones).
            if not left and self._recovered:
                floorsheet_backup.push_meta(self.store, backup, self._meta_sent)
            self._backup_pending = bool(left)
        except Exception as exc:
            self._backup_pending = True
            log.error("PostgreSQL trade backup FAILED (%s: %.300s); the trades stay in SQLite (pg_synced = 0) and are "
                      "retried", type(exc).__name__, exc)
        return not self._backup_pending

    def _meta_unchanged(self) -> bool:
        if not self._recovered:
            return True
        rows = self.store.con.execute("SELECT key, value FROM meta").fetchall()
        prefixes = floorsheet_backup._META_PREFIXES
        return all(self._meta_sent.get(k) == v for k, v in rows if k == "last_ok_at" or k.startswith(prefixes))

    # ---- scraping -------------------------------------------------------
    def seen_for(self, d: date) -> set[str]:
        """Today's stored contract numbers: loaded from SQLite once, then kept up to date in memory."""
        if d not in self._seen:
            self._seen[d] = self.store.seen_contracts(d)
            for old in [k for k in self._seen if k < d - timedelta(days=RETENTION_DAYS)]:
                del self._seen[old]
        return self._seen[d]

    def known_for(self, d: date) -> set[str]:
        """Contracts the walk must not treat as new: stored ones + ones that failed validation (they are never
        stored, so without this they would look 'new' - and 'below stored ones' - in every cycle)."""
        seen, rejected = self.seen_for(d), self._rejected.get(d)
        return seen | rejected if rejected else seen

    def _remember_rejected(self, raw_rows: list[dict], kept: list[TradeRow]) -> None:
        kept_nos = {r.contract_no for r in kept}
        for raw in raw_rows:
            cn = (raw.get("contract_no") or "").strip()
            cd = contract_trade_date(cn)
            if cd is not None and cn not in kept_nos:
                self._rejected.setdefault(cd, set()).add(cn)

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

    def _resume_plan(self, d: date, known: set[str]) -> ResumePlan:
        """Checkpoint + stored contracts -> where a deep walk may start (plan_resume). Read-only."""
        return plan_resume(d, len(known), int(ITEMS_PER_PAGE), self.store.get_meta(resume_checkpoint_key(d)))

    def _save_resume_checkpoint(self, d: date, rep: ScanReport) -> None:
        """Persist 'the site was read to its final page and everything it listed is stored'. Called by scrape_and_sync
        only AFTER the walk's rows were committed. Never written for failed / uncertain walks or when the store does
        not hold at least every row the site listed, so the checkpoint can only lag behind the truth, never run ahead."""
        if not (rep.final_page_reached and rep.site_rows and rep.pages
                and rep.status in (ScanStatus.VERIFIED_STABLE, ScanStatus.INCREMENTAL_OK)):
            return
        known = len(self.known_for(d))
        if known < rep.site_rows:
            log.info("[RESUME] checkpoint not updated: %d known contract(s) < %d site row(s)", known, rep.site_rows)
            return
        size = int(ITEMS_PER_PAGE)
        newest = self.store.last_contract(d)
        self.store.set_meta(resume_checkpoint_key(d), json.dumps({
            "v": RESUME_CHECKPOINT_VERSION, "date": d.isoformat(), "page_size": size,
            "last_page": -(-rep.site_rows // size), "site_rows": rep.site_rows, "known_count": known,
            "last_contract": newest[0] if newest else None, "kind": rep.kind,
            "asof": rep.asof_end.isoformat() if rep.asof_end else None, "saved_at": utc_now().isoformat()}))
        log.debug("[RESUME] checkpoint saved (unused, resume inactive): last page %d, %d site row(s), %d known contract(s)",
                 -(-rep.site_rows // size), rep.site_rows, known)

    def fetch(self, expected_date: date | None) -> ScrapeResult:
        """One scrape attempt (overridable in tests)."""
        full = expected_date is not None and self._full_walk_day == expected_date
        if full:
            self._full_walk_tries += 1
            if self._full_walk_tries > FULL_WALK_MAX_ATTEMPTS:     # never let reconciliation block new trades
                log.warning("full reconciliation walk of %s failed %d times: back to incremental scraping; the "
                            "completeness check after the close reconciles the day", expected_date,
                            FULL_WALK_MAX_ATTEMPTS)
                self._full_walk_day, full = None, False
        planner = self._resume_plan if RESUME_SKIP_ENABLED and not full else None
        res = collect_new_rows(self.get_pager(), (lambda _d: set()) if full else self.known_for, expected_date,
                               self._previous_day_check, resume_planner=planner)
        if full:
            if res.report is not None and res.report.final_page_reached:
                self._full_walk_day = None
            known = self.known_for(expected_date)
            res.rows = [r for r in res.rows if r.get("contract_no") not in known]     # downstream sees new rows only
        return res

    def fetch_with_retry(self, expected_date: date | None) -> ScrapeResult | None:
        for attempt, wait in enumerate(CYCLE_BACKOFF_SECONDS, start=1):
            try:
                return self.fetch(expected_date)
            except Exception as e:
                log.warning("scrape attempt %d/%d failed: %s", attempt, len(CYCLE_BACKOFF_SECONDS), e)
                failed = getattr(e, "report", None)
                if failed is not None:                  # a structurally failed walk: logged, nothing stored
                    self._log_scan(failed, expected_date or npt_now().date())
                if attempt == 1 and self.pager is not None:
                    self.pager.invalidate()         # attempt 2: full page reload in the same Chrome
                else:
                    self.restart_browser(f"scrape attempt {attempt} failed: {e}")   # fresh Chrome
                interruptible_sleep(wait)
        log.error("scrape failed %d times; skipping this cycle", len(CYCLE_BACKOFF_SECONDS))
        return None

    # ---- one cycle ------------------------------------------------------
    def scrape_and_sync(self) -> int | None:
        """scrape -> local store -> market_snapshot / symbol_daily_prices.
        Returns the number of NEW trades stored, or None when the scrape failed."""
        started = npt_now()
        expected = None if self.force else started.date()
        self.recover_from_backup(started.date())        # no-op once done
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
        self._remember_rejected(res.rows, rows)
        banner_date = res.asof.date()
        by_date = assign_trade_dates(rows, expected, banner_date, invalid)    # contract number decides the date
        trade_date = max(by_date) if by_date else (expected or banner_date)
        self.trade_date = trade_date
        self.last_result = res
        inserted = 0
        last_ok = self.store.get_last_ok()
        stamp = res.loaded_at
        # Observation interval of the new trades: they appeared after the previous good scrape of this day (or the
        # open, on the first scrape) and no later than this scrape.
        loaded_day = res.loaded_at.astimezone(NPT).date()
        open_dt = at(loaded_day, MARKET_OPEN)
        since = open_dt
        prior_ok = None                                  # the previous good scrape OF THIS DAY (None = first one)
        if last_ok is not None and last_ok.astimezone(NPT).date() == loaded_day:
            since = max(last_ok.astimezone(NPT), open_dt)
            prior_ok = last_ok
        for d, day_rows in sorted(by_date.items()):
            newest = self.store.last_contract(d)
            if res.report is not None and newest:       # new contracts older than the newest stored one = late arrivals
                res.report.backfilled += sum(1 for r in day_rows if r.ord < int(newest[0]))
            if d == loaded_day and d >= NEW_SCHEDULE_FROM:
                inserted += self._insert_classified(d, stamp, day_rows, since, res.loaded_at, prior_ok)
            else:       # a day that is not on the session grid (older schedule / replay): session stays NULL, never guessed
                inserted += self.store.insert_trades(d, stamp, day_rows, seen_since=since)
            self.seen_for(d).update(r.contract_no for r in day_rows)
        if inserted:
            self.last_new_rows_at = time.monotonic()
        self.store.set_last_ok(res.loaded_at)
        if res.report is not None:
            bad = {k: n for k, n in invalid.items() if k not in ("stale_previous_day", "future_date")}
            if bad:
                res.report.warnings.append(f"rows failed validation and were not stored: {bad}")
                if res.report.status in (ScanStatus.VERIFIED_STABLE, ScanStatus.INCREMENTAL_OK):
                    res.report.status = ScanStatus.UNCERTAIN
            self.safe(lambda: self._save_resume_checkpoint(trade_date, res.report), "resume checkpoint")
            self._note_scan(res.report, trade_date)
        last = self._resume_point()
        if last:
            log.info("%slast stored contract %s (SN %s)",
                     "resume position restored; " if self._resume_pending else "", last[0], last[1])
        self._resume_pending = False
        self.last_state = classify_market_state(res.loaded_at, res.page_dates, banner_date, inserted,
                                                len(self.seen_for(trade_date)))
        self.safe(lambda: self._note_preopen_published(trade_date, res.loaded_at), "pre-open evidence")

        age = (res.loaded_at - res.asof).total_seconds()
        if is_market_open(res.loaded_at) and self.last_state != MarketState.PREVIOUS_DAY_DATA and age > STALE_BANNER_SECONDS:
            log.warning("page 'As of' time is %.0fs old", age)

        ev("SCRAPING", new=inserted, scraped=len(res.rows), pages=res.pages, state=self.last_state.value,
           asof=res.asof.strftime("%H:%M:%S"))
        log.info(
            "cycle %s | asof=%s scraped=%d new=%d invalid=%s pages=%d order=%s state=%s date=%s%s",
            res.loaded_at.strftime("%H:%M:%S"), res.asof.strftime("%Y-%m-%d %H:%M:%S"), len(res.rows), inserted,
            dict(invalid) or 0, res.pages, res.direction or "-", self.last_state.value, trade_date,
            f" | {res.note}" if res.note else "",
        )

        t_db = time.monotonic()
        self.backup_trades()                            # raw trades first, then the summaries derived from them
        self.safe(self.sync_daily, "market_snapshot sync")
        log.info("cycle %s timing | scrape=%.1fs db=%.1fs",
                 res.loaded_at.strftime("%H:%M:%S"), scrape_s, time.monotonic() - t_db)
        return inserted

    def _insert_classified(self, d: date, stamp: datetime, rows: list[TradeRow], since: datetime,
                           loaded_at: datetime, prior_ok: datetime | None) -> int:
        """Store the new trades of `d` with their session_type (see classify_session for the evidence rules). A
        trade of unknown session is stored as UNCLASSIFIED (never guessed); it stays part of the daily snapshot."""
        evidenced = self.store.get_meta(f"preopen_published:{d.isoformat()}") == "1"
        pre_max, cont_min = self.store.sequence_bounds(d)
        newest = self.store.last_contract(d)
        newest_ord = int(newest[0]) if newest else None
        groups: dict[str, list[TradeRow]] = {}
        for r in rows:
            groups.setdefault(classify_session(loaded_at, prior_ok, evidenced, r.ord, pre_max, cont_min, newest_ord),
                              []).append(r)
        inserted = 0
        for sess, grp in groups.items():
            inserted += self.store.insert_trades(d, stamp, grp, seen_since=since, session_type=sess)
        if groups.get(SESSION_UNCLASSIFIED):
            ev("SESSION_UNCLASSIFIED", level=logging.WARNING, stage="classification",
               session=SESSION_UNCLASSIFIED, trades=len(groups[SESSION_UNCLASSIFIED]),
               msg="first look at the floorsheet after the open without a pre-open snapshot: these trades may be "
                   "pre-open or early continuous. They are kept (daily snapshot) and stored as UNCLASSIFIED")
        elif inserted:
            log.info("stored %s", ", ".join(f"{len(g)} {k}" for k, g in groups.items()))
        return inserted

    def _insert_late(self, d: date, rows: list[TradeRow]) -> int:
        """Trades found by the post-close completeness check: their time is unknown. Sequence bracket only (a trade
        before a proven PRE_OPEN one / after a proven CONTINUOUS one); otherwise UNCLASSIFIED."""
        seen_since, stamp = at(d, MARKET_OPEN), npt_now()
        if d < NEW_SCHEDULE_FROM:
            return self.store.insert_trades(d, stamp, rows, seen_since=seen_since)
        pre_max, cont_min = self.store.sequence_bounds(d)
        groups: dict[str, list[TradeRow]] = {}
        for r in rows:
            sess = (SESSION_PRE_OPEN if pre_max is not None and r.ord <= pre_max else
                    SESSION_CONTINUOUS if cont_min is not None and r.ord >= cont_min else SESSION_UNCLASSIFIED)
            groups.setdefault(sess, []).append(r)
        return sum(self.store.insert_trades(d, stamp, g, seen_since=seen_since, session_type=k)
                   for k, g in groups.items())

    def _note_preopen_published(self, d: date, loaded_at: datetime) -> None:
        """Evidence that the pre-open data WAS published: a good scrape between PREOPEN_FETCH and the open found
        today's rows and they are stored as PRE_OPEN. Later new rows are then provably newer (classify_session)."""
        t = loaded_at.astimezone(NPT)
        key = f"preopen_published:{d.isoformat()}"
        if (t.date() == d and PREOPEN_FETCH <= t.time() < MARKET_OPEN and self.last_state != MarketState.PREVIOUS_DAY_DATA
                and self.store.session_counts(d).get(SESSION_PRE_OPEN, 0) > 0 and self.store.get_meta(key) != "1"):
            self.store.set_meta(key, "1")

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
            interruptible_sleep(wait)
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
        """Legacy previous-close seed before day d (market_snapshot row), used for symbols that have no
        symbol_daily_prices history yet. Cached per day."""
        if d not in self._prev_seed:
            self._prev_seed[d] = self.sink.previous_closes(d)
        return self._prev_seed[d]

    # ---- scan bookkeeping -----------------------------------------------
    def _log_scan(self, rep: ScanReport, d: date) -> None:
        """One log line per walk (WARNING when something needs attention) + the scan_log row."""
        log.log(logging.WARNING if (rep.warnings or rep.status == ScanStatus.FAILED) else logging.INFO, rep.summary())
        for w in rep.warnings:
            log.warning("scan warning: %s", w)
        for n in rep.notes:
            log.info("scan note: %s", n)
        self.safe(lambda: self.store.record_scan(d, rep), "scan log")

    def _set_confirmed(self, d: date, confirmed: bool) -> None:
        if self._day_confirmed.get(d) == confirmed:
            return
        self._day_confirmed[d] = confirmed
        self.store.set_meta(f"confirmed:{d.isoformat()}", "1" if confirmed else "0")

    def _note_scan(self, rep: ScanReport, d: date) -> None:
        """Log a walk and update the day's completeness verdict: a verified full walk confirms the day so far, an
        uncertain one withdraws it, an incremental one that stopped on stored rows leaves it as it is."""
        self._log_scan(rep, d)
        if rep.status == ScanStatus.VERIFIED_STABLE:
            self._set_confirmed(d, True)
        elif rep.status == ScanStatus.UNCERTAIN:
            self._set_confirmed(d, False)

    # ---- symbol_daily_prices / market_snapshot ----------------------------
    def _previous_for(self, d: date) -> dict[str, PrevClose]:
        """Reference price per symbol for trading date d. Source-of-truth hierarchy:
          1. the symbol's latest EARLIER row of symbol_daily_prices: its FINAL close, or - if that day was never
             finalized - its latest price, tagged 'daily_provisional' (days without a row of the symbol are skipped,
             so weekends, holidays and no-trade days never create a zero or an invented price);
          2. the legacy seed (old market_snapshot price), tagged 'fallback' - used for
             symbols with no history yet, e.g. the first days after this table was introduced;
          3. otherwise unavailable: pct_change stays NULL, it is never computed against zero.
        A provider-published official previous close is NOT read (no verified source, see the report); the engine's
        own finalized close stays authoritative. Today's open or first price is never a reference. Cached per day."""
        if d not in self._prev_daily:
            out: dict[str, PrevClose] = {}
            if self.sink.ensure_daily_prices():
                for s, p in self.sink.daily_previous_closes(d).items():
                    if usable_close(p.price) is not None:
                        out[s] = p
            for s, price in self._previous_close_seed(d).items():
                if s not in out and usable_close(price) is not None:
                    out[s] = PrevClose(usable_close(price), None, "fallback")
            self._prev_daily[d] = out
        return self._prev_daily[d]

    def _push_day(self, d: date, symbols: list[str], final: bool) -> int:
        """Publish the day rows of `symbols`. Returns how many symbols were held back as locally incomplete."""
        aggregates = self.store.daily_aggregates(d, symbols)
        short: list[str] = []
        backup = self.backup
        if backup is not None and self.sink.ensure_daily_prices():
            recorded = backup.recorded_trade_counts(d)
            short = [s for s, a in aggregates.items() if a["transactions"] < recorded.get(s, 0)]
            if short:
                log.warning("%d symbol(s) of %s have FEWER trades locally than already published (partial cache after "
                            "a restart): their published rows are left unchanged (%s)", len(short), d,
                            ", ".join(sorted(short)[:10]))
                aggregates = {s: a for s, a in aggregates.items() if s not in short}
        price_rows, snapshots = build_day_rows(d, aggregates, self._previous_for(d), final)
        if self.sink.ensure_daily_prices():
            self.sink.upsert_daily_prices(price_rows)   # idempotent + monotonic (see _DAILY_PRICE_TAIL)
        self.sink.upsert_snapshots(snapshots)           # idempotent; retried next cycle on failure
        self.store.mark_synced(d, symbols)
        log.info("market_snapshot: %d symbol(s) updated for %s%s", len(snapshots), d, " (final closes)" if final else "")
        return len(short)

    def sync_daily(self) -> None:
        """Push the day totals of every symbol that traded since the last sync. Totals are computed
        from ALL of the day's local trades, so the upsert is idempotent (quantity / amount are
        'added every time' without any risk of double counting)."""
        if self.sink is None:
            return
        for d in self.store.unsynced_dates():
            final = self.store.is_day_final(d)
            symbols = self.store.unsynced_symbols(d)
            if final:
                log.warning("%d symbol(s) of %s got trades AFTER the day was finalized: their closing prices are "
                            "corrected to the latest trade", len(symbols), d)
            self._push_day(d, symbols, final=final)

    def finalize_day(self, d: date) -> None:
        """End of the session: the last traded price of every symbol becomes its closing price - but only for a day
        whose completeness was confirmed (a verified full scan, or two agreeing ones). Otherwise the closes stay
        provisional: they are still used as the next reference (tagged 'daily_provisional'), never presented as final."""
        if self.sink is None or self.force or self.store.is_day_final(d):
            return
        confirmed = self._day_confirmed.get(d)
        if confirmed is None:
            confirmed = self.store.get_meta(f"confirmed:{d.isoformat()}") == "1"
        if not confirmed:
            log.error("daily closing prices for %s stay PROVISIONAL: completeness of the day's trades is unresolved", d)
            return
        if self._push_day(d, self.store.all_symbols(d), final=True):
            return                      # some symbols are incomplete locally: the day is not marked final
        self.store.set_meta(f"final:{d.isoformat()}", "1")
        log.info("daily closing prices FINAL for %s", d)

    def finalize_pending_days(self, include_today: bool = True) -> None:
        now = npt_now()
        for d in self.store.dates_with_trades():
            if d < NEW_SCHEDULE_FROM or d > now.date() or (d == now.date() and now < at(d, MARKET_CLOSE)):
                continue
            if d == now.date() and not include_today:
                continue            # today is finalized only by finish(), after its own checks
            self.finalize_day(d)

    # ---- main loop ------------------------------------------------------
    def settle_old_days(self) -> None:
        """Startup recovery: push anything left over from earlier runs (crash, Postgres outage, late GitHub start).
        The SQLite snapshot is already restored; pending daily rows are synchronized BEFORE live processing continues."""
        set_log_context(stage="recovery")
        ev("RECOVERY_STARTED", msg="startup recovery: pending PostgreSQL sync, daily price finalization")
        self.safe(self.sync_daily, "market_snapshot sync")
        self.safe(lambda: self.finalize_pending_days(include_today=False), "daily price finalization")
        ev("RECOVERY_COMPLETED", msg="startup recovery finished")

    def verify_day(self) -> None:
        """Completeness check after the close: re-read the WHOLE floorsheet (up to FINAL_VERIFY_ATTEMPTS times) and
        compare with the local store. Missing trades are logged as a WARNING and stored; the daily
        price is then rebuilt from them. The day is CONFIRMED when a full walk is verified_stable, or when two
        consecutive full walks with a stable As-of list exactly the same contracts (the provider has no snapshot id,
        so reproducibility is the strongest evidence available). Otherwise the day stays unresolved and is reported."""
        d = self.trade_date
        if d is None or d != npt_now().date():
            return
        confirmed, previous_set, last = False, None, None
        for attempt in range(1, FINAL_VERIFY_ATTEMPTS + 1):
            try:
                res = collect_new_rows(self.get_pager(), lambda _d: set(), d)   # empty "seen" = full walk
            except Exception as e:
                log.warning("completeness check attempt %d/%d failed: %s", attempt, FINAL_VERIFY_ATTEMPTS, e)
                failed = getattr(e, "report", None)
                if failed is not None:
                    self._log_scan(failed, d)
                self.restart_browser()
                continue
            if not res.rows:
                log.error("COMPLETENESS CHECK COULD NOT RUN for %s%s", d, f" ({res.note})" if res.note else "")
                return
            rep = last = res.report
            site = self._reconcile_with_site(d, res)
            if site is None:
                return
            self._log_scan(rep, d)
            if rep.status == ScanStatus.VERIFIED_STABLE:
                confirmed = True
            elif rep.status == ScanStatus.UNCERTAIN and not rep.asof_changed:
                if previous_set is not None and previous_set == site:
                    log.info("completeness confirmed by agreement: two consecutive full scans with a stable As-of "
                             "list the same %d contracts", len(site))
                    confirmed = True
                previous_set = site
            else:
                previous_set = None
            if confirmed:
                break
        self._set_confirmed(d, confirmed)
        if not confirmed:
            reasons = "; ".join([*last.warnings, *last.notes]) if last else "no full scan could be completed"
            log.error("UNRESOLVED COMPLETENESS WARNING %s: the day could not be confirmed complete (%s). Trades may "
                      "be missing; closing prices stay provisional.", d, reasons)

    def _reconcile_with_site(self, d: date, res: ScrapeResult) -> frozenset[str] | None:
        """Compare one full walk with the store, store what is missing. -> the contract set of the site, or None."""
        dropped: Counter = Counter()
        site = assign_trade_dates(clean_rows(res.rows, dropped), d, d, dropped).get(d, [])
        if dropped:
            log.warning("completeness check ignored rows that are not %s trades: %s", d, dict(dropped))
        if not site:
            log.error("COMPLETENESS CHECK COULD NOT RUN for %s (no %s trades on the page)", d, d)
            return None
        seen = self.seen_for(d)
        stored_before = len(seen)
        missing = [r for r in site if r.contract_no not in seen]
        site_total = len(site)
        site_max_sn = max(r.sn for r in site)
        site_last = max(site, key=lambda r: r.ord).contract_no
        if missing:
            self._insert_late(d, missing)       # time unknown: whole day; session by sequence bracket or UNCLASSIFIED
            seen.update(r.contract_no for r in missing)
            res.report.backfilled = len(missing)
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
        return frozenset(r.contract_no for r in site)

    def catch_up(self) -> bool:
        """Started after the close of a trading day: one full scrape stores every trade of the day."""
        if self.scrape_and_sync() is None:
            log.error("catch-up scrape failed; today's trades were NOT stored")
            return False
        elif self.last_state == MarketState.PREVIOUS_DAY_DATA:
            log.info("floorsheet has no trades dated %s: not a trading day", npt_now().date())
        return True

    def finish(self, verify: bool = True, scraped: bool = True) -> bool:
        """Finalize the day. Returns True when the scrape and completeness check succeeded and everything was
        synchronized; only then does the caller mark the daily cycle as done - otherwise a rerun / the next start retries."""
        set_log_context(stage="finalization")
        today = npt_now().date()
        if verify and not self.force:
            if self.seen_for(today):
                self._set_confirmed(today, False)    # an earlier scan's verdict does not count: this check decides
            self.safe(self.verify_day, "completeness check")
        if not self.force and self.seen_for(today):
            complete = scraped and bool(self._day_confirmed.get(today))
        else:   # nothing stored today (or --force): a good scrape, or a confirmed no-trading day, is required
            complete = scraped and (self.last_state is not None or self.day_status == DayStatus.NO_TRADING)
        if not complete:
            log.error("day %s NOT complete (scrape or completeness check failed): not marked done", today)
        ev("DATABASE_SYNC_STARTED", msg="daily snapshot / prices")
        backed_up = self.backup_trades()            # includes trades the completeness check just added
        self.safe(self.sync_daily, "market_snapshot sync")
        self.safe(self.finalize_pending_days, "daily price finalization")
        try:
            pending_daily = self.sink is not None and not self.force and bool(self.store.unsynced_dates())
        except Exception:
            pending_daily = True
        synced = not pending_daily and backed_up
        ok = synced and complete
        ev("DATABASE_SYNC_COMPLETED" if synced else "DATABASE_SYNC_INCOMPLETE",
           level=logging.INFO if synced else logging.ERROR,
           msg="all trades and daily rows are in PostgreSQL" if synced else
           "pending synchronization is kept in SQLite and is retried by the next run")
        self.browser.close()
        self.pager = None
        self._purge(npt_now().date())
        self.safe(lambda: self.store.checkpoint("end of session"), "WAL checkpoint")
        self.last_cycle_ok = ok
        return ok

    def _mark_cycle_done(self, today: date, ok: bool, value: str = "1") -> None:
        """Duplicate-cycle guard: remembered in memory (persistent mode) and in SQLite meta (restart / CI cache).
        Never set for --force / --once runs, nor when synchronization is incomplete (a rerun must retry it)."""
        if self.force or not ok:
            return
        self._done_dates.add(today)
        self.safe(lambda: self.store.set_meta(f"cycle_done:{today.isoformat()}", value), "cycle-done marker")
        self.backup_trades()                        # mirror the marker

    def _retry_backup_until(self, wake: datetime) -> None:
        """A backup still pending after the session must not wait for tomorrow: the instance may be replaced."""
        while self._backup_pending and npt_now() < wake:
            interruptible_sleep(min(BACKUP_RETRY_SECONDS, max(1.0, (wake - npt_now()).total_seconds())))
            self.safe(lambda: self.recover_from_backup(npt_now().date()), "backup recovery")
            if self.backup_trades():
                self.safe(self.sync_daily, "market_snapshot sync")
            self.release_resources("backup retry")

    @staticmethod
    def _sleep_until(deadline: datetime) -> None:
        """Interruptible, no busy loop: wakes at least every SLEEP_CHUNK_SECONDS (signals, clock changes)."""
        while True:
            remaining = (deadline - npt_now()).total_seconds()
            if remaining <= 0:
                return
            interruptible_sleep(min(remaining, SLEEP_CHUNK_SECONDS))

    # ---- market-day detection ------------------------------------------
    def _set_day_status(self, status: DayStatus, why: str) -> None:
        if status != self.day_status:
            log.info("market day: %s -> %s (%s)", self.day_status.value, status.value, why)
            self.day_status = status

    def _note(self, msg: str) -> None:
        """Evidence behind the trading / no-trading verdict (printed with NO_TRADING_CONFIRMED)."""
        self._evidence.append(f"{npt_now():%H:%M:%S} {msg}")
        del self._evidence[:-40]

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
            self._note(f"market-day check failed ({e.__class__.__name__}) - unknown, not a holiday")
            if self.pager is not None:
                if self._probe_failures == 1:
                    self.pager.invalidate()
                else:
                    self.restart_browser(f"market-day check failed: {e}")
            return Probe.FAILED
        self._probe_failures = 0
        result = classify_probe(today, rows)
        self._note(f"market-day check read the page ({len(rows)} row(s) on page 1): {result.value}")
        return result

    def confirm_market_day(self, today: date) -> bool:
        """Market-day check at the 11:00 open when the pre-open phase did not already confirm the day (or at once on a
        later start). True = run the regular engine, False = confirmed no trading data today (stop).
        Distinguished (and logged with its evidence): confirmed trading day | confirmed no-trading day | failed check
        (network / website: unknown) | pre-open data delayed (not a holiday) | session not started | quiet session.
          - contract dated today found                      -> CONFIRMED
          - nothing found / failed on every try, but today's contracts are already in the local store -> CONFIRMED
          - last check read the page and found no contract dated today:
              * before NO_TRADE_DECISION (11:05): too early to say - the first trades of the day can take a little
                while to appear on the floorsheet -> True, the regular engine runs and its own rule decides;
              * later (a late start) -> NO_TRADING (False)
          - last check FAILED -> unverifiable: NOT declared a no-trading day; True, the regular engine runs and the
            11:05 rule (no_trading_today) decides from its own scrapes."""
        res = Probe.FAILED
        for wait in (0, *CONFIRM_RETRY_WAITS_SECONDS):
            if wait:
                interruptible_sleep(wait)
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

    # ---- pre-open (10:52) ------------------------------------------------
    def retrieve_preopen(self, today: date) -> str:
        """Fetch the pre-open transactions (published around PREOPEN_FETCH) and store them as PRE_OPEN.
        Returns 'stored' | 'delayed' | 'failed'. NEVER raises for a missing / delayed / failed fetch and never ends
        the day: a failed request is 'unknown' (not a holiday), a delayed publication is retried every
        PREOPEN_RETRY_SECONDS until PREOPEN_DEADLINE (11:00), and the continuous session starts at 11:00 regardless."""
        set_log_context(stage="preopen", session=SESSION_PRE_OPEN)
        deadline = at(today, PREOPEN_DEADLINE)
        outcome, attempts = "delayed", 0
        while attempts < PREOPEN_MAX_ATTEMPTS and npt_now() < deadline:
            attempts += 1
            ev("PREOPEN_DATA_CHECK", attempt=attempts, msg=f"deadline {deadline:%H:%M:%S}")
            try:
                inserted = self.scrape_and_sync()
            except Exception as exc:
                log.exception("pre-open scrape raised")
                inserted, outcome = None, "failed"
                self._note(f"pre-open check {attempts}: {exc.__class__.__name__}")
            if inserted is None:
                outcome = "failed"
                self._note(f"pre-open check {attempts}: scrape failed (network / website) - unknown, not a holiday")
                if attempts == 1 or attempts % PREOPEN_LOG_EVERY == 0:
                    ev("PREOPEN_DATA_DELAYED", level=logging.WARNING, attempt=attempts,
                       msg="scrape failed: availability unknown (not treated as a holiday); retrying")
            elif self.last_state != MarketState.PREVIOUS_DAY_DATA and self.seen_for(today):
                counts = self.store.session_counts(today)
                pre = self.store.preopen_summary(today)
                ev("PREOPEN_DATA_AVAILABLE", attempt=attempts, new=inserted, msg="pre-open transactions are on the floorsheet")
                if pre["trades"] > 0:
                    self._set_day_status(DayStatus.CONFIRMED, f"pre-open data published: {pre['trades']} trade(s) dated {today}")
                    self._note(f"pre-open data found at check {attempts}: {pre['trades']} trade(s)")
                    ev("PREOPEN_DATA_STORED", trades=pre["trades"], symbols=pre["symbols"],
                       first_contract=pre["first_contract"], last_contract=pre["last_contract"],
                       by_session=counts, msg="stored as PRE_OPEN")
                    return "stored"
                # today's rows exist but none was stored as PRE_OPEN (e.g. a replay / the page already holds rows
                # read after the open): not a pre-open retrieval; carry on
                outcome = "delayed"
            else:
                outcome = "delayed"
                self._set_day_status(DayStatus.PREOPEN_PENDING, "no contract dated today on the floorsheet yet")
                self._note(f"pre-open check {attempts}: nothing dated {today} yet (publication delayed or no session)")
                if attempts == 1 or attempts % PREOPEN_LOG_EVERY == 0:
                    ev("PREOPEN_DATA_DELAYED", attempt=attempts,
                       msg="not published yet; retrying (a delay is NOT a holiday)")
            # keep the last check a couple of seconds BEFORE the deadline: a scrape read at/after 11:00 is not pre-open
            wait = min(PREOPEN_RETRY_SECONDS, (deadline - npt_now()).total_seconds() - 2)
            if wait <= 0:
                break
            interruptible_sleep(wait)
        ev("PREOPEN_DATA_DELAYED", level=logging.WARNING, attempt=attempts, outcome=outcome,
           msg=f"no pre-open data stored by {deadline:%H:%M}; continuous trading starts at {MARKET_OPEN:%H:%M} anyway. "
               "Rows first seen after the open without evidence are classified UNCLASSIFIED, never guessed")
        return outcome

    def _preopen_phase(self, today: date) -> None:
        """Start before 11:00: wait (resources already open) -> 10:52 fetch -> idle until the open."""
        fetch_dt, open_dt = at(today, PREOPEN_FETCH), at(today, MARKET_OPEN)
        if npt_now() < fetch_dt:
            set_log_context(stage="waiting")
            ev("WAITING_FOR_PREOPEN_DATA", msg=f"idle until {PREOPEN_FETCH:%H:%M}; Chrome starts "
                                               f"{START_BROWSER_BEFORE_OPEN_SECONDS}s earlier")
            self._sleep_until(fetch_dt - timedelta(seconds=START_BROWSER_BEFORE_OPEN_SECONDS))
            try:
                self.browser.get()                  # have Chrome ready; a failure here is retried by the scrape itself
            except Exception as exc:
                ev("BROWSER_START_FAILED", level=logging.WARNING, error=exc, msg="will be retried by the scrape")
            self._sleep_until(fetch_dt)
        outcome = self.retrieve_preopen(today)
        final_at = open_dt - timedelta(seconds=PREOPEN_FINAL_CHECK_SECONDS)
        if outcome == "stored" and npt_now() < final_at:
            set_log_context(stage="idle")
            self._sleep_until(final_at)
            ev("PREOPEN_DATA_CHECK", attempt="final", msg="last pre-open look before the open (late additions stay PRE_OPEN)")
            self.safe(lambda: self.scrape_and_sync(), "final pre-open scrape")
        if npt_now() < open_dt:
            set_log_context(stage="idle")
            ev("WAITING_FOR_CONTINUOUS_SESSION", msg=f"continuous trading starts at {MARKET_OPEN:%H:%M}")
            self._sleep_until(open_dt)

    # ---- one daily cycle -------------------------------------------------
    def run_session(self, once: bool = False) -> None:
        """One daily cycle, from ANY start time (the NEPSE timetable, never the start time, defines the sessions):

          before 10:52   sleep with nothing open -> open resources 90s ahead -> startup recovery -> 10:52 pre-open
                         fetch (stored PRE_OPEN) -> idle -> 11:00
          10:52-11:00    startup recovery -> immediate pre-open fetch (already stored rows are never duplicated) -> 11:00
          11:00-15:05    startup recovery -> market-day check -> regular loop
          after 15:05    catch-up scrape + completeness check + finalization
        Then: finalize, synchronize, mark the cycle done, (the caller releases the resources)."""
        today = npt_now().date()
        self.last_cycle_ok = True
        self.day_status = DayStatus.UNKNOWN             # market-day detection starts fresh every session
        self._evidence = []
        set_log_context(date=today, stage="startup", session="-")
        now = npt_now()
        track = not (self.force or once)                # --force / --once never mark a cycle as done
        ev("CURRENT_TIME_CHECK", phase=schedule_phase(now).value,
           msg=f"Nepal time {now:%H:%M:%S}; pre-open fetch {PREOPEN_FETCH:%H:%M}, continuous "
               f"{MARKET_OPEN:%H:%M}-{MARKET_CLOSE:%H:%M}, finalization until {CLOSE_AT_HOUR:02d}:{CLOSE_AT_MINUTE:02d}")
        if track and today in self._done_dates:
            ev("CYCLE_ALREADY_DONE", msg=f"today's cycle ({today}) was finalized by this process; nothing to repeat")
            return
        fetch_dt, open_dt = at(today, PREOPEN_FETCH), at(today, MARKET_OPEN)
        close_dt = at(today, dtime(CLOSE_AT_HOUR, CLOSE_AT_MINUTE))

        # Scenario A: far too early. Nothing is opened: no SQLite, no PostgreSQL, no Chrome.
        resources_at = fetch_dt - timedelta(seconds=RESOURCE_LEAD_SECONDS)
        if not self.force and now < resources_at:
            set_log_context(stage="waiting")
            ev("WAITING_FOR_PREOPEN_DATA", msg=f"{(resources_at - now).total_seconds() / 60:.0f} min until resources open "
                                               f"({resources_at:%H:%M:%S}); nothing is held meanwhile")
            self._sleep_until(resources_at)
            set_log_context(stage="startup")

        self._purge(today)
        self.recover_from_backup(today)                 # before the cycle_done check and before any scraping
        if track and self.store.get_meta(f"cycle_done:{today.isoformat()}"):
            self._done_dates.add(today)
            ev("CYCLE_ALREADY_DONE", msg=f"cycle_done marker found for {today}; nothing to repeat")
            return
        self.settle_old_days()

        last = self._resume_point()
        if last:
            log.info("local store: %d trade(s) for today, newest contract %s (SN %s)",
                     len(self.seen_for(today)), last[0], last[1])

        if not self.force:
            if npt_now() >= close_dt:
                ev("FINALIZING_SESSION", stage="finalization",
                   msg="market closed for today: catch-up scrape of the full floorsheet, completeness check, finalization")
                scraped = self.catch_up()       # a full walk when the store is empty, else it stops on stored rows
                if not scraped and self.seen_for(today):
                    self._set_confirmed(today, False)
                ok = self.finish(scraped=scraped, verify=not self._day_confirmed.get(today)
                                 and self.last_state != MarketState.PREVIOUS_DAY_DATA and bool(self.seen_for(today)))
                self._mark_cycle_done(today, ok) if track else None
                return
            if npt_now() < open_dt:
                self._preopen_phase(today)      # Scenarios A-B: wait for / fetch the pre-open data, then wait for 11:00
            if self.day_status != DayStatus.CONFIRMED and not self.confirm_market_day(today):
                ev("NO_TRADING_CONFIRMED", stage="market_day", level=logging.WARNING,
                   msg="no contract dated today on the floorsheet; evidence: " + " | ".join(self._evidence[-8:])
                       + f" - scraping stopped for {today}, next detection tomorrow {PREOPEN_FETCH:%H:%M} NPT")
                ok = self.finish(verify=False)
                self._mark_cycle_done(today, ok, "no_trading") if track else None
                return

        set_log_context(stage="continuous", session=SESSION_CONTINUOUS)
        ev("CONTINUOUS_SESSION_STARTED", force=self.force, db=self.sink is not None,
           msg="floorsheet engine running")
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
            self.backup_trades()                        # retry anything a failed cycle left pending
            self.safe(self.store.maybe_snapshot, "local cache snapshot")
            if self.no_trading_today():
                self._set_day_status(DayStatus.NO_TRADING, f"no trades dated {today} after {NO_TRADE_DECISION.strftime('%H:%M')}")
                ev("NO_TRADING_CONFIRMED", stage="market_day", level=logging.WARNING,
                   msg=f"floorsheet has no trades dated {today} after {NO_TRADE_DECISION:%H:%M} NPT: not a trading day; "
                       "evidence: " + " | ".join(self._evidence[-8:]))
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
                interruptible_sleep(pause)

        ev("FINALIZING_SESSION", stage="finalization", msg="session over; finalizing")
        ok = self.finish()
        if track:
            self._mark_cycle_done(today, ok, "no_trading" if self.day_status == DayStatus.NO_TRADING else "1")

    def _started_too_early(self, max_wait_minutes: float | None) -> bool:
        """OPTIONAL github-mode guard (off unless --max-wait-minutes / FLOORSHEET_MAX_WAIT_MINUTES is given): more than
        `max_wait_minutes` before the first slot (the 10:52 pre-open fetch) -> do not idle. A manual dispatch at
        night used to sleep until the open and was killed by the job timeout. Negative / None disables the guard."""
        if max_wait_minutes is None or max_wait_minutes < 0:
            return False
        now = npt_now()
        first = at(now.date(), PREOPEN_FETCH)
        lead = (first - now).total_seconds() / 60
        if lead <= max_wait_minutes:
            return False
        earliest = first - timedelta(minutes=max_wait_minutes)
        msg = (f"started {now:%H:%M:%S} NPT ({to_utc(now):%H:%M:%S} UTC), {lead:.0f} min before the first slot "
               f"(pre-open fetch {PREOPEN_FETCH:%H:%M} NPT, limit {max_wait_minutes:g} min). Exiting WITHOUT waiting so "
               f"the job timeout is not consumed. The scheduled run starts at 10:00 NPT; start a manual run from "
               f"{earliest:%H:%M} NPT, or pass --max-wait-minutes -1 to wait anyway.")
        log.warning(msg)
        if os.environ.get("GITHUB_ACTIONS") == "true":
            print(f"::warning title=Floorsheet engine did not wait::{msg}", flush=True)
        return True

    def run(self, once: bool = False, single_day: bool = False,
            max_wait_minutes: float | None = MAX_WAIT_BEFORE_FIRST_SLOT_MINUTES) -> None:
        """persistent mode (default): one daily cycle after the other, sleeping through the nights with every resource
        released. github mode (single_day): today's cycle only, finalize, release, exit."""
        ev("ENGINE_STARTED", stage="startup",
           msg=f"mode={'github' if single_day else 'persistent'} once={once} force={self.force}")
        try:
            if single_day and not once and not self.force and self._started_too_early(max_wait_minutes):
                return
            while True:
                failed = False
                try:
                    self.run_session(once)
                except KeyboardInterrupt:
                    raise
                except Exception:
                    log.exception("daily cycle failed; resources are released and reopened on the retry")
                    if once or single_day or self.force:
                        raise
                    failed = True
                finally:
                    self.release_resources("end of daily cycle")
                if once or single_day or self.force:
                    return
                now = npt_now()
                if failed and now < at(now.date(), dtime(CLOSE_AT_HOUR, CLOSE_AT_MINUTE)):
                    interruptible_sleep(60)             # same day: retry the cycle (it resumes from SQLite state)
                    continue
                nxt = next_session_start(now)
                set_log_context(stage="sleeping", session="-", date=nxt.date())
                ev("SLEEPING_UNTIL_NEXT_DAY", msg=f"next cycle {nxt:%a %Y-%m-%d} (first slot {PREOPEN_FETCH:%H:%M}); "
                                                  "resources are opened 90s before it")
                wake = nxt - timedelta(seconds=RESOURCE_LEAD_SECONDS)
                self._retry_backup_until(wake)
                self._sleep_until(wake)
        finally:
            ev("ENGINE_SHUTDOWN", stage="shutdown", msg="engine loop ended")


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
        _STOP_EVENT.set()                   # wakes every interruptible sleep
        raise KeyboardInterrupt(f"signal {signum}")
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, handler)
        except (ValueError, OSError):       # not the main thread / unsupported platform
            pass


class ProcessLock:
    """Exclusive, non-blocking lock on <local db>.lock: two engines must never modify the same SQLite file. The OS drops
    the lock when the process dies, so a crash never leaves a stale lock. (POSIX fcntl; elsewhere it only warns.)"""

    def __init__(self, db_path: Path | str):
        self.path = Path(str(db_path) + ".lock")
        self._fh = None

    def acquire(self) -> bool:
        try:
            import fcntl
        except ImportError:
            log.warning("single-instance lock unavailable on this platform: make sure only one engine uses %s", self.path)
            return True
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fh = open(self.path, "a+")
        try:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            fh.close()
            return False
        fh.seek(0)
        fh.truncate()
        fh.write(f"{os.getpid()}\n")
        fh.flush()
        self._fh = fh
        return True

    def release(self) -> None:
        if self._fh is not None:
            try:
                self._fh.close()            # closing the descriptor releases the flock
            finally:
                self._fh = None


def main() -> int:
    global RESUME_SKIP_ENABLED
    parser = argparse.ArgumentParser(description="NEPSE live floorsheet engine")
    parser.add_argument("--no-db", action="store_true", help="do not touch PostgreSQL (scrape + local store only)")
    parser.add_argument("--force", action="store_true", help="ignore trading-day / market-hours gating (testing)")
    parser.add_argument("--once", action="store_true", help="run a single cycle and finish")
    parser.add_argument("--local-db", default=str(LOCAL_DB_PATH), help="path of the local SQLite file")
    parser.add_argument("--timeframes", default=None, help=argparse.SUPPRESS)   # deprecated no-op: kept so existing launch commands do not break
    parser.add_argument("--single-day", action="store_true",
                        help="run today's cycle only, then exit (same as --mode github)")
    parser.add_argument("--mode", choices=("auto", "persistent", "github"),
                        default=os.environ.get("FLOORSHEET_MODE", "auto"),
                        help="persistent = daily loop for a VPS / container (sleeps through the nights with every "
                             "resource released); github = today's cycle, finalize, release, exit (CI runners do not "
                             "live overnight); auto (default) = github when GITHUB_ACTIONS=true, else persistent")
    parser.add_argument("--max-wait-minutes", type=float, default=MAX_WAIT_BEFORE_FIRST_SLOT_MINUTES,
                        help="OPTIONAL github-mode guard: exit at once when started more than this many minutes before "
                             "the first slot (10:52 NPT pre-open fetch), to protect the CI job timeout. Default: off - "
                             "the engine waits however early it starts")
    parser.add_argument("--probe-provider", action="store_true",
                        help="only record the floorsheet page's real network requests (XHR / fetch) and the shape of "
                             "their answers into _debug/provider_probe.json, then exit (no database is touched)")
    parser.add_argument("--verify-snapshot", action="store_true",
                        help="only run integrity_check on the CI cache snapshot (exit 0 = clean single file) and exit")
    parser.add_argument("--no-resume-skip", action="store_true",
                        help="no effect: smart resume is currently inactive")
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args()
    if args.no_resume_skip:
        RESUME_SKIP_ENABLED = False

    setup_logging(args.log_level)
    os.environ.setdefault("PGCONNECT_TIMEOUT", "10")      # an unreachable PostgreSQL must not stall the scraper
    if args.timeframes is not None:
        log.warning("--timeframes is ignored: candle generation was removed from this scraper")
    if args.verify_snapshot:
        snap = default_snapshot_path(args.local_db)
        ok, detail = verify_sqlite_file(snap, full=True)
        stray = [f.name for f in sqlite_sidecars(snap) if f.exists()]
        log.info("snapshot %s: integrity_check=%s sidecars=%s", snap, detail, stray or "none")
        return 0 if ok and not stray else 1
    if args.probe_provider:
        probe_provider()
        return 0
    github = args.single_day or args.mode == "github" or (
        args.mode == "auto" and os.environ.get("GITHUB_ACTIONS") == "true")
    log_run_context()
    install_signal_handlers()
    lock = ProcessLock(args.local_db)
    if not lock.acquire():
        log.error("another floorsheet engine already holds %s: refusing to start a second one on the same local "
                  "database", lock.path)
        return 3
    # Nothing is opened here: the SQLite store, PostgreSQL and Chrome are created on first use and released after
    # every daily cycle, so an early start (or the nightly sleep) holds no connection.
    engine = Engine(None, None, force=args.force, store_factory=lambda: LocalStore(args.local_db),
                    sink_factory=None if args.no_db else PgSink)
    rc = 0
    try:
        # A local database that survived a process restart may hold trades not yet backed up: send them now rather
        # than at 10:50 tomorrow. (A fresh container has no file, so nothing is opened.)
        if not args.no_db and Path(args.local_db).exists():
            engine.safe(lambda: engine.recover_from_backup(npt_now().date()), "startup recovery")
            engine.backup_trades()
            engine.release_resources("startup backup")
        engine.run(once=args.once, single_day=github, max_wait_minutes=args.max_wait_minutes)
        if (github or args.once) and not engine.last_cycle_ok:
            rc = 1
    except KeyboardInterrupt:
        if github:
            rc = 1                          # a cancelled / killed CI run did not finish its day
        ev("ENGINE_SHUTDOWN", stage="shutdown", level=logging.WARNING,
           msg="stopped by user / signal: closing the local store first, then PostgreSQL and the browser")
    finally:
        engine.release_resources("shutdown")    # idempotent: store (WAL checkpoint + snapshot) -> PostgreSQL -> browser
        lock.release()
    return rc


if __name__ == "__main__":
    sys.exit(main())