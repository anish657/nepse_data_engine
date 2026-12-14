"""
Signal_calculator.py
====================

All-in-one NEPSE technical indicator engine (single file):

  Part 1 - calculation : fetch candles from ``market_candles`` and compute
                         RSI, MACD, EMA, Bollinger Bands, volume SMA, RVOL.
  Part 2 - persistence : keep ONE latest row per (stock_symbol, timeframe) in
                         ``technical_indicators`` via an atomic UPSERT.
  Part 3 - session     : ONE controlled daily session in Asia/Kathmandu time,
                         modelled on floorsheet_scrapper.py (own clock-driven loop,
                         restart-safe, data-driven market-day detection).

Database access reuses the existing ``common.db`` module (engine, SessionLocal,
check_database_connection, close_database_connection). No second engine, no
credentials in this file.

Layout
------
  1. Calculation config        6. Retry helpers + repository (UPSERT)
  2. Database retrieval        7. Incremental processing
  3. Data preparation          8. Session engine (schedule, ledger, lifecycle)
  4. Pure calculations         9. Diagnostics + CLI
     (+ self-tests)           10. Built-in tests   11. SQL reference
  5. Session configuration + calendar

Run
---
    python Signal_calculator.py --self-test          # maths checks, DB not touched
    python Signal_calculator.py --test               # full suite (TEST_DATABASE_URL enables PostgreSQL tests)
    python Signal_calculator.py --verify-schema
    python Signal_calculator.py --list-symbols
    python Signal_calculator.py --calc --symbol NABIL --timeframe 1h --tail 5   # print only
    python Signal_calculator.py --diagnose           # timestamps, alignment, constraint
    python Signal_calculator.py --quality-check      # read-only OHLCV validation
    python Signal_calculator.py --once [--timeframe 15m] [--force] [--as-of 2026-11-26T12:00]
    python Signal_calculator.py --once --force --recompute   # rebuild all latest rows
    python Signal_calculator.py --run --single-day   # today's session only, then exit (GitHub Actions)
    python Signal_calculator.py --run                # session after session, sleeps overnight (local service)
    python Signal_calculator.py --run --single-day --simulate-clock 2026-11-26T10:20   # replay a day (use a TEST database)
    python Signal_calculator.py --print-sql          # validation queries and indexes

Requirements (pip install ...)
------------------------------
pandas>=2.0, numpy>=1.24, SQLAlchemy>=2.0,<3, psycopg2-binary>=2.9, tzdata (Windows).
APScheduler is NO LONGER used (the session engine is the only scheduler).

Daily session (all times Asia/Kathmandu; every slot is idempotent and recorded in a stage ledger)
-------------------------------------------------------------------------------------------------
There is NO pre-market / pre-session calculation. The intraday candle grid starts at 11:00, so nothing is calculated
before the first candle (11:00-11:15) has completed; the old 10:45-11:00 candle is NOT scheduled. Every calculation
slot runs at its candle's END (+SIGNAL_SETTLE_SECONDS, 20 s) and refuses to run earlier.

| NPT   | Stage      | What happens |
|-------|------------|--------------|
| 10:25 | init       | wake: DB health check, schema check, daily-alias resolution, UPSERT strategy (health only, no calculation) |
| 11:15 ... 15:00 | tick 15m | every 15 minutes: 11:15 -> 11:00-11:15 ... 15:00 -> 14:45-15:00 (16 ticks in total) |
| 11:20 | confirm    | market-day decision (11:20:30, after the first candle was written): a candle dated today must exist, else "no trading data today" -> exit |
| 12:00 13:00 14:00 15:00 | tick 1h | candles 11:00-12:00, 12:00-13:00, 13:00-14:00, 14:00-15:00 (4 ticks), run CONCURRENTLY with the 15m tick of the same boundary |
| 15:05 | daily      | the COMPLETED daily candle of today; only when validated (READY), else retried; never before 15:00 |
| 15:08 | wrapup     | leftovers + corrected candles, verify completeness; daily is NOT calculated here unless validated |
| 15:35 | idle       | loop mode: log idle, sleep until next 10:25. --single-day: exits right after wrap-up instead |

Concurrency and locking (thread level; the PostgreSQL advisory lock below still protects the process level)
------------------------------------------------------------------------------------------------------------
At the shared boundaries 12:00 / 13:00 / 14:00 / 15:00 the 15m tick and the 1h tick are due together. They run
CONCURRENTLY, one worker thread per timeframe (``SignalSession._run_concurrently``), each with its own readiness wait
(SIGNAL_READY_TIMEOUT), its own processing cycle, its own SQLAlchemy sessions (one ``SessionLocal()`` per batch,
closed in a ``with``/``finally``; a Session is NEVER shared between threads) and its own failure / retry bookkeeping.
Everything else (init, confirm, daily, wrap-up) is a scheduler barrier and runs alone.

| Level | Mechanism | Protects |
|-------|-----------|----------|
| process | PostgreSQL SESSION advisory lock (``ProcessLock``), held for the whole session; ``--no-lock`` disables it | two calculator processes running at once |
| scheduler | ``SessionState._lock`` (ledger), ``_sched_lock`` + in-flight set (a slot never runs twice), ``_day_lock``, ``SessionStats._lock``, ``ProcessLock._guard`` (one heartbeat connection) | slot scheduling, ledger writes, statistics, the lock connection |
| worker | per-LOGICAL-timeframe lock in ``run_cycle`` (``1day`` / ``1d`` share one) | two cycles of the SAME timeframe overlapping; 15m and 1h do NOT block each other |
| database | one transaction per batch, atomic ``INSERT .. ON CONFLICT DO UPDATE`` guarded against older data, UNIQUE(stock_symbol, timeframe) | corrupt / lost writes (15m and 1h write disjoint rows) |

Each tick first polls the candle table until the expected window is READY (SIGNAL_READY_TIMEOUT), then
calculates, and on EVERY tick also recalculates symbols whose source candles anywhere in their calculation
window were written/corrected after the indicator row was calculated (SIGNAL_STALE_EVERY_TICK=0 disables that).

Session rules
-------------
* No weekday calendar: a day is a trading day only when ``market_candles`` holds a candle dated
  today (the floorsheet engine decides the same way from contract numbers). SIGNAL_HOLIDAYS is an explicit
  skip list; SIGNAL_TRADING_DAYS is honoured only when you set it.
* Source of truth = PostgreSQL. Per (symbol, timeframe) a candle is processed only when it is newer than the
  stored indicator row, so repeating a slot is a no-op. The JSON ledger (SIGNAL_STATE_PATH) only records which
  stages ran; losing it costs nothing but a cheap replay.
* Catch-up policy: every slot that is already due when the process starts or wakes up is handled in order, but
  missed ticks of one timeframe are COALESCED into one run (the watermark logic computes the newest completed
  candle anyway). Missed init/confirm/daily/wrapup run once, immediately.
* A tick waits up to SIGNAL_READY_TIMEOUT seconds for the candle it expects to appear (the floorsheet engine
  writes candles ~3 s after the boundary). On timeout it processes what is complete and the next tick catches up.
* A failed slot is retried (3 attempts, 30 s apart); the data stays consistent because every batch is one transaction.
* Exit code 1 when, after the wrap-up, any symbol is still behind its newest completed candle, or the daily/wrap-up
  stage failed. GitHub annotations and a step summary are written when running under Actions.

Settings (environment)
----------------------
SIGNAL_TRADING_DAYS (default: all days), SIGNAL_HOLIDAYS, SIGNAL_NAIVE_TZ, SIGNAL_BATCH_SIZE (25),
SIGNAL_LOOKBACK (300; see warmup_study.py), SIGNAL_STABLE_CANDLES (200), SIGNAL_STRICT_WARMUP (0),
SIGNAL_SESSION_FIRST_CANDLE (11:00; 10:45 keeps LEGACY 10:45 candles as indicator history, 10:30 the pre-open one), SIGNAL_DAILY_TIMEFRAME,
SIGNAL_READY_MIN_COVERAGE (0.5), SIGNAL_READY_STABLE_POLLS (2), SIGNAL_DAILY_REQUIRE_POST_CLOSE (0),
SIGNAL_STALE_EVERY_TICK (1), SIGNAL_LOCK_NAME, SIGNAL_SETTLE_SECONDS (20), SIGNAL_READY_TIMEOUT (90),
SIGNAL_DB_RETRIES (3), SIGNAL_DB_RETRY_DELAY (2), SIGNAL_CANDLE_TABLE, SIGNAL_INDICATOR_TABLE, SIGNAL_STATE_PATH,
LOG_LEVEL (DEBUG shows each symbol).

Process lock: --run and --once take a PostgreSQL SESSION advisory lock (pg_try_advisory_lock) on one dedicated
connection; a second process exits 0 without work. --no-lock disables it. The lock needs a DIRECT / session-mode
connection (a transaction-mode pooler is detected and refused). Also set a GitHub `concurrency:` group.

## Check before the first write
1. `--diagnose`: if candle_start is `timestamp without time zone` and shows Nepal wall-clock
   values, set `SIGNAL_NAIVE_TZ=Asia/Kathmandu` (default `UTC`). With timestamptz the setting is ignored.
2. Candle grid: the floorsheet engine is expected to write 15m candles at 11:00, 11:15 ... 14:45; 1h candles at
   11:00 ... 14:00; the 1d candle at 11:00 (NOT verified against the scraper by this code). Intraday candles that
   start before SIGNAL_SESSION_FIRST_CANDLE (11:00) or at/after 15:00 are not market-session candles: they are
   excluded from calculation AND history, in SQL and in Python (legacy 10:45 candles of earlier days included;
   set SIGNAL_SESSION_FIRST_CANDLE=10:45 to keep them as history).
3. Compare a few values with your charting tool. Check `volume_sma_20` convention (below).

## Conventions and limits
- volume_sma_20 averages the PREVIOUS 20 candles (excludes the current one). Many charting
  tools include the current candle, so their figure will differ.
- Bollinger uses population standard deviation. RSI uses Wilder smoothing. EMAs are SMA seeded.
- Gaps are not filled; windows count available candles. Missing volume gives an empty RVOL.
- Prices are used as stored; bonus/rights adjustments are the candle source's job.
- Early closes are not modelled (15:00 close assumed).
- technical_indicators keeps ONE latest row per (symbol, timeframe). Candle history stays in market_candles and
  indicators are recomputed from it; no indicator history table is created (that would be a schema change).
  Consequently a missed tick is never "lost": the next run computes the newest completed candle from full history.
- A window with no candle is classified NO_TRADES only when a LATER candle exists; the last window of a day
  cannot be told apart from a writer failure using candles alone (it is reported NOT_GENERATED).

## Troubleshooting
| Symptom | Check |
|---|---|
| Nothing processed | SESSION/STAGE log lines: day status, "expected candle not found", --diagnose timeframes |
| Values lag by hours | SIGNAL_NAIVE_TZ |
| "No UNIQUE constraint" warning | --print-sql query 6, then the index SQL (--print-sql) |
| numeric field overflow | query 9; widen the column (rvol_20 can be large) |
| Symbol has no row | fewer than 9 candles, or search log for FAILED |
| Session ended "no trading data" on a trading day | the floorsheet engine wrote no candle by 11:20; re-run the workflow later: the confirm slot is re-checked and the day is caught up |
| Job missed | re-run the workflow (or `--once --force`): missed slots are caught up |

Calculation conventions
-----------------------
* Every (stock_symbol, timeframe) series is processed in isolation, sorted
  ascending by ``candle_start``. Stocks / timeframes are never mixed.
* Only COMPLETED candles are used. A candle is complete when its end time
  <= ``as_of`` (default: now, UTC). End time = min(candle_start + timeframe
  length, market close of that local day). Market close defaults to 15:00
  Asia/Kathmandu, so the last 1h candle completes at 15:00 and a
  1day candle completes at 15:00.
* Everything is causal: a value on row *t* only uses rows <= *t*.
* RSI(14)   : Wilder's smoothing. Seeded with the simple average of the first
              14 price changes (first value at the 15th candle).
* EMA(n)    : alpha = 2/(n+1), seeded with the SMA of the first n closes
              (first value at the n-th candle).
* MACD      : line = EMA12 - EMA26; signal = EMA9 of the MACD line (seeded with
              the SMA of the first 9 MACD values); histogram = line - signal.
* Bollinger : middle = SMA20(close); bands = middle +/- 2 * population
              standard deviation (ddof=0) over the same 20 closes.
* Volume SMA: ``volume_sma_20`` = mean volume of the PREVIOUS 20 candles
              (current candle excluded), per the RVOL definition.
* Data      : gaps are not synthesised (windows count available candles);
              missing volume -> NaN volume average; invalid OHLC rows are skipped.
* RVOL      : ``rvol_20`` = volume / volume_sma_20; NaN when the average is 0
              or unavailable (no division by zero).
* Not enough history -> the indicator is NaN (None in ``to_records``); rows are
  never dropped or back-filled.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import math
import os
import re
import signal
import sys
import tempfile
import threading
import time as time_module
from concurrent.futures import ALL_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Iterable, Optional, Sequence, TypeVar
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
from sqlalchemy import MetaData, Table, insert, inspect, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError, SQLAlchemyError
from sqlalchemy.orm import Session

# Existing project database module (adjust only if your path differs).
from common.db import SessionLocal, check_database_connection, close_database_connection, engine

logger = logging.getLogger("signal_engine")
T = TypeVar("T")

# ==========================================================================
# 1. Calculation configuration
# ==========================================================================
def _table_name(env: str, default: str) -> str:
    """Table names are interpolated into SQL, so only plain identifiers are accepted."""
    name = os.getenv(env, default)
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(f"{env} must be a plain table name, got {name!r}")
    return name


CANDLE_TABLE = _table_name("SIGNAL_CANDLE_TABLE", "market_candles")
INDICATOR_TABLE = _table_name("SIGNAL_INDICATOR_TABLE", "technical_indicators")

# Supported timeframes. "1day" is the CANONICAL daily timeframe; "1d" is a legacy alias that is only used when
# that is what the database actually stores (see resolve_daily_timeframes: one logical daily series is never
# processed twice).
CANONICAL_DAILY = "1day"
DAILY_ALIASES: tuple[str, ...] = ("1day", "1d")
TIMEFRAMES: tuple[str, ...] = ("15m", "1h", "1day", "1d")
DAILY_JOB_TIMEFRAMES = list(DAILY_ALIASES)          # narrowed in place by set_daily_timeframes() at start-up
_TIMEFRAME_LENGTH = {
    "15m": pd.Timedelta(minutes=15),
    "1h": pd.Timedelta(hours=1),
    "1day": pd.Timedelta(days=1),
    "1d": pd.Timedelta(days=1),  # legacy alias
}
_DAILY_TIMEFRAMES = {"1day", "1d"}
# Typical completed candles per NEPSE trading day (11:00-15:00 session: 16 x 15m, 4 x 1h); only used to bound SQL scans.
_CANDLES_PER_DAY = {"15m": 16, "1h": 4, "1day": 1, "1d": 1}

MARKET_TZ = "Asia/Kathmandu"
MARKET_CLOSE = time(15, 0)


def _env_time(name: str, default: str) -> time:
    raw = os.getenv(name, default).strip()
    try:
        return time.fromisoformat(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be HH:MM, got {raw!r}") from exc


# First valid INTRADAY candle start of a session (NPT). On the current NEPSE candle grid the first 15m candle is
# 11:00-11:15 (the old 10:45-11:00 candle no longer exists in the schedule). Candles that start earlier (the
# legacy 10:45 candle, the 10:30 pre-open candle) are not market-session candles: they are never calculated on and
# never used as indicator history. SIGNAL_SESSION_FIRST_CANDLE=10:45 keeps LEGACY 10:45 candles as history only
# (the schedule below never calculates a 10:45 candle either way); 10:30 restores the oldest behaviour.
SESSION_FIRST_CANDLE = _env_time("SIGNAL_SESSION_FIRST_CANDLE", "11:00")
# Zone of the values in a "timestamp WITHOUT time zone" column (ignored for timestamptz).
NAIVE_TZ = os.getenv("SIGNAL_NAIVE_TZ", "UTC")
ZoneInfo(NAIVE_TZ)  # fail fast on a typo; the name is also interpolated into SQL, so keep it a plain identifier
if not re.fullmatch(r"[A-Za-z0-9_+\-/]+", NAIVE_TZ):
    raise ValueError(f"SIGNAL_NAIVE_TZ must be a plain tz name, got {NAIVE_TZ!r}")

# Candles used per (symbol, timeframe). Recursive indicators (EMA, MACD, Wilder RSI) forget their SMA seed
# geometrically; measured on synthetic data (warmup_study.py) the latest value differs from a 3000-candle
# history by up to 0.06 RSI points / 0.02 % of price (MACD) with 100 candles, ~5e-5 with 200 and ~3e-8 with 300.
DEFAULT_LOOKBACK = 300
LOOKBACK = int(os.getenv("SIGNAL_LOOKBACK", str(DEFAULT_LOOKBACK)))
# History below which RSI / EMA / MACD are still "provisional" (seed not yet forgotten, error > ~1e-4).
STABLE_CANDLES = int(os.getenv("SIGNAL_STABLE_CANDLES", "200"))
# SIGNAL_STRICT_WARMUP=1: store NULL for the recursive indicators while history < STABLE_CANDLES instead of a
# provisional number (default off = previous behaviour: store as soon as the seed exists, count + log it).
STRICT_WARMUP = os.getenv("SIGNAL_STRICT_WARMUP", "0") == "1"

RSI_PERIOD = 14
MACD_FAST, MACD_SLOW, MACD_SIGNAL = 12, 26, 9
EMA_SHORT, EMA_LONG = 9, 21
BB_PERIOD, BB_STD = 20, 2.0
VOLUME_PERIOD = 20

CANDLE_COLUMNS = ["stock_symbol", "timeframe", "candle_start", "open", "high", "low", "close", "volume"]
# Columns actually fetched: updated_at lets us record WHICH version of the source candles an indicator row used.
FETCH_COLUMNS = [*CANDLE_COLUMNS, "updated_at"]
INDICATOR_COLUMNS = [
    "rsi_14", "macd_line", "macd_signal", "macd_histogram",
    "ema_9", "ema_21", "bb_upper", "bb_middle", "bb_lower",
    "volume_sma_20", "rvol_20",
]
RESULT_COLUMNS = ["stock_symbol", "timeframe", "candle_start", *INDICATOR_COLUMNS]


# ==========================================================================
# 2. Database retrieval (no math in here)
# ==========================================================================
def verify_schema(session: Session) -> dict[str, list[str]]:
    """Check that the expected tables/columns exist. Returns {table: missing_columns}.

    A missing table is reported as ``{table: ["<table missing>"]}``.
    """
    expected = {
        CANDLE_TABLE: CANDLE_COLUMNS + ["created_at", "updated_at"],
        INDICATOR_TABLE: ["stock_symbol", "timeframe", "candle_start", *INDICATOR_COLUMNS],
    }
    insp = inspect(session.get_bind())
    problems: dict[str, list[str]] = {}
    for table, cols in expected.items():
        if not insp.has_table(table):
            problems[table] = ["<table missing>"]
            continue
        present = {c["name"] for c in insp.get_columns(table)}
        missing = [c for c in cols if c not in present]
        if missing:
            problems[table] = missing
    return problems


def get_all_stock_symbols(session: Session, timeframe: Optional[str] = None) -> list[str]:
    """Return every distinct stock symbol found in ``market_candles`` (sorted)."""
    sql = f"SELECT DISTINCT stock_symbol FROM {CANDLE_TABLE}"
    params: dict[str, Any] = {}
    if timeframe:
        sql += " WHERE timeframe = :tf"
        params["tf"] = timeframe
    sql += " ORDER BY stock_symbol"
    rows = session.execute(text(sql), params).scalars().all()
    return [r for r in rows if r]


def _utc(value: Any) -> pd.Timestamp:
    """One stored timestamp -> aware UTC (naive values are read in NAIVE_TZ)."""
    ts = pd.Timestamp(value)
    if ts.tzinfo is None:
        ts = ts.tz_localize(NAIVE_TZ)
    return ts.tz_convert("UTC")


def _utc_series(values: pd.Series) -> pd.Series:
    if len(values) and pd.Timestamp(values.iloc[0]).tzinfo is None:
        return pd.to_datetime(values).dt.tz_localize(NAIVE_TZ).dt.tz_convert("UTC")
    return pd.to_datetime(values, utc=True)


def _as_naive(value: datetime) -> datetime:
    return _utc(value).tz_convert(NAIVE_TZ).tz_localize(None).to_pydatetime()


# Shared by the timeframe workers WITHOUT a lock on purpose: the values are DDL facts that never change during a run, so
# two workers racing on a first lookup merely run the same read-only query twice and store the same value.
_COLUMN_TYPE_CACHE: dict[tuple[str, str], str] = {}


def _candle_start_type(session: Session) -> str:
    """information_schema data_type of market_candles.candle_start (cached per process: the DDL does not change)."""
    key = (CANDLE_TABLE, "candle_start")
    if key not in _COLUMN_TYPE_CACHE:
        _COLUMN_TYPE_CACHE[key] = str(session.execute(
            text("SELECT data_type FROM information_schema.columns WHERE table_schema = current_schema() "
                 "AND table_name = :t AND column_name = 'candle_start'"), {"t": CANDLE_TABLE}).scalar())
    return _COLUMN_TYPE_CACHE[key]


def _has_candle_column(session: Session, column: str) -> bool:
    """Whether market_candles has ``column`` (cached): optional columns must never break a fetch."""
    key = (CANDLE_TABLE, f"has:{column}")
    if key not in _COLUMN_TYPE_CACHE:
        found = session.execute(
            text("SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() "
                 "AND table_name = :t AND column_name = :c"), {"t": CANDLE_TABLE, "c": column}).first()
        _COLUMN_TYPE_CACHE[key] = "yes" if found else "no"
    return _COLUMN_TYPE_CACHE[key] == "yes"


def _db_param(session: Session, value: datetime) -> datetime:
    """Express a query bound the same way market_candles.candle_start is stored."""
    return _as_naive(value) if _candle_start_type(session) == "timestamp without time zone" else value


def _local_time_sql(session: Session, column: str = "candle_start") -> str:
    """SQL expression: the NPT wall-clock time of ``column`` (handles timestamptz and naive columns)."""
    if _candle_start_type(session) == "timestamp without time zone":
        return f"CAST(({column} AT TIME ZONE '{NAIVE_TZ}') AT TIME ZONE '{MARKET_TZ}' AS time)"
    return f"CAST({column} AT TIME ZONE '{MARKET_TZ}' AS time)"


def session_window_sql(session: Session, alias: str = "") -> str:
    """Predicate: intraday candles must START inside the market session [SESSION_FIRST_CANDLE, MARKET_CLOSE).

    Daily candles are exempt (their start is a date marker, not a session time). A candle starting at or after
    the close (or before the first market candle) is not a valid market-session candle.
    """
    p = f"{alias}." if alias else ""
    first, close = SESSION_FIRST_CANDLE.strftime("%H:%M:%S"), MARKET_CLOSE.strftime("%H:%M:%S")
    daily = ", ".join(f"'{t}'" for t in DAILY_ALIASES)
    local = _local_time_sql(session, f"{p}candle_start")
    return f"({p}timeframe IN ({daily}) OR ({local} >= TIME '{first}' AND {local} < TIME '{close}'))"


# Same validity rules as _clean_candles, applied IN SQL so that LIMIT counts only usable candles
# (a few bad rows can no longer leave a symbol with fewer than ``lookback`` valid candles).
def valid_candle_sql(session: Session, alias: str = "") -> str:
    p = f"{alias}." if alias else ""
    return (
        f"{p}open > 0 AND {p}high > 0 AND {p}low > 0 AND {p}close > 0 "
        f"AND {p}high >= GREATEST({p}open, {p}low, {p}close) AND {p}low <= LEAST({p}open, {p}high, {p}close) "
        f"AND ({p}volume IS NULL OR {p}volume >= 0) AND {session_window_sql(session, alias)}"
    )


def in_session_window(candle_start: pd.Series, timeframe: str, market_tz: str = MARKET_TZ) -> pd.Series:
    """Python twin of :func:`session_window_sql` for aware UTC ``candle_start`` values (boolean mask)."""
    if timeframe in _DAILY_TIMEFRAMES or candle_start.empty:
        return pd.Series(True, index=candle_start.index)
    local = candle_start.dt.tz_convert(market_tz)
    tod = local.dt.hour * 60 + local.dt.minute
    first = SESSION_FIRST_CANDLE.hour * 60 + SESSION_FIRST_CANDLE.minute
    close = MARKET_CLOSE.hour * 60 + MARKET_CLOSE.minute
    return (tod >= first) & (tod < close)


def resolve_daily_timeframes(present: Iterable[str], newest: Optional[dict[str, Any]] = None,
                             override: Optional[str] = None) -> list[str]:
    """Pick the ONE daily timeframe string to process (a logical timeframe is never processed twice).

    ``present``: timeframe values found in market_candles. ``newest``: {timeframe: newest candle_start} used to
    break a tie when both aliases exist (the alias that is still being written wins; then the canonical one).
    ``override``: SIGNAL_DAILY_TIMEFRAME.
    """
    if override:
        if override not in DAILY_ALIASES:
            raise ValueError(f"SIGNAL_DAILY_TIMEFRAME must be one of {DAILY_ALIASES}, got {override!r}")
        return [override]
    found = [t for t in DAILY_ALIASES if t in set(present)]
    if not found:
        return [CANONICAL_DAILY]
    if len(found) == 1:
        return found
    newest = newest or {}
    ranked = sorted(found, key=lambda t: (newest.get(t) is not None, newest.get(t), t == CANONICAL_DAILY))
    return [ranked[-1]]


def set_daily_timeframes(tfs: Sequence[str]) -> None:
    """Narrow the daily job list in place (module-level list, shared by schedule + wrap-up)."""
    DAILY_JOB_TIMEFRAMES[:] = list(tfs)


def active_timeframes() -> tuple[str, ...]:
    """The timeframes this engine actually processes: 15m, 1h and the single resolved daily alias."""
    return ("15m", "1h", *DAILY_JOB_TIMEFRAMES)


def get_candles_batch(
    session: Session,
    symbols: Sequence[str],
    timeframe: str,
    lookback: int = DEFAULT_LOOKBACK,
    as_of: Optional[datetime] = None,
) -> dict[str, pd.DataFrame]:
    """Newest ``lookback`` candles for each symbol, in ONE query.

    Duplicate candle_start rows resolve deterministically: newest ``updated_at``, then newest ``created_at``,
    then the physical row (ctid) as a last resort, so repeated runs always pick the same row. Duplicates do
    not consume the LIMIT. Candles outside the market session window are excluded in SQL. Incomplete candles
    are not filtered here (see :func:`filter_completed_candles`).
    """
    if timeframe not in _TIMEFRAME_LENGTH:
        raise ValueError(f"Unsupported timeframe {timeframe!r}; expected one of {TIMEFRAMES}")
    # Fetch extra rows so filtering an unfinished candle still yields the requested
    # number of completed candles (per-symbol LATERAL query, never cross-symbol).
    params: dict[str, Any] = {"symbols": list(symbols), "tf": timeframe, "limit": lookback + 3}
    bound = ""
    if as_of is not None:
        bound = "AND candle_start <= :as_of"
        params["as_of"] = _db_param(session, as_of)
    created_order = ", created_at DESC NULLS LAST" if _has_candle_column(session, "created_at") else ""
    sql = f"""
        SELECT c.* FROM unnest(CAST(:symbols AS text[])) AS s(sym)
        CROSS JOIN LATERAL (
            SELECT DISTINCT ON (candle_start)
                   stock_symbol, timeframe, candle_start, open, high, low, close, volume, updated_at
            FROM {CANDLE_TABLE}
            WHERE stock_symbol = s.sym AND timeframe = :tf AND {valid_candle_sql(session)} {bound}
            ORDER BY candle_start DESC, updated_at DESC NULLS LAST{created_order}, ctid DESC
            LIMIT :limit
        ) AS c
    """
    df = pd.DataFrame(session.execute(text(sql), params).all(), columns=FETCH_COLUMNS)
    return {sym: _clean_candles(g) for sym, g in df.groupby("stock_symbol", sort=False)}


def get_historical_candles(
    session: Session,
    stock_symbol: str,
    timeframe: str,
    lookback: int = DEFAULT_LOOKBACK,
    as_of: Optional[datetime] = None,
) -> pd.DataFrame:
    """Single-symbol wrapper around :func:`get_candles_batch`, ascending by candle_start."""
    found = get_candles_batch(session, [stock_symbol], timeframe, lookback, as_of)
    return found.get(stock_symbol, pd.DataFrame(columns=CANDLE_COLUMNS))


# ==========================================================================
# 3. Data preparation
# ==========================================================================
def _clean_candles(df: pd.DataFrame) -> pd.DataFrame:
    """Normalise dtypes (Decimal -> float), sort ascending, drop duplicates / null closes."""
    if df.empty:
        return df.copy()
    out = df.copy()
    out["candle_start"] = _utc_series(out["candle_start"])
    for col in ("open", "high", "low", "close"):
        out[col] = pd.to_numeric(out[col], errors="coerce").astype(float)
    volume = pd.to_numeric(out["volume"], errors="coerce").astype(float)
    out["volume"] = volume
    numeric = out[["open", "high", "low", "close"]].to_numpy(float)
    finite_prices = np.isfinite(numeric).all(axis=1)
    positive_prices = (numeric > 0).all(axis=1)
    o, h, l, c = (out[col].to_numpy(float) for col in ("open", "high", "low", "close"))
    valid_ohlc = (h >= np.maximum.reduce([o, l, c])) & (l <= np.minimum.reduce([o, h, c]))
    vol = volume.to_numpy()
    valid_volume = np.isnan(vol) | (np.isfinite(vol) & (vol >= 0))  # missing volume stays (-> empty RVOL)
    valid = finite_prices & positive_prices & valid_ohlc & valid_volume
    rejected = int((~valid).sum())
    if rejected:
        logger.warning("Rejected %d invalid OHLCV candle(s); reasons include non-finite/non-positive prices, inconsistent OHLC, or negative volume", rejected)
    out = out.loc[valid]
    if "timeframe" in out and len(out):
        tf = str(out["timeframe"].iloc[0])
        in_window = in_session_window(out["candle_start"], tf)
        outside = int((~in_window).sum())
        if outside:
            logger.warning("Rejected %d %s candle(s) starting outside the market session [%s, %s)", outside, tf,
                           SESSION_FIRST_CANDLE.strftime("%H:%M"), MARKET_CLOSE.strftime("%H:%M"))
        out = out.loc[in_window]
    duplicates = int(out.duplicated(subset=["candle_start"], keep=False).sum())
    if duplicates:
        logger.warning("Detected %d duplicate timestamp row(s); newest source update retained", duplicates)
    # Deterministic: order by (candle_start, updated_at) with a STABLE sort, keep the last of each timestamp.
    # ``updated_at`` itself stays in its RAW stored form (it is later compared by PostgreSQL against the value we
    # store as source_updated_at, so it must round-trip untouched); a UTC copy is used for ordering only.
    if "updated_at" in out:
        out = out.assign(_upd=pd.to_datetime(out["updated_at"], utc=True, errors="coerce"))
        out = out.sort_values(["candle_start", "_upd"], kind="mergesort", na_position="first").drop(columns="_upd")
    else:
        out = out.sort_values("candle_start", kind="mergesort")
    out = out.drop_duplicates(subset=["candle_start"], keep="last")
    return out.sort_values("candle_start", kind="mergesort").reset_index(drop=True)


def filter_completed_candles(
    candles: pd.DataFrame,
    timeframe: str,
    as_of: Optional[datetime] = None,
    market_tz: str = MARKET_TZ,
    market_close: time = MARKET_CLOSE,
) -> pd.DataFrame:
    """Keep only candles that have fully closed at ``as_of`` (default: now)."""
    if candles.empty:
        return candles
    now = pd.Timestamp(as_of) if as_of is not None else pd.Timestamp.now(tz="UTC")
    if now.tzinfo is None:
        now = now.tz_localize("UTC")
    # A candle that starts at/after the close (or before the first market candle) is not a market-session candle.
    in_window = in_session_window(candles["candle_start"], timeframe, market_tz)
    if not in_window.all():
        logger.warning("Ignoring %d %s candle(s) outside the market session window", int((~in_window).sum()), timeframe)
        candles = candles.loc[in_window]
        if candles.empty:
            return candles

    local = candles["candle_start"].dt.tz_convert(market_tz)
    close_ts = local.dt.normalize() + pd.Timedelta(hours=market_close.hour, minutes=market_close.minute)
    if timeframe in _DAILY_TIMEFRAMES:
        end = close_ts
    else:
        nominal_end = local + _TIMEFRAME_LENGTH[timeframe]
        # Only a candle that STARTS before the close is truncated at the close.
        truncated = (local < close_ts) & (nominal_end > close_ts)
        end = nominal_end.where(~truncated, close_ts)
    done = end <= now.tz_convert(market_tz)
    dropped = int((~done).sum())
    if dropped:
        logger.debug("Dropped %d incomplete %s candle(s)", dropped, timeframe)
    return candles.loc[done].reset_index(drop=True)


# ==========================================================================
# 4. Pure calculations (no database access)
# ==========================================================================
def _seeded_ema(values: np.ndarray, period: int) -> np.ndarray:
    """EMA seeded with the SMA of the first ``period`` valid values.

    Leading NaNs are allowed; NaNs after the first valid value are not.
    """
    out = np.full(len(values), np.nan)
    valid = np.flatnonzero(~np.isnan(values))
    if valid.size < period:
        return out
    first = int(valid[0])
    seed_idx = first + period - 1
    if seed_idx >= len(values) or np.isnan(values[first : seed_idx + 1]).any():
        return out
    alpha = 2.0 / (period + 1)
    out[seed_idx] = values[first : seed_idx + 1].mean()
    for i in range(seed_idx + 1, len(values)):
        v = values[i]
        out[i] = out[i - 1] if np.isnan(v) else alpha * v + (1 - alpha) * out[i - 1]
    return out


def calculate_ema(close: pd.Series, period: int) -> pd.Series:
    """Exponential moving average (SMA-seeded)."""
    return pd.Series(_seeded_ema(close.to_numpy(float), period), index=close.index, name=f"ema_{period}")


def calculate_rsi(close: pd.Series, period: int = RSI_PERIOD) -> pd.Series:
    """Wilder RSI. 100 when avg loss is 0 and avg gain > 0; 50 when both are 0."""
    c = close.to_numpy(float)
    n = len(c)
    out = np.full(n, np.nan)
    if n > period:
        delta = np.diff(c, prepend=np.nan)
        gain = np.where(delta > 0, delta, 0.0)
        loss = np.where(delta < 0, -delta, 0.0)
        avg_g = gain[1 : period + 1].mean()
        avg_l = loss[1 : period + 1].mean()

        def _rsi(g: float, l: float) -> float:
            if l == 0:
                return 100.0 if g > 0 else 50.0
            return 100.0 - 100.0 / (1.0 + g / l)

        out[period] = _rsi(avg_g, avg_l)
        for i in range(period + 1, n):
            avg_g = (avg_g * (period - 1) + gain[i]) / period
            avg_l = (avg_l * (period - 1) + loss[i]) / period
            out[i] = _rsi(avg_g, avg_l)
    return pd.Series(out, index=close.index, name="rsi_14")


def calculate_macd(
    close: pd.Series,
    fast: int = MACD_FAST,
    slow: int = MACD_SLOW,
    signal: int = MACD_SIGNAL,
) -> pd.DataFrame:
    """MACD line, signal line and histogram."""
    c = close.to_numpy(float)
    line = _seeded_ema(c, fast) - _seeded_ema(c, slow)
    sig = _seeded_ema(line, signal)
    return pd.DataFrame(
        {"macd_line": line, "macd_signal": sig, "macd_histogram": line - sig},
        index=close.index,
    )


def calculate_bollinger_bands(
    close: pd.Series, period: int = BB_PERIOD, num_std: float = BB_STD
) -> pd.DataFrame:
    """Bollinger Bands using population standard deviation (ddof=0)."""
    roll = close.rolling(window=period, min_periods=period)
    middle = roll.mean()
    std = roll.std(ddof=0)
    return pd.DataFrame(
        {"bb_upper": middle + num_std * std, "bb_middle": middle, "bb_lower": middle - num_std * std},
        index=close.index,
    )


def calculate_rvol(volume: pd.Series, period: int = VOLUME_PERIOD) -> pd.DataFrame:
    """Average volume of the previous ``period`` candles and relative volume."""
    # round() removes rolling-sum float residue that could turn a zero average into ~1e-12
    avg = volume.shift(1).rolling(window=period, min_periods=period).mean().round(8)
    rvol = volume / avg.where(avg > 0)  # zero / missing average -> NaN, no ZeroDivisionError
    return pd.DataFrame({"volume_sma_20": avg, "rvol_20": rvol}, index=volume.index)


def calculate_all_indicators(candles: pd.DataFrame) -> pd.DataFrame:
    """Compute every indicator for ONE symbol + timeframe series of completed candles.

    ``candles`` must contain stock_symbol, timeframe, candle_start, close, volume.
    Returns a DataFrame with :data:`RESULT_COLUMNS` (one row per input candle).
    """
    if candles.empty:
        return pd.DataFrame(columns=RESULT_COLUMNS)
    if candles["stock_symbol"].nunique() != 1 or candles["timeframe"].nunique() != 1:
        raise ValueError("calculate_all_indicators expects a single stock_symbol and timeframe")

    df = candles.sort_values("candle_start").reset_index(drop=True)
    close = df["close"].astype(float)
    volume = df["volume"].astype(float)

    result = pd.concat(
        [
            df[["stock_symbol", "timeframe", "candle_start"]],
            calculate_rsi(close),
            calculate_macd(close),
            calculate_ema(close, EMA_SHORT).rename("ema_9"),
            calculate_ema(close, EMA_LONG).rename("ema_21"),
            calculate_bollinger_bands(close),
            calculate_rvol(volume),
        ],
        axis=1,
    )
    return result[RESULT_COLUMNS]


# ==========================================================================
# 4b. Calculation orchestration (calculation only, no writes)
# ==========================================================================
@dataclass
class CalcMeta:
    """What a calculation was based on (stored with the indicator row so corrections can be detected)."""
    history: int = 0                                  # completed candles used (after the lookback cut)
    first_candle: Optional[pd.Timestamp] = None
    last_candle: Optional[pd.Timestamp] = None
    source_updated_at: Optional[datetime] = None      # newest updated_at among the source candles used (raw form)

    @property
    def provisional(self) -> bool:
        """Recursive indicators (RSI/EMA/MACD) have not forgotten their SMA seed yet."""
        return 0 < self.history < STABLE_CANDLES


# Indicators that depend on the seed / full history (rolling-window ones are exact as soon as they exist).
_RECURSIVE_COLUMNS = ["rsi_14", "macd_line", "macd_signal", "macd_histogram", "ema_9", "ema_21"]


def calculate_with_meta(
    session: Optional[Session],
    stock_symbol: str,
    timeframe: str,
    lookback: int = DEFAULT_LOOKBACK,
    as_of: Optional[datetime] = None,
    tail: Optional[int] = None,
    raw: Optional[pd.DataFrame] = None,
) -> tuple[pd.DataFrame, CalcMeta]:
    """Fetch, keep completed candles, compute indicators for one (symbol, timeframe) pair + provenance.

    ``tail`` keeps only the last N result rows (warm-up rows are still used for the math, they are just not
    returned). Insufficient history is explicit: indicators that cannot be computed are NaN, never zero.
    """
    if raw is None:
        raw = get_historical_candles(session, stock_symbol, timeframe, lookback, as_of)
    candles = filter_completed_candles(raw, timeframe, as_of)
    if lookback and len(candles) > lookback:      # retrieval keeps a +3 margin for unfinished candles; use exactly `lookback`
        candles = candles.tail(lookback).reset_index(drop=True)
    meta = CalcMeta()
    if candles.empty:
        logger.info("%s %s: no completed candles", stock_symbol, timeframe)
        return pd.DataFrame(columns=RESULT_COLUMNS), meta
    meta.history = len(candles)
    meta.first_candle, meta.last_candle = candles["candle_start"].iloc[0], candles["candle_start"].iloc[-1]
    if "updated_at" in candles and candles["updated_at"].notna().any():
        newest = candles["updated_at"].max()
        meta.source_updated_at = newest.to_pydatetime() if hasattr(newest, "to_pydatetime") else newest
    if len(candles) < MACD_SLOW + MACD_SIGNAL - 1:
        logger.info(
            "%s %s: only %d candles; slower indicators will be NaN", stock_symbol, timeframe, len(candles)
        )
    result = calculate_all_indicators(candles)
    if STRICT_WARMUP and meta.provisional:
        result[_RECURSIVE_COLUMNS] = np.nan     # explicit "not yet reliable" instead of a misleading number
    return (result.tail(tail).reset_index(drop=True) if tail else result), meta


def calculate_for_symbol_timeframe(
    session: Session,
    stock_symbol: str,
    timeframe: str,
    lookback: int = DEFAULT_LOOKBACK,
    as_of: Optional[datetime] = None,
    tail: Optional[int] = None,
    raw: Optional[pd.DataFrame] = None,
) -> pd.DataFrame:
    """Public wrapper kept for compatibility: the result frame only (see :func:`calculate_with_meta`)."""
    return calculate_with_meta(session, stock_symbol, timeframe, lookback, as_of, tail, raw)[0]


def calculate_all(
    session: Optional[Session] = None,
    symbols: Optional[Sequence[str]] = None,
    timeframes: Optional[Iterable[str]] = None,
    lookback: int = DEFAULT_LOOKBACK,
    as_of: Optional[datetime] = None,
    tail: Optional[int] = None,
) -> pd.DataFrame:
    """Run the engine for every symbol x timeframe (symbols auto-discovered if omitted).

    A failure on one pair is logged and skipped; the rest still complete.
    """
    tfs = list(timeframes) if timeframes else list(TIMEFRAMES)
    owns_session = session is None
    if owns_session:
        session = SessionLocal()
    assert session is not None
    try:
        syms = list(symbols) if symbols else get_all_stock_symbols(session)
        logger.info("Calculating indicators for %d symbol(s) x %d timeframe(s)", len(syms), len(tfs))
        frames: list[pd.DataFrame] = []
        for sym in syms:
            for tf in tfs:
                try:
                    res = calculate_for_symbol_timeframe(session, sym, tf, lookback, as_of, tail)
                    if not res.empty:
                        frames.append(res)
                except Exception:  # noqa: BLE001 - isolate per-pair failures
                    logger.exception("Failed for %s %s", sym, tf)
                    session.rollback()
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=RESULT_COLUMNS)
    finally:
        if owns_session:
            session.close()


def to_records(df: pd.DataFrame) -> list[dict[str, Any]]:
    """Convert results to plain dicts, NaN -> None (ready for DB upserts in Part 2)."""
    if df.empty:
        return []
    out = df.astype(object).where(df.notna(), None)
    return out.to_dict("records")


# ==========================================================================
# 4c. Independent tests (no database required)
# ==========================================================================
def _make_candles(prices: Sequence[float], volumes: Sequence[float], tf: str = "1h") -> pd.DataFrame:
    start = pd.Timestamp("2026-01-04 05:15", tz="UTC")  # 11:00 Asia/Kathmandu (a real session start)
    step = _TIMEFRAME_LENGTH[tf]
    return pd.DataFrame(
        {
            "stock_symbol": "TEST",
            "timeframe": tf,
            "candle_start": [start + i * step for i in range(len(prices))],
            "open": prices, "high": prices, "low": prices,
            "close": np.asarray(prices, float),
            "volume": np.asarray(volumes, float),
        }
    )


def run_self_test() -> bool:
    """Sanity checks for the maths and for look-ahead safety."""
    ok = True

    def check(name: str, cond: bool) -> None:
        nonlocal ok
        ok &= bool(cond)
        print(f"[{'PASS' if cond else 'FAIL'}] {name}")

    n = 80
    flat = calculate_all_indicators(_make_candles([100.0] * n, [1000] * n))
    last = flat.iloc[-1]
    check("flat price: RSI == 50", last.rsi_14 == 50)
    check("flat price: EMA == price", abs(last.ema_9 - 100) < 1e-9 and abs(last.ema_21 - 100) < 1e-9)
    check("flat price: MACD == 0", abs(last.macd_line) < 1e-9 and abs(last.macd_histogram) < 1e-9)
    check("flat price: BB bands collapse", last.bb_upper == last.bb_lower == last.bb_middle == 100)
    check("flat volume: RVOL == 1", abs(last.rvol_20 - 1) < 1e-9)

    up = calculate_all_indicators(_make_candles(np.arange(1, n + 1, dtype=float), [500] * n))
    check("rising price: RSI == 100", up.iloc[-1].rsi_14 == 100)
    check("rising price: MACD line > 0", up.iloc[-1].macd_line > 0)

    check("warm-up: RSI first value at index 14", up.rsi_14.first_valid_index() == 14)
    check("warm-up: EMA21 first value at index 20", up.ema_21.first_valid_index() == 20)
    check("warm-up: MACD signal first value at index 33", up.macd_signal.first_valid_index() == 33)
    check("warm-up: RVOL first value at index 20", up.rvol_20.first_valid_index() == 20)

    zero = calculate_all_indicators(_make_candles([100.0] * 40, [0] * 40))
    check("zero volume: RVOL is NaN, no crash", zero.rvol_20.isna().all())

    rng = np.random.default_rng(7)
    prices = 100 + np.cumsum(rng.normal(0, 1, 150))
    vols = rng.integers(100, 5000, 150)
    full = calculate_all_indicators(_make_candles(prices, vols))
    part = calculate_all_indicators(_make_candles(prices[:100], vols[:100]))
    same = np.allclose(full.loc[:99, INDICATOR_COLUMNS].to_numpy(float),
                       part[INDICATOR_COLUMNS].to_numpy(float), equal_nan=True)
    check("no look-ahead: prefix results equal full-series results", same)

    c = _make_candles([100.0] * 3, [1, 1, 1], "1h")  # 11:00, 12:00, 13:00 NPT
    as_of = pd.Timestamp("2026-01-04 07:30", tz="UTC")  # 13:15 NPT
    done = filter_completed_candles(c, "1h", as_of)
    check("completed filter: 13:00-14:00 candle excluded at 13:15", len(done) == 2)
    pre = _make_candles([100.0], [1], "15m")
    pre["candle_start"] = pd.Timestamp("2026-01-04 04:45", tz="UTC")  # 10:30 NPT: before the first market candle
    check("session window: 10:30 candle is not a market-session candle",
          filter_completed_candles(pre, "15m", pd.Timestamp("2026-01-04 09:30", tz="UTC")).empty)

    last_c = _make_candles([100.0], [1], "1h")
    last_c["candle_start"] = pd.Timestamp("2026-01-04 08:45", tz="UTC")  # 14:30 NPT
    after = pd.Timestamp("2026-01-04 09:15", tz="UTC")  # 15:00 NPT
    check("completed filter: 14:30-15:00 candle completes at 15:00",
          len(filter_completed_candles(last_c, "1h", after)) == 1)

    print("ALL TESTS PASSED" if ok else "SOME TESTS FAILED")
    return ok


# ==========================================================================
# 5. Session configuration (override via env vars; no credentials here)
# ==========================================================================
NPT = ZoneInfo(MARKET_TZ)  # UTC+05:45, no DST

WAKE_TIME = time(10, 25)             # wake: health + schema check ONLY (no calculation before a candle completes)
OPEN_TIME = time(11, 0)              # the intraday candle grid starts here: first candle 11:00-11:15
FIRST_TICK_TIME = time(11, 15)       # first calculation: the first 15m candle (11:00-11:15) has just completed
CLOSE_TIME = time(15, 0)             # market closes
DAILY_TIME = time(15, 5)             # daily (1d) processing
WRAPUP_TIME = time(15, 8)            # leftovers + corrected candles, verification, summary
SLEEP_TIME = time(15, 35)            # idle until the next wake
NO_TRADE_DECISION = time(11, 20)     # the confirm slot (11:20:30): no candle dated today -> no trading data
#                                      (must come AFTER the first candle is written at 11:15, never before it)
CONFIRM_SECOND = 30
TICK_MINUTES = (0, 15, 30, 45)
# Hourly ticks at 12:00, 13:00, 14:00, 15:00 close the 11:00-12:00 ... 14:00-15:00 candles. At these four shared
# boundaries the 15m and the 1h tick are executed CONCURRENTLY (see SignalSession._run_batch).
HOURLY_EXECUTION_HOURS = (12, 13, 14, 15)

# ---- candle readiness (see classify_readiness) ----
# A window counts as PARTIAL when fewer symbols than this fraction of the PREVIOUS window's symbols have a candle.
READY_MIN_COVERAGE = float(os.getenv("SIGNAL_READY_MIN_COVERAGE", "0.5"))
# The candle count must be identical on this many consecutive polls (guards against a non-atomic writer).
READY_STABLE_POLLS = int(os.getenv("SIGNAL_READY_STABLE_POLLS", "2"))
# Daily: require the daily candle to have been written AT/AFTER the close (final update); default only warns.
DAILY_REQUIRE_POST_CLOSE = os.getenv("SIGNAL_DAILY_REQUIRE_POST_CLOSE", "0") == "1"
# Correction detection runs on EVERY tick (not only in the wrap-up). Set 0 to restore wrap-up-only detection.
STALE_EVERY_TICK = os.getenv("SIGNAL_STALE_EVERY_TICK", "1") != "0"
# Cross-process lock (PostgreSQL advisory lock). SIGNAL_LOCK_NAME separates independent deployments.
LOCK_NAME = os.getenv("SIGNAL_LOCK_NAME", "nepse_signal_calculator")
LOCK_HEARTBEAT_SECONDS = 60

# The exchange calendar is NOT hard-coded (same philosophy as the floorsheet engine): candles decide whether a
# day traded. SIGNAL_TRADING_DAYS only restricts the days when you set it; SIGNAL_HOLIDAYS is an explicit skip list.
_DAY_NAMES = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")  # index = date.weekday()
CRON_DAYS = os.getenv("SIGNAL_TRADING_DAYS", ",".join(_DAY_NAMES)).replace(" ", "").lower()
TRADING_WEEKDAYS = frozenset(_DAY_NAMES.index(d) for d in CRON_DAYS.split(","))
# Optional market holidays, e.g. SIGNAL_HOLIDAYS=2026-10-20,2026-10-21
HOLIDAYS: frozenset[date] = frozenset(
    date.fromisoformat(d.strip()) for d in os.getenv("SIGNAL_HOLIDAYS", "").split(",") if d.strip()
)

BATCH_SIZE = int(os.getenv("SIGNAL_BATCH_SIZE", "25"))          # symbols per transaction
SETTLE_SECONDS = int(os.getenv("SIGNAL_SETTLE_SECONDS", "20"))  # minimum wait after a boundary
READY_TIMEOUT_SECONDS = int(os.getenv("SIGNAL_READY_TIMEOUT", "90"))  # wait for the expected candle to appear
READY_POLL_SECONDS = 5
RECENT_DAYS = int(os.getenv("SIGNAL_RECENT_DAYS", "14"))        # --diagnose window
DB_RETRIES = int(os.getenv("SIGNAL_DB_RETRIES", "3"))
DB_RETRY_DELAY = float(os.getenv("SIGNAL_DB_RETRY_DELAY", "2"))
CONFIRM_RETRY_WAITS_SECONDS = (5, 10, 20)   # confirm probe found nothing -> re-check
SLOT_MAX_ATTEMPTS = 3
SLOT_RETRY_DELAY_SECONDS = 30
MISFIRE_GRACE_SECONDS = 120                 # a slot handled later than this is a catch-up
SLEEP_CHUNK_SECONDS = 30                    # long waits are chunked so signals are honoured
# CI safety (like floorsheet --max-wait-minutes): --single-day exits at once when started earlier than this
# before the 10:25 wake instead of idling until the job timeout.
MAX_WAIT_BEFORE_WAKE_MINUTES = 45
SCHEDULED_START = time(10, 5)               # the GitHub cron (04:20 UTC = 10:05 NPT), only used for log context
STATE_PATH = Path(os.getenv("SIGNAL_STATE_PATH") or Path(__file__).resolve().parent / "cache" / "signal_session_state.json")

_UPSERT_COLUMNS = ["candle_start", *INDICATOR_COLUMNS]
_KEY_COLUMNS = ("stock_symbol", "timeframe")
# OPTIONAL provenance columns (added by the migration in --print-sql; used automatically when present):
#   source_updated_at  timestamptz  newest updated_at of the source candles this row was calculated from
#   source_candle_count integer     how many source candles were used
SOURCE_COLUMNS = ("source_updated_at", "source_candle_count")


# ==========================================================================
# 5b. Market calendar and schedule helpers (pure, no database)
# ==========================================================================
def now_npt() -> datetime:
    """Current time in Asia/Kathmandu (never relies on the server timezone)."""
    return datetime.now(NPT)


def at(day: date, t: time, second: int = 0) -> datetime:
    """``day`` at wall-clock ``t`` in Asia/Kathmandu (+ ``second`` seconds)."""
    return datetime.combine(day, t, tzinfo=NPT) + timedelta(seconds=second)


def is_trading_day(d: date) -> bool:
    """False only for configured holidays / weekdays. Whether the market really traded is decided by candles."""
    return d.weekday() in TRADING_WEEKDAYS and d not in HOLIDAYS


def next_session_start(now: datetime) -> datetime:
    """Next wake-up: 10:25 tomorrow. Every day is a candidate; a day without candles ends itself at the 11:20 confirmation."""
    return at(now.astimezone(NPT).date() + timedelta(days=1), WAKE_TIME)


@dataclass(frozen=True)
class Slot:
    """One scheduled unit of work of the daily session."""
    at: datetime                              # when it becomes due (NPT)
    stage: str                                # init | confirm | tick | daily | wrapup | idle
    key: str                                  # unique ledger key within the day
    timeframes: tuple[str, ...] = ()
    candle_start: Optional[datetime] = None   # the candle this slot expects to have just completed (NPT)

    def candle_end(self) -> Optional[datetime]:
        """End of the candle this slot processes (NPT); the slot may only run at/after this instant."""
        if self.candle_start is None:
            return None
        if self.stage == "daily":
            return at(self.candle_start.date(), CLOSE_TIME)
        return self.candle_start + _TIMEFRAME_LENGTH[self.timeframes[0]].to_pytimedelta()

    def describe(self) -> str:
        if self.candle_start is None:
            return self.key
        end = self.candle_end()
        return f"{self.key} [candle {self.candle_start:%H:%M}-{end:%H:%M}]"


def build_day_schedule(day: date, settle: Optional[int] = None) -> list[Slot]:
    """The complete NPT timetable of one session, sorted by due time. Pure function (unit-tested)."""
    s = SETTLE_SECONDS if settle is None else settle
    open_dt, close_dt = at(day, OPEN_TIME), at(day, CLOSE_TIME)
    slots = [
        Slot(at(day, WAKE_TIME), "init", "init"),
        Slot(at(day, NO_TRADE_DECISION, CONFIRM_SECOND), "confirm", "confirm"),
    ]
    boundary = at(day, FIRST_TICK_TIME)
    while boundary <= close_dt:
        hhmm = boundary.strftime("%H%M")
        # each 15m tick processes the candle that ended at its boundary: 11:15 -> 11:00-11:15 ... 15:00 -> 14:45-15:00
        # (16 ticks; there is NO 11:00 tick, i.e. the old 10:45-11:00 candle is never scheduled)
        slots.append(Slot(boundary + timedelta(seconds=s), "tick", f"tick:15m:{hhmm}", ("15m",),
                          boundary - timedelta(minutes=15)))
        if boundary.minute == 0 and boundary.hour in HOURLY_EXECUTION_HOURS:
            slots.append(Slot(boundary + timedelta(seconds=s), "tick", f"tick:1h:{hhmm}", ("1h",),
                              boundary - timedelta(hours=1)))
        boundary += timedelta(minutes=15)
    slots += [
        Slot(at(day, DAILY_TIME, s), "daily", "daily", tuple(DAILY_JOB_TIMEFRAMES), open_dt),
        Slot(at(day, WRAPUP_TIME), "wrapup", "wrapup", active_timeframes()),
        Slot(at(day, SLEEP_TIME), "idle", "idle"),
    ]
    return sorted(slots, key=lambda x: x.at)  # stable: equal times keep insertion order


def plan_due(due: Sequence[Slot], now: datetime, grace: int = MISFIRE_GRACE_SECONDS) -> list[tuple[Slot, str]]:
    """Catch-up policy. ``due`` = unfinished slots whose time has come, ordered by time.

    * Several due ticks of ONE timeframe collapse into the newest one (mode ``coalesced`` for the older
      ones: marked done without running). The watermark logic computes the newest completed candle regardless.
    * The newest tick is ``catch_up`` when it is more than ``grace`` seconds late, else ``normal``.
    * Every other stage runs once: ``normal`` when on time, ``late`` otherwise.
    """
    newest: dict[str, Slot] = {}
    for s in due:
        if s.stage == "tick":
            newest[s.timeframes[0]] = s
    plan: list[tuple[Slot, str]] = []
    for s in due:
        late = (now - s.at).total_seconds() > grace
        if s.stage == "tick":
            if newest[s.timeframes[0]] is not s:
                plan.append((s, "coalesced"))
            else:
                plan.append((s, "catch_up" if late else "normal"))
        else:
            plan.append((s, "late" if late else "normal"))
    return plan


def plan_batches(plan: Sequence[tuple[Slot, str]]) -> list[list[tuple[Slot, str]]]:
    """Split a catch-up plan into execution batches (pure function, unit-tested).

    Consecutive ``tick`` entries form ONE batch: they belong to different timeframes (15m / 1h) that are independent
    and are executed concurrently (at the shared 12:00 / 13:00 / 14:00 / 15:00 boundaries, or when a catch-up has
    both due). Every other stage (init, confirm, daily, wrapup, idle) is a batch of its own and therefore a barrier:
    it starts only after everything before it has finished, and nothing after it starts earlier. The daily stage is
    thus never mixed into the intraday concurrency. Order inside a batch is the plan (time) order.
    """
    batches: list[list[tuple[Slot, str]]] = []
    for entry in plan:
        if entry[0].stage == "tick" and batches and batches[-1][0][0].stage == "tick":
            batches[-1].append(entry)
        else:
            batches.append([entry])
    return batches


# ==========================================================================
# 6. Retry helpers for temporary database failures
# ==========================================================================
def _is_transient(exc: BaseException) -> bool:
    if isinstance(exc, (OperationalError, InterfaceError)):
        return True
    return isinstance(exc, DBAPIError) and bool(exc.connection_invalidated)


def retry_db(fn: Callable[[], T], label: str) -> T:
    """Run ``fn`` retrying transient DB errors with exponential back-off."""
    delay = DB_RETRY_DELAY
    for attempt in range(1, DB_RETRIES + 1):
        try:
            return fn()
        except SQLAlchemyError as exc:
            if not _is_transient(exc) or attempt == DB_RETRIES:
                raise
            logger.warning("%s: transient DB error (attempt %d/%d): %s; retrying in %.1fs",
                           label, attempt, DB_RETRIES, exc.__class__.__name__, delay)
            time_module.sleep(delay)
            delay *= 2
    raise RuntimeError("unreachable")  # pragma: no cover


# ==========================================================================
# 6b. Repository: atomic UPSERT into technical_indicators
# ==========================================================================
class IndicatorRepository:
    """Writes the LATEST indicator row per (stock_symbol, timeframe).

    * If a UNIQUE constraint / index on exactly (stock_symbol, timeframe) exists,
      a single atomic ``INSERT ... ON CONFLICT DO UPDATE`` is used.
    * If it does not exist, the schema is NOT modified. A safe fallback
      (per-key advisory lock + UPDATE, then INSERT if nothing was updated) is
      used and a warning with the recommended DDL is logged.
    * Older data never overwrites newer data: a row is replaced only by the same or a NEWER ``candle_start``;
      for the SAME candle (a correction / recomputation) additionally only by a calculation based on the same
      or NEWER source data (``source_updated_at``, when the optional column exists).
    * Re-running an identical calculation is idempotent (same values; only the bookkeeping timestamps move).
    """

    def __init__(self, bind=engine) -> None:
        self.table = Table(INDICATOR_TABLE, MetaData(), autoload_with=bind)
        missing = [c for c in (*_KEY_COLUMNS, *_UPSERT_COLUMNS, "created_at", "updated_at")
                   if c not in self.table.c]
        if missing:
            raise RuntimeError(f"{INDICATOR_TABLE} is missing columns: {missing}")
        self.has_source_cols = all(c in self.table.c for c in SOURCE_COLUMNS)
        self.value_cols = [*_UPSERT_COLUMNS, *(SOURCE_COLUMNS if self.has_source_cols else ())]
        self.conflict_cols = self._detect_conflict_target(bind)
        logger.info("Source tracking columns: %s", "present (corrections detected by source version)"
                    if self.has_source_cols else "absent (fallback: candle.updated_at vs indicator.updated_at)")
        if self.conflict_cols:
            logger.info("UPSERT mode: ON CONFLICT %s", self.conflict_cols)
        else:
            logger.warning(
                "No UNIQUE constraint on (stock_symbol, timeframe) in %s. Using the advisory-lock "
                "UPDATE-then-INSERT fallback. RECOMMENDED (after removing duplicate rows): "
                "ALTER TABLE %s ADD CONSTRAINT uq_%s_symbol_timeframe UNIQUE (stock_symbol, timeframe);",
                INDICATOR_TABLE, INDICATOR_TABLE, INDICATOR_TABLE,
            )

    @staticmethod
    def _detect_conflict_target(bind) -> Optional[tuple[str, ...]]:
        insp = inspect(bind)
        target = set(_KEY_COLUMNS)
        candidates: list[set[str]] = []
        candidates.append(set(insp.get_pk_constraint(INDICATOR_TABLE).get("constrained_columns") or []))
        candidates += [set(u["column_names"]) for u in insp.get_unique_constraints(INDICATOR_TABLE)]
        for idx in insp.get_indexes(INDICATOR_TABLE):
            partial = (idx.get("dialect_options") or {}).get("postgresql_where")
            if idx.get("unique") and not partial:
                candidates.append({c for c in idx["column_names"] if c})
        if any(c == target for c in candidates):
            return _KEY_COLUMNS
        if any(c == target | {"candle_start"} for c in candidates):
            logger.warning(
                "%s has UNIQUE(stock_symbol, timeframe, candle_start) only. ON CONFLICT on it would "
                "create one row PER CANDLE, not one latest row, so it is deliberately not used.",
                INDICATOR_TABLE)
        return None

    def _guard(self, existing, incoming):
        """SQL condition under which ``incoming`` may replace ``existing`` (never goes backwards)."""
        newer_candle = existing.candle_start < incoming.candle_start
        if not self.has_source_cols:
            return existing.candle_start <= incoming.candle_start
        same_candle_not_older_source = (existing.candle_start == incoming.candle_start) & (
            existing.source_updated_at.is_(None) | incoming.source_updated_at.is_(None)
            | (existing.source_updated_at <= incoming.source_updated_at))
        return newer_candle | same_candle_not_older_source

    def upsert(self, session: Session, records: list[dict[str, Any]]) -> int:
        """Upsert ``records`` (one per stock/timeframe) inside the caller's transaction.

        A record may carry ``updated_at``: the DATABASE clock value taken BEFORE its source candles were read, so
        a correction committed between that read and this write still looks newer than the stored row.
        """
        if not records:
            return 0
        now = datetime.now(timezone.utc)
        t = self.table
        if not getattr(t.c.candle_start.type, "timezone", False):
            records = [{**r, "candle_start": _as_naive(r["candle_start"])} for r in records]
        if self.has_source_cols:
            records = [{**{c: None for c in SOURCE_COLUMNS}, **r} for r in records]
        else:
            records = [{k: v for k, v in r.items() if k not in SOURCE_COLUMNS} for r in records]
        rows = [{"created_at": now, **r, "updated_at": r.get("updated_at") or now} for r in records]

        if self.conflict_cols:
            stmt = pg_insert(t).values(rows)
            set_ = {c: stmt.excluded[c] for c in self.value_cols}
            set_["updated_at"] = stmt.excluded.updated_at
            stmt = stmt.on_conflict_do_update(
                index_elements=list(self.conflict_cols),
                set_=set_,
                where=self._guard(t.c, stmt.excluded),
            )
            session.execute(stmt)
            return len(rows)

        for r in rows:  # fallback path
            session.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:k, 0))"),
                {"k": f"{INDICATOR_TABLE}:{r['stock_symbol']}:{r['timeframe']}"},
            )
            values = {c: r[c] for c in self.value_cols}
            res = session.execute(
                update(t)
                .where(t.c.stock_symbol == r["stock_symbol"], t.c.timeframe == r["timeframe"],
                       self._guard_literal(t.c, r))
                .values(**values, updated_at=r["updated_at"])
            )
            if res.rowcount == 0:
                exists = session.execute(
                    select(t.c.stock_symbol).where(t.c.stock_symbol == r["stock_symbol"],
                                                   t.c.timeframe == r["timeframe"]).limit(1)
                ).first()
                if exists is None:
                    session.execute(insert(t).values(**r))
                # else: a NEWER row already exists -> leave it untouched
        return len(rows)

    def _guard_literal(self, existing, r: dict[str, Any]):
        """Same rule as :meth:`_guard` against literal values (fallback UPDATE path)."""
        src = r.get("source_updated_at")
        if not self.has_source_cols or src is None:
            return existing.candle_start <= r["candle_start"]
        newer_candle = existing.candle_start < r["candle_start"]
        same_candle = (existing.candle_start == r["candle_start"]) & (
            existing.source_updated_at.is_(None) | (existing.source_updated_at <= src))
        return newer_candle | same_candle

    def fetch_existing(self, session: Session, timeframe: str, symbols: Sequence[str]) -> dict[str, dict[str, Any]]:
        """Stored rows of ``symbols`` for one timeframe (one query) - used to tell inserted / updated / unchanged."""
        t = self.table
        cols = [t.c.stock_symbol, t.c.candle_start, *(t.c[c] for c in INDICATOR_COLUMNS)]
        rows = session.execute(select(*cols).where(t.c.timeframe == timeframe, t.c.stock_symbol.in_(list(symbols)))).all()
        names = ["stock_symbol", "candle_start", *INDICATOR_COLUMNS]
        return {r[0]: dict(zip(names, r)) for r in rows}


_repo: Optional[IndicatorRepository] = None
_repo_lock = threading.Lock()


def get_repo(force_new: bool = False) -> IndicatorRepository:
    """Lazily build (and cache) the repository, retrying transient DB errors."""
    global _repo
    with _repo_lock:
        if _repo is None or force_new:
            _repo = retry_db(IndicatorRepository, "build repository")
        return _repo


# ==========================================================================
# 7. Incremental processing (no scheduling, no maths)
# ==========================================================================
@dataclass
class TimeframeResult:
    timeframe: str
    candidates: int = 0       # symbols with a completed candle in the recent window
    pending: int = 0          # symbols selected for (re)calculation: new candle OR corrected source candles
    upserted: int = 0
    insufficient: int = 0     # not enough history for any indicator yet
    calc_failures: int = 0
    failed_batches: int = 0
    inserted: int = 0
    updated: int = 0          # stored row replaced with DIFFERENT values
    unchanged: int = 0        # recalculated, identical values (bookkeeping timestamps only)
    corrections: int = 0      # symbols selected because a source candle in their window changed
    provisional: int = 0      # written with less history than STABLE_CANDLES (recursive indicators not settled)
    latest_candle: Optional[pd.Timestamp] = None   # newest completed candle seen for this timeframe

    @property
    def skipped(self) -> int:
        """Symbols with a completed candle that needed no work (already up to date) or had too little history."""
        return max(self.candidates - self.pending, 0) + self.insufficient


# Symbols already known to have too little history. add() / membership are single atomic operations; clear() only
# happens in the init stage, which is a scheduler barrier (no worker runs then), so no extra lock is needed.
_INSUFFICIENT: set[tuple[str, str, pd.Timestamp]] = set()

# Thread-level protection of the processing core. The former global ``_RUN_LOCK`` serialised EVERY cycle, which made
# the 15m and the 1h job of a shared boundary wait for each other. It now only guards the tiny registry of
# per-timeframe locks (held for microseconds, never while processing); the work itself is serialised per LOGICAL
# timeframe: two cycles of the SAME timeframe never overlap, different timeframes do not block each other.
_RUN_LOCK = threading.Lock()
_TIMEFRAME_LOCKS: dict[str, threading.Lock] = {}


def _timeframe_lock(timeframe: str) -> threading.Lock:
    """The lock of one logical timeframe (the daily aliases ``1day`` / ``1d`` share ONE lock)."""
    key = CANONICAL_DAILY if timeframe in _DAILY_TIMEFRAMES else timeframe
    with _RUN_LOCK:
        lock = _TIMEFRAME_LOCKS.get(key)
        if lock is None:
            lock = _TIMEFRAME_LOCKS[key] = threading.Lock()
        return lock


def find_latest_completed(session: Session, timeframe: str, as_of: datetime) -> dict[str, pd.Timestamp]:
    """Latest COMPLETED candle_start for EVERY symbol of one timeframe, however old.

    Candles older than one timeframe length are certainly complete and are
    aggregated in SQL; only the newest few rows are checked in Python.
    """
    cut = _db_param(session, as_of - _TIMEFRAME_LENGTH[timeframe].to_pytimedelta())
    params = {"tf": timeframe, "cut": cut, "as_of": _db_param(session, as_of)}
    old = session.execute(
        text(f"SELECT stock_symbol, MAX(candle_start) FROM {CANDLE_TABLE} "
             f"WHERE timeframe = :tf AND candle_start <= :cut AND {valid_candle_sql(session)} GROUP BY stock_symbol"),
        params).all()
    latest = {sym: _utc(ts) for sym, ts in old if sym}
    new = session.execute(
        text(f"SELECT stock_symbol, candle_start FROM {CANDLE_TABLE} WHERE timeframe = :tf "
             f"AND candle_start > :cut AND candle_start <= :as_of AND {valid_candle_sql(session)}"), params).all()
    if new:
        df = pd.DataFrame(new, columns=["stock_symbol", "candle_start"])
        df["candle_start"] = _utc_series(df["candle_start"])
        done = filter_completed_candles(df, timeframe, as_of)
        for sym, ts in done.groupby("stock_symbol")["candle_start"].max().items():
            latest[sym] = max(ts, latest.get(sym, ts))
    return latest


def get_processed_candles(session: Session, timeframe: str) -> dict[str, pd.Timestamp]:
    """candle_start already stored in technical_indicators per symbol."""
    rows = session.execute(
        text(f"SELECT stock_symbol, MAX(candle_start) FROM {INDICATOR_TABLE} "
             "WHERE timeframe = :tf GROUP BY stock_symbol"),
        {"tf": timeframe},
    ).all()
    return {sym: _utc(ts) for sym, ts in rows if ts is not None}


def stale_scan_floor(timeframe: str, as_of: datetime, lookback: int = LOOKBACK) -> datetime:
    """Oldest candle_start worth scanning for a correction: comfortably BEFORE the start of the calculation window.

    The window is the newest ``lookback`` candles, i.e. about lookback / candles-per-day trading days. Trading
    days are ~5 of 7 calendar days and holidays cluster, so 1.6x + 10 days of margin is used. This only bounds the
    SQL scan (index-friendly); it never narrows the window below ``lookback`` candles.
    """
    per_day = _CANDLES_PER_DAY.get(timeframe, 1)
    days = math.ceil(lookback / per_day * 1.6) + 10
    return as_of - timedelta(days=days)


def find_stale_symbols(session: Session, timeframe: str, as_of: Optional[datetime] = None,
                       lookback: int = LOOKBACK) -> set[str]:
    """Symbols whose stored indicator row was calculated from source candles that have SINCE changed.

    The check covers EVERY candle of the actual calculation window (the newest ``lookback`` valid candles at or
    before the stored row's candle), not an arbitrary number of calendar days: a correction 15 days (or 15 weeks)
    old that is still inside the window is found. A source candle counts as changed when its ``updated_at`` is
    later than the version the row was calculated from:

    * with the optional ``source_updated_at`` column: that recorded source version (immune to clock skew);
    * otherwise: the indicator row's own ``updated_at`` (which the engine sets from the DATABASE clock taken
      before the candles were read).

    With ``source_candle_count`` present, a window whose candle COUNT differs from the recorded one (a back-fill
    or a deleted candle) is also stale. Inserts of newer candles are handled by the normal watermark logic.
    """
    repo = get_repo()
    ref = "COALESCE(i.source_updated_at, i.updated_at)" if repo.has_source_cols else "i.updated_at"
    count_check = ""
    if repo.has_source_cols:
        count_check = (" OR (i.source_candle_count IS NOT NULL AND i.source_candle_count <> "
                       "(SELECT COUNT(*) FROM win w2 WHERE w2.stock_symbol = i.stock_symbol AND w2.rn <= :lookback))")
    as_of = as_of or now_npt()
    params = {"tf": timeframe, "lookback": lookback,
              "floor": _db_param(session, stale_scan_floor(timeframe, as_of, lookback))}
    rows = session.execute(text(f"""
        WITH win AS (
            SELECT c.stock_symbol, c.candle_start, c.updated_at,
                   DENSE_RANK() OVER (PARTITION BY c.stock_symbol ORDER BY c.candle_start DESC) AS rn
            FROM {CANDLE_TABLE} c
            JOIN {INDICATOR_TABLE} i0 ON i0.stock_symbol = c.stock_symbol AND i0.timeframe = c.timeframe
            WHERE c.timeframe = :tf AND c.candle_start >= :floor AND c.candle_start <= i0.candle_start
              AND {valid_candle_sql(session, "c")}
        )
        SELECT i.stock_symbol FROM {INDICATOR_TABLE} i
        WHERE i.timeframe = :tf AND (
            EXISTS (SELECT 1 FROM win w WHERE w.stock_symbol = i.stock_symbol AND w.rn <= :lookback
                    AND w.updated_at > {ref}){count_check})"""), params).scalars().all()
    return {r for r in rows if r}


def _clean_number(v: Any) -> Optional[float]:
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if (math.isnan(f) or math.isinf(f)) else round(f, 8)


def _to_record(row: pd.Series) -> dict[str, Any]:
    rec: dict[str, Any] = {
        "stock_symbol": row["stock_symbol"],
        "timeframe": row["timeframe"],
        "candle_start": pd.Timestamp(row["candle_start"]).to_pydatetime(),
    }
    for col in INDICATOR_COLUMNS:
        rec[col] = _clean_number(row[col])
    return rec


def _chunks(items: Sequence[str], size: int) -> Iterable[Sequence[str]]:
    for i in range(0, len(items), size):
        yield items[i : i + size]


def _db_now(session: Session) -> datetime:
    """DATABASE clock (not the runner's): comparable with the writer's ``updated_at`` values."""
    value = session.execute(text("SELECT clock_timestamp()")).scalar()
    return value if isinstance(value, datetime) else datetime.now(timezone.utc)


def _same_values(old: dict[str, Any], rec: dict[str, Any]) -> bool:
    """True when a stored row already holds exactly the values of ``rec`` (same candle, same indicators)."""
    try:
        if _utc(old["candle_start"]) != _utc(rec["candle_start"]):
            return False
        for col in INDICATOR_COLUMNS:
            a, b = _clean_number(old.get(col)), rec.get(col)
            if (a is None) != (b is None):
                return False
            if a is not None and not math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-8):
                return False
        return True
    except (TypeError, ValueError):
        return False


def _classify(records: Sequence[dict[str, Any]], existing: Optional[dict[str, dict[str, Any]]],
              processed: dict[str, pd.Timestamp]) -> tuple[int, int, int]:
    """(inserted, updated, unchanged). Without the stored rows, fall back to the watermark map (no 'unchanged')."""
    ins = upd = same = 0
    for r in records:
        sym = r["stock_symbol"]
        if existing is None:
            upd, ins = (upd + 1, ins) if sym in processed else (upd, ins + 1)
        elif sym not in existing:
            ins += 1
        elif _same_values(existing[sym], r):
            same += 1
        else:
            upd += 1
    return ins, upd, same


def _process_batch(repo: IndicatorRepository, timeframe: str, symbols: Sequence[str],
                   as_of: datetime, res: TimeframeResult, processed: dict[str, pd.Timestamp]) -> None:
    """Calculate + upsert one batch in ONE transaction (all-or-nothing)."""
    with SessionLocal() as session:
        try:
            records: list[dict[str, Any]] = []
            failures = insufficient = provisional = 0
            stamp = _db_now(session)               # taken BEFORE the candles are read (see IndicatorRepository.upsert)
            candles = get_candles_batch(session, symbols, timeframe, LOOKBACK, as_of)
            fetched = repo.fetch_existing(session, timeframe, symbols)
            existing = fetched if isinstance(fetched, dict) else None
            for sym in symbols:
                try:
                    out, meta = calculate_with_meta(
                        session, sym, timeframe, LOOKBACK, as_of, tail=1,
                        raw=candles.get(sym, pd.DataFrame(columns=FETCH_COLUMNS)))
                    if out.empty:
                        continue
                    rec = _to_record(out.iloc[-1])
                except SQLAlchemyError:
                    raise
                except Exception:  # noqa: BLE001 - a bad series must not stop the batch
                    logger.exception("Calculation failed for %s %s", sym, timeframe)
                    failures += 1
                    continue
                if all(rec[c] is None for c in INDICATOR_COLUMNS):
                    logger.debug("%s %s skipped: insufficient history (%d candles)", sym, timeframe, meta.history)
                    _INSUFFICIENT.add((sym, timeframe, pd.Timestamp(rec["candle_start"])))
                    insufficient += 1
                    continue
                if meta.provisional:
                    provisional += 1
                    logger.debug("%s %s provisional: %d < %d candles of history", sym, timeframe, meta.history, STABLE_CANDLES)
                rec["updated_at"] = stamp
                if getattr(repo, "has_source_cols", False) is True:
                    rec["source_updated_at"] = meta.source_updated_at
                    rec["source_candle_count"] = meta.history
                logger.debug("%s %s calculated for %s", sym, timeframe, rec["candle_start"])
                records.append(rec)
            written = repo.upsert(session, records)
            session.commit()
        except Exception:
            session.rollback()  # no partial writes
            raise
    ins, upd, same = _classify(records, existing, processed)
    res.upserted += written
    res.inserted += ins
    res.updated += upd
    res.unchanged += same
    res.provisional += provisional
    res.calc_failures += failures
    res.insufficient += insufficient


def process_timeframe(timeframe: str, as_of: datetime, recompute: bool = False,
                      stale_only: bool = False) -> TimeframeResult:
    """Process every stock for one timeframe.

    By default only symbols with a new completed candle are processed.
    ``stale_only`` adds the symbols whose source candles (anywhere in their calculation window) were written or
    corrected after their indicator row was calculated.
    ``recompute`` redoes all of them (picks up corrected / backfilled candles).
    """
    result = TimeframeResult(timeframe)
    repo = get_repo()

    def scan() -> tuple[dict[str, pd.Timestamp], dict[str, pd.Timestamp], set[str]]:
        with SessionLocal() as s:
            stale = find_stale_symbols(s, timeframe, as_of, LOOKBACK) if stale_only and not recompute else set()
            return find_latest_completed(s, timeframe, as_of), get_processed_candles(s, timeframe), stale

    latest, processed, stale = retry_db(scan, f"scan {timeframe}")
    result.candidates = len(latest)
    result.latest_candle = max(latest.values()) if latest else None
    pending = sorted(
        sym for sym, ts in latest.items()
        if recompute or sym in stale or ((sym not in processed or processed[sym] < ts)
                                         and (sym, timeframe, ts) not in _INSUFFICIENT)
    )
    result.pending = len(pending)
    result.corrections = sum(1 for sym in pending if sym in stale)
    logger.info("[%s] DB read: newest completed candle for %d symbol(s), %d stored indicator row(s), "
                "%d corrected-source, %d pending", timeframe, result.candidates, len(processed), len(stale), len(pending))
    if not pending:
        logger.info("[%s] no new completed candles (symbols=%d); nothing to write", timeframe, result.candidates)
        return result

    def run(batch: Sequence[str]) -> None:
        retry_db(lambda: _process_batch(repo, timeframe, batch, as_of, result, processed),
                 f"batch {timeframe}[{batch[0]}..{batch[-1]}]")

    for batch in _chunks(pending, BATCH_SIZE):
        try:
            run(batch)
        except Exception as exc:  # noqa: BLE001 - one failed batch must not stop the cycle
            logger.exception("[%s] batch %s..%s rolled back", timeframe, batch[0], batch[-1])
            if _is_transient(exc):
                result.failed_batches += 1  # DB unavailable: next cycle picks these up
                continue
            for sym in batch:  # isolate the bad symbol so the others are still saved
                try:
                    run([sym])
                except Exception:  # noqa: BLE001
                    result.calc_failures += 1
                    logger.exception("[%s] FAILED symbol %s", timeframe, sym)
    return result


def run_cycle(timeframes: Sequence[str], as_of: Optional[datetime] = None,
              force: bool = False, recompute: bool = False, stale_only: bool = False) -> list[TimeframeResult]:
    """Run one processing cycle for the given timeframes (trading-day gated).

    The timeframes of ONE call run one after another; each is guarded by its own per-timeframe lock, so concurrent
    calls for DIFFERENT timeframes (the 15m and 1h workers of a shared boundary) run in parallel while two calls for
    the SAME timeframe are serialised. A failing timeframe never stops or poisons the others.
    """
    as_of = as_of or now_npt()
    if not force and not is_trading_day(as_of.astimezone(NPT).date()):
        logger.info("Skipping %s: %s is not a trading day", list(timeframes), as_of.date())
        return []
    results: list[TimeframeResult] = []
    for tf in timeframes:
        started = time_module.monotonic()
        try:
            with _timeframe_lock(tf):
                r = process_timeframe(tf, as_of, recompute, stale_only)
        except Exception:  # noqa: BLE001 - one timeframe must not block the others
            logger.exception("[%s] timeframe failed", tf)
            r = TimeframeResult(tf, failed_batches=1)
        results.append(r)
        logger.info(
            "[%s] CYCLE as_of=%s candle=%s symbols=%d pending=%d skipped=%d | DB write: ok=%d (inserted=%d "
            "updated=%d unchanged=%d, committed) corrections=%d provisional=%d insufficient_history=%d "
            "calc_failures=%d failed_batches=%d (%.1fs)",
            tf, as_of.strftime("%Y-%m-%d %H:%M:%S%z"),
            r.latest_candle.tz_convert(NPT).strftime("%Y-%m-%d %H:%M") if r.latest_candle is not None else "-",
            r.candidates, r.pending, r.skipped, r.upserted, r.inserted, r.updated, r.unchanged, r.corrections,
            r.provisional, r.insufficient, r.calc_failures, r.failed_batches,
            time_module.monotonic() - started)
    return results


# ==========================================================================
# 8. Session engine (floorsheet-style daily lifecycle; the only scheduler)
# ==========================================================================
class LockLost(RuntimeError):
    """The advisory-lock connection died: another process may now run. Never swallowed by the stage retry logic."""


class SessionAborted(RuntimeError):
    """A sibling worker hit a fatal condition (lock lost / interrupt): this worker stops WITHOUT recording a failure,
    so its slot stays pending and is resumed by the next run. Never swallowed by the stage retry logic."""


def advisory_key(name: str) -> int:
    """Stable signed 64-bit key for pg_advisory_lock (same value in every process / Python version)."""
    return int.from_bytes(hashlib.blake2b(name.encode("utf-8"), digest_size=8).digest(), "big", signed=True)


class ProcessLock:
    """Cross-process mutual exclusion via a PostgreSQL SESSION-level advisory lock.

    ``threading.Lock`` cannot stop two GitHub Actions runs (two OS processes). This lock lives in PostgreSQL:
    held by one dedicated AUTOCOMMIT connection for the whole run, released by :meth:`release` or - if the process
    is killed or the network drops - automatically by the server when that connection ends.

    * ``acquire()`` is non-blocking (``pg_try_advisory_lock``): returns False when another run holds it.
    * ``heartbeat()`` proves the connection (and so the lock) is still alive; raises :class:`LockLost` if not.
    * A poolers in TRANSACTION mode (PgBouncer, some hosted proxies) hands out a different backend per transaction
      and makes session locks meaningless: ``acquire()`` therefore verifies from a second connection that the lock
      really is exclusive and refuses to claim it otherwise. Use a DIRECT / session-mode connection string.
    """

    def __init__(self, name: str = LOCK_NAME, connect: Optional[Callable[[], Any]] = None, selfcheck: bool = True) -> None:
        self.name, self.key = name, advisory_key(name)
        self._connect = connect or (lambda: engine.connect().execution_options(isolation_level="AUTOCOMMIT"))
        self._selfcheck = selfcheck
        self._conn: Any = None
        self._pid: Any = None
        self._beat_at = 0.0
        self.held = False
        # The lock lives on ONE dedicated connection, and a SQLAlchemy Connection must never be used by two threads
        # at once. The scheduler thread AND both timeframe workers call heartbeat(); this guard serialises them.
        self._guard = threading.RLock()

    def acquire(self) -> bool:
        conn = self._connect()
        try:
            got = bool(conn.execute(text("SELECT pg_try_advisory_lock(:k)"), {"k": self.key}).scalar())
            if not got:
                conn.close()
                return False
            self._pid = conn.execute(text("SELECT pg_backend_pid()")).scalar()
            if self._selfcheck and not self._verify_exclusive():
                conn.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": self.key})
                conn.close()
                raise RuntimeError("advisory locks are not exclusive on this connection path (transaction-mode pooler?). "
                                   "Use a direct / session-mode DATABASE_URL, or pass --no-lock and serialise runs "
                                   "with the GitHub Actions `concurrency:` group instead.")
        except BaseException:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass
            raise
        self._conn, self.held, self._beat_at = conn, True, time_module.monotonic()
        logger.info("LOCK acquired %r (key=%d, backend pid=%s)", self.name, self.key, self._pid)
        return True

    def _verify_exclusive(self) -> bool:
        """A SECOND connection must NOT be able to take the lock we just took."""
        other = self._connect()
        try:
            stolen = bool(other.execute(text("SELECT pg_try_advisory_lock(:k)"), {"k": self.key}).scalar())
            if stolen:
                other.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": self.key})
            return not stolen
        finally:
            other.close()

    def heartbeat(self, force: bool = False) -> None:
        """Cheap liveness probe, at most every LOCK_HEARTBEAT_SECONDS. Raises LockLost when the lock is gone."""
        with self._guard:
            if not self.held:
                return
            if not force and time_module.monotonic() - self._beat_at < LOCK_HEARTBEAT_SECONDS:
                return
            try:
                pid = self._conn.execute(text("SELECT pg_backend_pid()")).scalar()
            except Exception as exc:  # noqa: BLE001
                self.held = False
                raise LockLost(f"advisory-lock connection lost ({type(exc).__name__}); another run may have started") from exc
            if pid != self._pid:
                self.held = False
                raise LockLost(f"advisory-lock backend changed ({self._pid} -> {pid}); the lock is no longer held")
            self._beat_at = time_module.monotonic()

    def release(self) -> None:
        with self._guard:
            conn, self._conn = self._conn, None
            was_held, self.held = self.held, False
        if conn is None:
            return
        try:
            if was_held:
                conn.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": self.key})
                logger.info("LOCK released %r", self.name)
        except Exception:  # noqa: BLE001 - closing the connection releases it anyway
            logger.warning("LOCK explicit unlock failed; closing the connection releases the lock", exc_info=True)
        finally:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass

    def __enter__(self) -> "ProcessLock":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.release()


class Probe(str, Enum):
    """Result of ONE read-only market-day check of market_candles."""
    TODAY_FOUND = "today_found"                  # a valid candle dated today (NPT) exists
    NO_TODAY = "no_candle_dated_today"           # query fine: nothing of today
    FAILED = "check_failed"                      # DB error: says NOTHING about trading


class DayStatus(str, Enum):
    UNKNOWN = "unknown"
    TRADING = "trading_day"
    NO_TRADING = "no_trading_data_day"


class Readiness(str, Enum):
    """Is the candle window a scheduled slot expects safe to calculate on?"""
    READY = "ready"                    # candles present, count stable, coverage plausible
    GROWING = "growing"                # candle count still changing between polls: the writer is mid-way
    PARTIAL = "partial"                # far fewer symbols than the previous window: probably incomplete
    NO_TRADES = "no_trades_window"     # nothing for this window but LATER candles exist: the writer moved on
    NOT_GENERATED = "not_generated"    # nothing yet and no later candle: not written yet / writer failure
    UNKNOWN = "unknown"                # the check itself failed (database): says nothing about the data


@dataclass(frozen=True)
class SlotCounts:
    """Raw facts read from market_candles for one slot's window."""
    count: int                         # distinct symbols with a valid candle in the expected window
    baseline: Optional[int]            # same for the PREVIOUS window of this timeframe (None = not applicable)
    newer_exists: bool                 # a candle of this timeframe exists AFTER the window
    last_update: Optional[datetime] = None   # newest updated_at inside the window (daily post-close check)


def classify_readiness(counts: SlotCounts, previous_count: Optional[int] = None,
                       min_coverage: float = READY_MIN_COVERAGE) -> Readiness:
    """Pure decision (unit-tested). ``previous_count`` = count seen on the previous poll of the SAME window.

    * No candle: ``NO_TRADES`` only when a later candle proves the writer already moved past the window,
      otherwise ``NOT_GENERATED``. (A genuinely empty LAST window of the day cannot be told apart from a writer
      failure from candles alone; it stays NOT_GENERATED.)
    * Candles present but fewer than ``min_coverage`` x the previous window's symbols: ``PARTIAL``.
    * Count differs from the previous poll: ``GROWING`` (wait until two consecutive polls agree).
    """
    if counts.count <= 0:
        return Readiness.NO_TRADES if counts.newer_exists else Readiness.NOT_GENERATED
    if counts.baseline and counts.count < min_coverage * counts.baseline:
        return Readiness.PARTIAL
    if previous_count is not None and previous_count != counts.count:
        return Readiness.GROWING
    return Readiness.READY


# Ledger results that end a slot for the day. "failed" (retry pending) and "no_trading" are NOT final.
FINAL_RESULTS = frozenset({"ok", "caught_up", "coalesced", "skipped", "failed_final"})


class SessionState:
    """Stage ledger of ONE trading day, persisted as an atomically replaced JSON file.

    PostgreSQL stays the source of truth (a candle is processed only when newer than the stored indicator row),
    so a missing / corrupt / stale ledger only costs a cheap replay, never wrong data.
    """
    VERSION = 1

    def __init__(self, path: Optional[Path], day: date) -> None:
        self.path = Path(path) if path else None
        self.day = day
        self.stages: dict[str, dict[str, Any]] = {}
        # Scheduler-level protection: the 15m and 1h workers mark their own slots concurrently. mark() (mutate +
        # persist) and save() (serialise + atomic replace) must not interleave, or json.dumps could see a dict that
        # changes size, or two writers could replace the file out of order.
        self._lock = threading.RLock()

    @classmethod
    def load(cls, path: Optional[Path], day: date) -> "SessionState":
        st = cls(path, day)
        if st.path is None or not st.path.exists():
            return st
        try:
            data = json.loads(st.path.read_text(encoding="utf-8"))
            if data.get("version") != cls.VERSION or data.get("day") != day.isoformat():
                logger.info("STATE ledger %s belongs to %s, starting a fresh ledger for %s",
                            st.path, data.get("day"), day)
                return st
            st.stages = dict(data.get("stages") or {})
        except Exception as exc:  # noqa: BLE001 - a bad ledger must never stop the session
            logger.warning("STATE ledger %s unreadable (%s: %s); starting fresh (PostgreSQL watermarks keep this safe)",
                           st.path, type(exc).__name__, exc)
            return st
        # init runs on EVERY process start; a recorded "no trading" outcome is re-checked after a restart.
        st.stages.pop("init", None)
        for key in [k for k, v in st.stages.items() if v.get("result") == "no_trading"]:
            st.stages.pop(key)
        return st

    def get(self, key: str) -> dict[str, Any]:
        return self.stages.get(key) or {}

    def is_final(self, key: str) -> bool:
        return self.get(key).get("result") in FINAL_RESULTS

    def attempts(self, key: str) -> int:
        return int(self.get(key).get("attempts", 0))

    def retry_at(self, key: str) -> Optional[datetime]:
        raw = self.get(key).get("retry_at")
        return datetime.fromisoformat(raw) if raw else None

    def mark(self, key: str, result: str, when: datetime, attempts: Optional[int] = None,
             retry_at: Optional[datetime] = None, **detail: Any) -> None:
        with self._lock:
            entry: dict[str, Any] = {"result": result, "at": when.isoformat(),
                                     "attempts": self.attempts(key) if attempts is None else attempts}
            if retry_at is not None:
                entry["retry_at"] = retry_at.isoformat()
            entry.update({k: v for k, v in detail.items() if v is not None})
            self.stages[key] = entry
            self.save()

    def save(self) -> None:
        with self._lock:
            self._save_locked()

    def _save_locked(self) -> None:
        if self.path is None:
            return
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            payload = json.dumps({"version": self.VERSION, "day": self.day.isoformat(), "stages": self.stages},
                                 indent=1, sort_keys=True)
            fd, tmp = tempfile.mkstemp(prefix=self.path.name + ".", suffix=".tmp", dir=str(self.path.parent))
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as fh:
                    fh.write(payload)
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(tmp, self.path)       # atomic: readers see the old or the new file, never half of one
            except BaseException:
                try:
                    os.unlink(tmp)
                except OSError:
                    pass
                raise
        except Exception as exc:  # noqa: BLE001
            logger.warning("STATE could not save ledger %s: %s: %s", self.path, type(exc).__name__, exc)


class RealClock:
    def now(self) -> datetime:
        return now_npt()

    def sleep(self, seconds: float) -> None:
        time_module.sleep(max(seconds, 0))

    # Concurrent workers share the one real wall clock: nothing to fork or join.
    def fork(self) -> "RealClock":
        return self

    def join(self, branches: Sequence[Any]) -> None:
        return None


class SimulatedClock:
    """Virtual NPT time for tests and ``--simulate-clock``: sleeping advances it instantly."""

    def __init__(self, start: datetime) -> None:
        self._t = start.astimezone(NPT) if start.tzinfo else start.replace(tzinfo=NPT)
        self._lock = threading.Lock()

    def now(self) -> datetime:
        with self._lock:
            return self._t

    def sleep(self, seconds: float) -> None:
        with self._lock:
            self._t += timedelta(seconds=max(seconds, 0))

    # Virtual time has no wall clock to share. When two timeframe workers run "at the same time", each one gets its
    # OWN branch of the virtual clock (so one worker's sleeping does not advance the other's time), and the parent
    # clock continues from the later of the branches once all workers have finished: exactly what real concurrent
    # execution looks like on a real clock, but deterministic.
    def fork(self) -> "SimulatedClock":
        return SimulatedClock(self.now())

    def join(self, branches: Sequence[Any]) -> None:
        with self._lock:
            self._t = max([self._t, *(b.now() for b in branches)])


@dataclass
class SessionStats:
    cycles: int = 0
    pending: int = 0
    written: int = 0
    insufficient: int = 0
    calc_failures: int = 0
    failed_batches: int = 0
    # Worker-level protection: both timeframe workers add their results here. ``+=`` on an attribute is a
    # read-modify-write and is NOT atomic, so every update happens under this lock.
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False, compare=False)

    def add(self, results: Sequence[TimeframeResult]) -> None:
        with self._lock:
            for r in results:
                self.cycles += 1
                self.pending += r.pending
                self.written += r.upserted
                self.insufficient += r.insufficient
                self.calc_failures += r.calc_failures
                self.failed_batches += r.failed_batches


@dataclass
class SessionResult:
    status: str            # completed | degraded | no_trading | too_early
    exit_code: int
    detail: str = ""


def gh_annotation(level: str, title: str, message: str) -> None:
    """GitHub Actions annotation (visible on the run summary page); a no-op elsewhere."""
    if os.environ.get("GITHUB_ACTIONS") == "true":
        print(f"::{level} title={title}::{message}", flush=True)


def gh_step_summary(lines: Sequence[str]) -> None:
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not path:
        return
    try:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write("\n".join(lines) + "\n")
    except OSError:
        pass


class SignalSession:
    """ONE controlled daily session: init -> 15m / 1h ticks (each only after its candle COMPLETED; the 15m and 1h tick
    of a shared boundary run concurrently) -> market-day confirmation -> daily (after the close) -> wrap-up
    (+ verification) -> idle / exit.
    Restart-safe: see the module docstring. There is NO pre-market / pre-session calculation."""

    def __init__(self, clock: Any = None, state_path: Optional[Path] = STATE_PATH, single_day: bool = False,
                 force: bool = False, settle: Optional[int] = None) -> None:
        # Per-thread context of the timeframe workers (own clock branch, own readiness details). MUST exist before
        # ``self.clock`` / ``self.last_ready`` are assigned: both are thread-aware properties.
        self._tls = threading.local()
        self.clock = clock or RealClock()
        self.state_path = state_path
        self.single_day = single_day
        self.force = force
        self.settle = settle
        self.state = SessionState(None, self.clock.now().date())
        self.stats = SessionStats()
        self.day = DayStatus.UNKNOWN
        self.verdict: Optional[str] = None
        self.verdict_detail = ""
        self.last_ready = {}
        self.lock: Optional[ProcessLock] = None      # set by run_engine; heartbeat keeps the DB lock honest
        # ---- scheduler-level protection (see "Locking architecture" in the module docstring) -------------------
        self._sched_lock = threading.Lock()          # guards _inflight (duplicate-slot prevention)
        self._inflight: set[str] = set()             # slot keys that are executing right now
        self._day_lock = threading.Lock()            # guards the market-day status (workers may both probe)
        self._abort = threading.Event()              # set when a worker hit LockLost / an interrupt: siblings stop

    # ---- thread-aware state ---------------------------------------------------------------------------------------
    @property
    def clock(self) -> Any:
        """The session clock. Inside a timeframe worker this is that worker's own branch (see SimulatedClock.fork)."""
        branch = getattr(self._tls, "clock", None)
        return branch if branch is not None else self._clock

    @clock.setter
    def clock(self, value: Any) -> None:
        self._clock = value

    @property
    def last_ready(self) -> dict[str, Any]:
        """Readiness details of the slot THIS thread is executing (never shared between concurrent workers)."""
        return self._tls.__dict__.setdefault("last_ready", {})

    @last_ready.setter
    def last_ready(self, value: dict[str, Any]) -> None:
        self._tls.last_ready = value

    def _beat(self) -> None:
        if self.lock is not None:
            self.lock.heartbeat()               # thread-safe: ProcessLock serialises use of its one connection

    def _check_abort(self) -> None:
        if self._abort.is_set():
            raise SessionAborted("a sibling worker stopped the session (lock lost / interrupt)")

    # ---- hooks (overridden by unit tests; the defaults talk to PostgreSQL) ------------------------------------
    def health_check(self) -> None:
        for attempt in range(1, DB_RETRIES + 1):
            if check_database_connection():
                break
            logger.warning("DB health check: database unreachable (attempt %d/%d)", attempt, DB_RETRIES)
            self.clock.sleep(DB_RETRY_DELAY * attempt)
        else:
            raise RuntimeError("Database unreachable at initialisation")
        with SessionLocal() as s:
            problems = verify_schema(s)
        if problems:
            raise RuntimeError(f"Schema problems: {problems}")
        get_repo(force_new=True)
        self.resolve_timeframes()
        logger.info("DB health check OK: schema verified, UPSERT strategy detected, timeframes=%s",
                    list(active_timeframes()))

    def resolve_timeframes(self) -> None:
        """Inspect the timeframe values really stored and pick ONE daily alias (never process a logical series twice)."""
        def query() -> dict[str, Any]:
            with SessionLocal() as s:
                rows = s.execute(text(f"SELECT timeframe, MAX(candle_start) FROM {CANDLE_TABLE} "
                                      "WHERE timeframe = ANY(:t) GROUP BY timeframe"), {"t": list(DAILY_ALIASES)}).all()
                return {tf: _utc(ts) for tf, ts in rows if ts is not None}
        newest = retry_db(query, "resolve daily timeframe")
        chosen = resolve_daily_timeframes(newest.keys(), newest, os.getenv("SIGNAL_DAILY_TIMEFRAME") or None)
        if len(newest) > 1:
            logger.warning("TIMEFRAME both %s exist in %s; processing ONLY %s (set SIGNAL_DAILY_TIMEFRAME to override). "
                           "Rows stored under the other alias are left untouched.", sorted(newest), CANDLE_TABLE, chosen)
        set_daily_timeframes(chosen)

    def probe_market_day(self, today: date) -> Probe:
        """Read-only: does market_candles hold a valid candle dated today (NPT)?"""
        def query() -> bool:
            with SessionLocal() as s:
                params = {"lo": _db_param(s, at(today, time(0, 0))),
                          "hi": _db_param(s, at(today + timedelta(days=1), time(0, 0)))}
                return s.execute(text(
                    f"SELECT 1 FROM {CANDLE_TABLE} WHERE candle_start >= :lo AND candle_start < :hi "
                    "AND close > 0 LIMIT 1"), params).first() is not None
        try:
            found = retry_db(query, "market-day probe")
        except Exception:  # noqa: BLE001
            logger.exception("DB market-day probe failed (says nothing about trading)")
            return Probe.FAILED
        return Probe.TODAY_FOUND if found else Probe.NO_TODAY

    def read_slot_counts(self, slot: Slot) -> SlotCounts:
        """Read-only facts about the candle window this slot expects (one round trip).

        Intraday: the candle that STARTS exactly at ``slot.candle_start`` (the grid is fixed by the writer),
        the previous window as coverage baseline, and whether any LATER candle exists (writer progressed).
        Daily: any valid daily candle dated today (NPT), plus its newest ``updated_at``.
        """
        assert slot.candle_start is not None
        tfs = list(slot.timeframes)

        def query() -> SlotCounts:
            with SessionLocal() as s:
                valid = valid_candle_sql(s)
                if slot.stage == "daily":
                    day = slot.candle_start.date()
                    params = {"tfs": tfs, "lo": _db_param(s, at(day, time(0, 0))),
                              "hi": _db_param(s, at(day + timedelta(days=1), time(0, 0)))}
                    row = s.execute(text(
                        f"SELECT COUNT(DISTINCT stock_symbol), MAX(updated_at) FROM {CANDLE_TABLE} "
                        f"WHERE timeframe = ANY(:tfs) AND candle_start >= :lo AND candle_start < :hi AND {valid}"),
                        params).first()
                    return SlotCounts(int(row[0] or 0), None, False, row[1])
                length = _TIMEFRAME_LENGTH[slot.timeframes[0]].to_pytimedelta()
                cs = slot.candle_start
                params = {"tfs": tfs, "cs": _db_param(s, cs), "prev": _db_param(s, cs - length),
                          "nxt": _db_param(s, cs + timedelta(seconds=1))}
                row = s.execute(text(
                    f"SELECT (SELECT COUNT(DISTINCT stock_symbol) FROM {CANDLE_TABLE} "
                    f"         WHERE timeframe = ANY(:tfs) AND candle_start = :cs AND {valid}), "
                    f"       (SELECT COUNT(DISTINCT stock_symbol) FROM {CANDLE_TABLE} "
                    f"         WHERE timeframe = ANY(:tfs) AND candle_start = :prev AND {valid}), "
                    f"       EXISTS (SELECT 1 FROM {CANDLE_TABLE} WHERE timeframe = ANY(:tfs) "
                    f"               AND candle_start >= :nxt AND {valid})"), params).first()
                return SlotCounts(int(row[0] or 0), int(row[1] or 0) or None, bool(row[2]), None)
        return retry_db(query, f"slot counts {slot.key}")

    def candle_ready(self, slot: Slot) -> bool:
        """Compatibility hook: True when the expected window is READY (or provably empty: the writer moved on)."""
        counts = self.read_slot_counts(slot)
        return classify_readiness(counts) in (Readiness.READY, Readiness.NO_TRADES)

    def process(self, timeframes: Sequence[str], as_of: datetime, stale_only: bool = False) -> list[TimeframeResult]:
        return run_cycle(list(timeframes), as_of, force=True, stale_only=stale_only)

    def completeness(self, as_of: datetime) -> dict[str, dict[str, Any]]:
        """Per timeframe: symbols whose newest completed candle is NOT yet reflected in technical_indicators."""
        out: dict[str, dict[str, Any]] = {}

        def query() -> None:
            with SessionLocal() as s:
                for tf in active_timeframes():
                    latest = find_latest_completed(s, tf, as_of)
                    processed = get_processed_candles(s, tf)
                    behind = sorted(sym for sym, ts in latest.items()
                                    if (sym not in processed or processed[sym] < ts)
                                    and (sym, tf, ts) not in _INSUFFICIENT)
                    out[tf] = {"symbols": len(latest), "behind": len(behind), "sample": behind[:5]}
        retry_db(query, "completeness check")
        return out

    # ---- waiting ----------------------------------------------------------------------------------------------
    def _sleep_until(self, target: datetime, why: str = "") -> None:
        first = True
        while True:
            remaining = (target - self.clock.now()).total_seconds()
            if remaining <= 0:
                return
            if first and why and remaining > 5:
                logger.info("WAIT %s NPT for %s (%.0f min)", target.astimezone(NPT).strftime("%H:%M:%S"), why,
                            remaining / 60)
            first = False
            self.clock.sleep(min(remaining, SLEEP_CHUNK_SECONDS))
            self._beat()

    def _wait_candle_ready(self, slot: Slot) -> Readiness:
        """Poll until the expected window is READY (count stable on READY_STABLE_POLLS consecutive polls) or the
        window is provably empty (NO_TRADES), or SIGNAL_READY_TIMEOUT expires. Returns the LAST status; a timeout
        is logged and the caller decides (ticks continue and are caught up later, the daily stage retries)."""
        deadline = self.clock.now() + timedelta(seconds=READY_TIMEOUT_SECONDS)
        label = f"{'/'.join(slot.timeframes)} {slot.candle_start:%H:%M}-{slot.candle_end():%H:%M}"
        previous: Optional[int] = None
        stable = 0
        status = Readiness.UNKNOWN
        counts: Optional[SlotCounts] = None
        polls = 0
        while True:
            self._check_abort()
            polls += 1
            try:
                counts = self.read_slot_counts(slot)
                status = classify_readiness(counts, previous)
                # classify_readiness yields READY only when the count equals the previous poll's (or this is the
                # first poll), and GROWING when it changed, so consecutive READY polls == a stable count.
                stable = stable + 1 if status == Readiness.READY else 0
                previous = counts.count if counts.count > 0 else None   # 0 -> N is arrival, not "still growing"
                if status == Readiness.READY and stable >= READY_STABLE_POLLS:
                    break
                if status == Readiness.NO_TRADES:
                    logger.info("READY %s: no candle for this window but a later candle exists -> no-trade interval "
                                "(nothing to calculate; later candles carry the indicators)", label)
                    break
            except Exception:  # noqa: BLE001
                status = Readiness.UNKNOWN
                logger.exception("READY check failed for %s (database); says nothing about the data", label)
            if self.clock.now() >= deadline:
                logger.warning("READY %s NOT ready after %ds: status=%s count=%s baseline=%s. Processing what is complete; "
                               "the next tick / wrap-up catches up", label, READY_TIMEOUT_SECONDS, status.value,
                               getattr(counts, "count", "?"), getattr(counts, "baseline", "?"))
                break
            self.clock.sleep(READY_POLL_SECONDS)
            self._beat()
        if status == Readiness.READY:
            logger.info("READY %s: %d symbol(s) have the candle (baseline %s, %d poll(s))", label, counts.count,
                        counts.baseline if counts.baseline is not None else "-", polls)
            self._check_daily_post_close(slot, counts)
        self.last_ready = {"status": status.value, "symbols": getattr(counts, "count", None), "polls": polls}
        return status

    def _check_daily_post_close(self, slot: Slot, counts: SlotCounts) -> None:
        """The daily candle is rewritten all day; a final update BEFORE the close means it may miss the last interval."""
        if slot.stage != "daily" or counts.last_update is None:
            return
        try:
            last = _utc(counts.last_update)
        except Exception:  # noqa: BLE001
            return
        close = pd.Timestamp(at(slot.candle_start.date(), CLOSE_TIME))
        if last < close:
            msg = (f"daily candle last updated {last.tz_convert(NPT):%H:%M:%S} NPT, before the {CLOSE_TIME:%H:%M} close: "
                   "it may not include the final interval")
            if DAILY_REQUIRE_POST_CLOSE:
                raise RuntimeError(msg + " (SIGNAL_DAILY_REQUIRE_POST_CLOSE=1): will retry")
            logger.warning("READY %s", msg)

    # ---- market-day detection ---------------------------------------------------------------------------------
    def _set_day(self, status: DayStatus, why: str) -> None:
        with self._day_lock:                 # two workers may probe at once; the status is written once, consistently
            if status != self.day:
                logger.info("SESSION market day: %s -> %s (%s)", self.day.value, status.value, why)
                self.day = status

    def _probe_once(self, today: date) -> Probe:
        res = self.probe_market_day(today)
        if res == Probe.TODAY_FOUND:
            self._set_day(DayStatus.TRADING, f"a candle dated {today} exists")
        return res

    def _stage_confirm(self, slot: Slot, mode: str) -> dict[str, Any]:
        today = slot.at.date()
        if self.day == DayStatus.TRADING:
            return {"note": "already confirmed"}
        res = Probe.FAILED
        for wait in (0, *CONFIRM_RETRY_WAITS_SECONDS):
            if wait:
                self.clock.sleep(wait)
            res = self._probe_once(today)
            if res == Probe.TODAY_FOUND:
                return {"note": f"candle dated {today} found"}
            logger.info("SESSION confirmation check: %s (no candle dated %s yet); re-checking", res.value, today)
        if res == Probe.FAILED:
            logger.error("SESSION market-day confirmation could not be verified (database failure); NOT declaring a "
                         "no-trading day - ticks continue and the wrap-up decides")
            return {"note": "unverified"}
        self._set_day(DayStatus.NO_TRADING, f"no candle dated {today} in {CANDLE_TABLE} at confirmation")
        return {"result": "no_trading"}

    # ---- stages -----------------------------------------------------------------------------------------------
    def _stage_init(self, slot: Slot, mode: str) -> dict[str, Any]:
        self.health_check()
        _INSUFFICIENT.clear()
        logger.info("SESSION initialised for %s (mode=%s)", slot.at.date(), mode)
        return {}

    def _stage_tick(self, slot: Slot, mode: str) -> dict[str, Any]:
        today = slot.at.date()
        if self.day == DayStatus.UNKNOWN and not self.force:
            probe = self._probe_once(today)
            if probe == Probe.NO_TODAY:      # nothing of today in the candle table yet: nothing new can exist
                return {"result": "skipped", "note": f"no candle dated {today} yet"}
            if probe == Probe.FAILED:
                raise RuntimeError("market-day probe failed (database); will retry")
        if self.day == DayStatus.NO_TRADING:
            return {"result": "skipped", "note": "no trading data today"}
        self.last_ready = {}
        ready: Optional[Readiness] = None
        if mode == "normal" and slot.candle_start is not None:
            # never calculate before the candle has COMPLETED (guard against an early / mis-scheduled run)
            end = slot.candle_end()
            if end is not None and self.clock.now() < end:
                raise RuntimeError(f"{slot.key} started at {self.clock.now():%H:%M:%S} before its candle ends at {end:%H:%M}")
            ready = self._wait_candle_ready(slot)
        self._check_abort()
        started = time_module.monotonic()
        results = self.process(slot.timeframes, self.clock.now(), stale_only=STALE_EVERY_TICK)
        self.stats.add(results)
        self.log_execution(slot, results, ready, time_module.monotonic() - started)
        self._raise_on_failed_batches(results)
        detail: dict[str, Any] = {}
        if ready is not None:
            detail.update(ready=ready.value, ready_symbols=self.last_ready.get("symbols"))
        return detail

    def _stage_daily(self, slot: Slot, mode: str) -> dict[str, Any]:
        """Daily indicators only from the COMPLETED daily candle. Not ready -> raise, so the slot is retried
        (3 attempts) and the wrap-up gets another chance; nothing is calculated from a partial daily candle."""
        today = slot.at.date()
        if self.day == DayStatus.UNKNOWN and not self.force:
            probe = self._probe_once(today)
            if probe == Probe.NO_TODAY:
                return {"result": "skipped", "note": f"no candle dated {today}"}
            if probe == Probe.FAILED:
                raise RuntimeError("market-day probe failed (database); will retry")
        if self.day == DayStatus.NO_TRADING:
            return {"result": "skipped", "note": "no trading data today"}
        end = slot.candle_end()
        if end is not None and self.clock.now() < end:
            raise RuntimeError(f"daily stage started at {self.clock.now():%H:%M:%S} before the {end:%H:%M} close")
        self.last_ready = {}
        ready = self._wait_candle_ready(slot) if mode == "normal" else None
        if ready is not None and ready != Readiness.READY:
            raise RuntimeError(f"daily candle not ready ({ready.value}); will retry")
        self._check_abort()
        started = time_module.monotonic()
        results = self.process(slot.timeframes, self.clock.now(), stale_only=STALE_EVERY_TICK)
        self.stats.add(results)
        self.log_execution(slot, results, ready, time_module.monotonic() - started)
        self._raise_on_failed_batches(results)
        return {"ready": ready.value} if ready is not None else {}

    def log_execution(self, slot: Slot, results: Sequence[TimeframeResult], ready: Optional[Readiness],
                      duration: float) -> None:
        """ONE structured line per scheduled execution (grep EXEC): when, which candle, what happened."""
        end = slot.candle_end()
        for r in results:
            logger.info(
                "EXEC time_npt=%s tf=%s slot=%s candle=%s..%s actual_candle=%s ready=%s symbols=%d processed=%d "
                "skipped=%d failed=%d corrections=%d inserted=%d updated=%d unchanged=%d provisional=%d "
                "insufficient=%d failed_batches=%d duration=%.1fs",
                self.clock.now().strftime("%Y-%m-%d %H:%M:%S"), r.timeframe, slot.key,
                slot.candle_start.strftime("%H:%M") if slot.candle_start else "-", end.strftime("%H:%M") if end else "-",
                r.latest_candle.tz_convert(NPT).strftime("%Y-%m-%d %H:%M") if r.latest_candle is not None else "-",
                ready.value if ready is not None else "not_checked", r.candidates, r.upserted, r.skipped,
                r.calc_failures, r.corrections, r.inserted, r.updated, r.unchanged, r.provisional, r.insufficient,
                r.failed_batches, duration)

    def _stage_wrapup(self, slot: Slot, mode: str) -> dict[str, Any]:
        today = slot.at.date()
        as_of = self.clock.now()
        if self.day == DayStatus.UNKNOWN and not self.force:
            if self._probe_once(today) == Probe.NO_TODAY:
                self._set_day(DayStatus.NO_TRADING, f"still no candle dated {today} at wrap-up")
        if self.day == DayStatus.NO_TRADING:
            self.verdict, self.verdict_detail = "no_trading", "no candle dated today"
            return {"result": "skipped", "note": "no trading data today"}
        # leftovers + candles that were written / corrected after we read them (stale_only), then verify.
        # The DAILY timeframe is only included when its candle is validated (READY) or its own stage already
        # succeeded: the wrap-up must never calculate daily indicators from an unvalidated daily candle.
        tfs = list(active_timeframes())
        daily_blocked = False
        if self.state.get("daily").get("result") not in ("ok", "caught_up", "skipped"):
            dslot = next(x for x in build_day_schedule(today, self.settle) if x.stage == "daily")
            try:
                status = classify_readiness(self.read_slot_counts(dslot))
            except Exception:  # noqa: BLE001
                logger.exception("WRAPUP daily readiness check failed")
                status = Readiness.UNKNOWN
            if status != Readiness.READY:
                daily_blocked = True
                tfs = [t for t in tfs if t not in DAILY_JOB_TIMEFRAMES]
                logger.error("WRAPUP daily candle not validated (%s): daily indicators NOT calculated", status.value)
        started = time_module.monotonic()
        results = self.process(tfs, as_of, stale_only=True)
        self.stats.add(results)
        self.log_execution(slot, results, None, time_module.monotonic() - started)
        report = self.completeness(as_of)
        behind = sum(v["behind"] for v in report.values())
        for tf, v in report.items():
            logger.info("WRAPUP %-5s symbols=%d behind=%d%s", tf, v["symbols"], v["behind"],
                        f" sample={v['sample']}" if v["behind"] else "")
        missed = self.missed_slots(slot.at.date())
        if missed:
            logger.warning("WRAPUP scheduled slots that did not complete normally: %s "
                           "(PostgreSQL watermarks above are the source of truth for what is still missing)",
                           ", ".join(f"{k}={v}" for k, v in missed.items()))
        failed_slots = [k for k in ("daily",) if self.state.get(k).get("result") == "failed_final"]
        if behind or failed_slots or daily_blocked:
            self.verdict = "degraded"
            self.verdict_detail = (f"{behind} symbol(s) behind after wrap-up; failed stages={failed_slots or '-'}"
                                   + ("; daily candle not validated" if daily_blocked else ""))
        else:
            self.verdict, self.verdict_detail = "completed", "all timeframes up to date"
        s = self.stats
        logger.log(logging.ERROR if self.verdict == "degraded" else logging.INFO,
                   "WRAPUP %s: %s | cycles=%d written=%d insufficient=%d calc_failures=%d failed_batches=%d",
                   self.verdict.upper(), self.verdict_detail, s.cycles, s.written, s.insufficient,
                   s.calc_failures, s.failed_batches)
        self._raise_on_failed_batches(results)
        return {"verdict": self.verdict}

    def missed_slots(self, day: date) -> dict[str, str]:
        """Calculation slots (ticks / daily) of ``day`` whose ledger result is not a plain success. Informational:
        a coalesced / failed tick is not data loss (the watermark logic computes the newest completed candle)."""
        out: dict[str, str] = {}
        for slot in build_day_schedule(day, self.settle):
            if slot.stage in ("tick", "daily"):
                result = self.state.get(slot.key).get("result")
                if result not in ("ok", "caught_up"):
                    out[slot.key] = result or "never_ran"
        return out

    def _stage_idle(self, slot: Slot, mode: str) -> dict[str, Any]:
        logger.info("SESSION idle: daily processing finished; next wake %s NPT", WAKE_TIME.strftime("%H:%M"))
        return {}

    @staticmethod
    def _raise_on_failed_batches(results: Sequence[TimeframeResult]) -> None:
        failed = sum(r.failed_batches for r in results)
        if failed:
            raise RuntimeError(f"{failed} batch(es) rolled back (database unavailable); will retry")

    # ---- execution --------------------------------------------------------------------------------------------
    def _claim(self, slot: Slot) -> bool:
        """Scheduler-level duplicate guard: a slot that is executing right now, or already finished for the day,
        cannot be started again (by a second thread, a re-entrant call or a stale plan)."""
        with self._sched_lock:
            if slot.key in self._inflight or self.state.is_final(slot.key):
                return False
            self._inflight.add(slot.key)
            return True

    def _unclaim(self, slot: Slot) -> None:
        with self._sched_lock:
            self._inflight.discard(slot.key)

    def _execute(self, slot: Slot, mode: str) -> None:
        now = self.clock.now()
        if mode == "coalesced":
            self.state.mark(slot.key, "coalesced", now)
            logger.info("RECOVERY %s coalesced into the newest %s tick (the watermark covers every candle since)",
                        slot.key, slot.timeframes[0])
            return
        if not self._claim(slot):
            logger.warning("DUPLICATE %s is already running or finished; second start ignored", slot.key)
            return
        try:
            self._run_slot(slot, mode, now)
        finally:
            self._unclaim(slot)

    def _run_slot(self, slot: Slot, mode: str, now: datetime) -> None:
        attempt = self.state.attempts(slot.key) + 1
        late = (now - slot.at).total_seconds()
        logger.info("STAGE START %s mode=%s attempt=%d due=%s late=%.0fs", slot.describe(), mode, attempt,
                    slot.at.strftime("%H:%M:%S"), late)
        if mode in ("catch_up", "late"):
            logger.info("RECOVERY %s handled %.0fs after its slot (catch-up)", slot.key, late)
        t0 = time_module.monotonic()
        try:
            detail = getattr(self, f"_stage_{slot.stage}")(slot, mode)
        except (KeyboardInterrupt, LockLost, SessionAborted):
            raise
        except Exception as exc:  # noqa: BLE001 - one failed stage must not stop the session
            logger.exception("STAGE FAIL %s (attempt %d/%d)", slot.key, attempt, SLOT_MAX_ATTEMPTS)
            if attempt >= SLOT_MAX_ATTEMPTS:
                self.state.mark(slot.key, "failed_final", self.clock.now(), attempts=attempt,
                                error=f"{type(exc).__name__}: {exc}"[:300])
                logger.error("STAGE GIVE UP %s after %d attempts; later ticks / the wrap-up still cover the data",
                             slot.key, attempt)
            else:
                retry = self.clock.now() + timedelta(seconds=SLOT_RETRY_DELAY_SECONDS)
                self.state.mark(slot.key, "failed", self.clock.now(), attempts=attempt, retry_at=retry,
                                error=f"{type(exc).__name__}: {exc}"[:300])
            return
        result = detail.pop("result", "caught_up" if mode in ("catch_up", "late") else "ok")
        self.state.mark(slot.key, result, self.clock.now(), attempts=attempt, **detail)
        logger.info("STAGE OK    %s result=%s (%.1fs)", slot.key, result, time_module.monotonic() - t0)

    def _run_batch(self, batch: Sequence[tuple[Slot, str]]) -> None:
        """Execute one batch of :func:`plan_batches`. Coalesced slots are only ledger marks and run inline; two or
        more real calculation slots (different timeframes) run CONCURRENTLY, a single slot runs inline."""
        runnable = []
        for slot, mode in batch:
            if mode == "coalesced":
                self._execute(slot, mode)
            else:
                runnable.append((slot, mode))
        if len(runnable) <= 1 or len({sl.timeframes[0] for sl, _ in runnable}) <= 1:
            for slot, mode in runnable:
                self._execute(slot, mode)
        else:
            self._run_concurrently(runnable)

    def _run_concurrently(self, entries: Sequence[tuple[Slot, str]]) -> None:
        """One worker thread per timeframe; slots of the SAME timeframe stay sequential inside their worker.

        * every worker owns its readiness wait, its processing cycle, its database sessions (``process_timeframe``
          opens its own ``SessionLocal()`` per batch and closes it) and its clock branch: one timeframe waiting for
          its candle never delays the other's readiness check;
        * a failure of one worker is recorded in the ledger for ITS slot only (retried independently later) and
          never cancels or corrupts the sibling;
        * only a fatal condition (LockLost, interrupt) stops the sibling too, via ``_abort``; it is re-raised here
          once every worker has finished, exactly like the sequential engine propagated it.
        """
        by_tf: dict[str, list[tuple[Slot, str]]] = {}
        for slot, mode in entries:
            by_tf.setdefault(slot.timeframes[0], []).append((slot, mode))
        base = self.clock
        branches = {tf: base.fork() if hasattr(base, "fork") else base for tf in by_tf}
        logger.info("CONCURRENT start %s", ", ".join(f"{sl.key}[{mode}]" for sl, mode in entries))
        outcomes: dict[str, Optional[BaseException]] = {}
        pool = ThreadPoolExecutor(max_workers=len(by_tf), thread_name_prefix="signal-tf")
        try:
            futures = {pool.submit(self._worker, tf, items, branches[tf]): tf for tf, items in by_tf.items()}
            waiting = set(futures)
            while waiting:
                done, waiting = wait(waiting, timeout=5.0, return_when=ALL_COMPLETED)
                for fut in done:
                    outcomes[futures[fut]] = fut.result()      # _worker never raises: it returns what went wrong
                if waiting:
                    self._beat()                               # keep the DB lock honest while workers are busy
        except BaseException:
            self._abort.set()                                  # interrupt / LockLost in the scheduler: stop workers
            raise
        finally:
            pool.shutdown(wait=True)
        if hasattr(base, "join"):
            base.join(list(branches.values()))
        fatal = [e for e in outcomes.values() if isinstance(e, (KeyboardInterrupt, LockLost))]
        if fatal:
            raise fatal[0]
        unexpected = [e for e in outcomes.values() if e is not None and not isinstance(e, SessionAborted)]
        if unexpected:
            raise unexpected[0]
        logger.info("CONCURRENT done  %s", ", ".join(sorted(by_tf)))

    def _worker(self, timeframe: str, items: Sequence[tuple[Slot, str]], clock: Any) -> Optional[BaseException]:
        """Body of one timeframe worker thread. Returns None, or the exception that ended it (never raises)."""
        self._tls.clock = clock
        self._tls.last_ready = {}
        try:
            for slot, mode in items:
                self._check_abort()
                self._execute(slot, mode)
            return None
        except (KeyboardInterrupt, LockLost) as exc:
            self._abort.set()                                  # the sibling must not keep writing after a lost lock
            return exc
        except SessionAborted as exc:
            return exc
        except Exception as exc:  # noqa: BLE001 - reported to the scheduler; the sibling is left to finish
            logger.exception("WORKER %s crashed unexpectedly", timeframe)
            return exc
        finally:
            self._tls.clock = None
            self._tls.last_ready = {}

    def _next_wake(self, slot: Slot) -> datetime:
        retry = self.state.retry_at(slot.key)
        return max(slot.at, retry) if retry else slot.at

    def run_session(self) -> SessionResult:
        """Run (or resume) today's session. Safe to call again after a crash or on a later start."""
        today = self.clock.now().date()
        self.state = SessionState.load(self.state_path, today)
        self.stats, self.day, self.verdict, self.verdict_detail = SessionStats(), DayStatus.UNKNOWN, None, ""
        self._abort.clear()
        started = self.clock.now()
        logger.info("SESSION start: date=%s now=%s NPT (%s UTC) single_day=%s force=%s ledger=%d stage(s) known",
                    today, started.strftime("%H:%M:%S"), started.astimezone(timezone.utc).strftime("%H:%M:%S"),
                    self.single_day, self.force, len(self.state.stages))
        if not self.force and not is_trading_day(today):
            logger.info("SESSION %s is a configured non-trading day (weekday filter / SIGNAL_HOLIDAYS): nothing to do", today)
            return self._finish(SessionResult("no_trading", 0, "configured non-trading day"))
        schedule = build_day_schedule(today, self.settle)
        if self.force:
            self.day = DayStatus.TRADING

        while True:
            pending = [s for s in schedule if not self.state.is_final(s.key)]
            if not pending:
                break
            if self.single_day and self.state.is_final("wrapup") and not any(s.stage == "init" for s in pending):
                for s in pending:
                    self.state.mark(s.key, "skipped", self.clock.now(), note="single-day: exit after wrap-up")
                logger.info("SESSION single-day: wrap-up done, exiting instead of waiting until %s", SLEEP_TIME.strftime("%H:%M"))
                break
            self._beat()
            now = self.clock.now()
            due = [s for s in pending if self._next_wake(s) <= now]
            if not due:
                self._sleep_until(min(self._next_wake(s) for s in pending), f"{pending[0].describe()}")
                continue
            for batch in plan_batches(plan_due(due, now)):
                self._run_batch(batch)
                if self.day == DayStatus.NO_TRADING and any(sl.stage in ("confirm", "tick") for sl, _ in batch):
                    break
            if self.day == DayStatus.NO_TRADING and self.state.get("confirm").get("result") == "no_trading":
                logger.info("SESSION no candle dated %s at %s: no trading data today; nothing more to do. Next wake %s",
                            today, NO_TRADE_DECISION.strftime("%H:%M"), WAKE_TIME.strftime("%H:%M"))
                return self._finish(SessionResult("no_trading", 0, "no candle dated today at confirmation"))

        if self.verdict == "no_trading":
            return self._finish(SessionResult("no_trading", 0, self.verdict_detail))
        if self.verdict == "degraded":
            return self._finish(SessionResult("degraded", 1, self.verdict_detail))
        if self.verdict is None:  # wrap-up ran in an earlier process: trust its recorded verdict
            recorded = self.state.get("wrapup")
            self.verdict = recorded.get("verdict") or ("completed" if recorded.get("result") in ("ok", "caught_up") else "degraded")
            self.verdict_detail = "wrap-up recorded earlier in this day's ledger"
        return self._finish(SessionResult("completed" if self.verdict == "completed" else "degraded",
                                          0 if self.verdict == "completed" else 1, self.verdict_detail))

    def _finish(self, result: SessionResult) -> SessionResult:
        s = self.stats
        logger.info("SESSION end: status=%s exit=%d | %s | cycles=%d written=%d insufficient=%d calc_failures=%d failed_batches=%d",
                    result.status, result.exit_code, result.detail, s.cycles, s.written, s.insufficient,
                    s.calc_failures, s.failed_batches)
        if result.status == "degraded":
            gh_annotation("error", "Signal calculator degraded", result.detail)
        elif result.status == "no_trading":
            gh_annotation("notice", "Signal calculator", f"No trading data today ({result.detail})")
        gh_step_summary([f"### NEPSE signal calculator - {self.state.day}", "",
                         "| status | detail | cycles | written | calc failures | failed batches |", "|---|---|---|---|---|---|",
                         f"| {result.status} | {result.detail} | {s.cycles} | {s.written} | {s.calc_failures} | {s.failed_batches} |"])
        return result

    # ---- process lifetime -------------------------------------------------------------------------------------
    def _started_too_early(self, max_wait_minutes: Optional[float]) -> bool:
        """--single-day (CI) guard: started long before the 10:25 wake -> exit instead of burning the job timeout."""
        if max_wait_minutes is None or max_wait_minutes < 0:
            return False
        now = self.clock.now()
        wake = at(now.date(), WAKE_TIME)
        lead = (wake - now).total_seconds() / 60
        if lead <= max_wait_minutes:
            return False
        msg = (f"started {now:%H:%M:%S} NPT ({now.astimezone(timezone.utc):%H:%M:%S} UTC), {lead:.0f} min before the "
               f"{WAKE_TIME:%H:%M} wake (limit {max_wait_minutes:g} min). Exiting WITHOUT waiting so the job timeout "
               f"is not consumed; start a manual run from {(wake - timedelta(minutes=max_wait_minutes)):%H:%M} NPT, "
               f"or pass --max-wait-minutes -1 to wait anyway.")
        logger.warning("SESSION %s", msg)
        gh_annotation("warning", "Signal calculator did not wait", msg)
        return True

    def run(self, max_wait_minutes: Optional[float] = MAX_WAIT_BEFORE_WAKE_MINUTES) -> int:
        """--single-day: one session, then return its exit code. Otherwise session after session."""
        if self.single_day and not self.force and self._started_too_early(max_wait_minutes):
            return 0
        while True:
            result = self.run_session()
            if self.single_day or self.force:
                return result.exit_code
            nxt = next_session_start(self.clock.now())
            logger.info("SESSION next wake %s NPT", nxt.strftime("%a %Y-%m-%d %H:%M"))
            self._sleep_until(nxt, "the next session")


_SHUTDOWN_REQUESTED = False


def install_signal_handlers() -> None:
    """GitHub cancels / times out a job with SIGINT, then SIGTERM. Both raise KeyboardInterrupt ONCE so the
    ledger and database connection are closed cleanly (every stage is saved as it finishes)."""
    def handler(signum, _frame):
        global _SHUTDOWN_REQUESTED
        if _SHUTDOWN_REQUESTED:
            return
        _SHUTDOWN_REQUESTED = True
        raise KeyboardInterrupt(f"signal {signum}")
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, handler)
        except (ValueError, OSError):   # not the main thread / unsupported platform
            pass


def log_run_context() -> None:
    """First log lines of every run: clocks in UTC and NPT, process timezone, how GitHub started the run."""
    now_u, now_n, now_local = datetime.now(timezone.utc), now_npt(), datetime.now().astimezone()
    logger.info("SESSION startup clock: UTC %s | NPT %s | process local %s (TZ=%r) - log timestamps are LOCAL time",
                now_u.strftime("%Y-%m-%d %H:%M:%S"), now_n.strftime("%Y-%m-%d %H:%M:%S"),
                now_local.strftime("%H:%M:%S%z"), os.environ.get("TZ"))
    if now_local.utcoffset() != now_n.utcoffset():
        logger.warning("SESSION process timezone offset %s differs from NPT %s: log timestamps are NOT NPT "
                       "(scheduling itself always uses NPT)", now_local.utcoffset(), now_n.utcoffset())
    env = os.environ.get
    event = env("GITHUB_EVENT_NAME")
    if not event:
        logger.info("SESSION run context: not running under GitHub Actions")
        return
    started = env("RUN_STARTED_AT")
    logger.info("SESSION run context: event=%s run_id=%s attempt=%s actor=%s ref=%s cron=%s run_started_at=%s",
                event, env("GITHUB_RUN_ID"), env("GITHUB_RUN_ATTEMPT"), env("GITHUB_ACTOR"), env("GITHUB_REF_NAME"),
                env("RUN_SCHEDULE_CRON") or "-", started or "unknown")
    if event == "schedule" and started:
        try:
            began = datetime.fromisoformat(started.replace("Z", "+00:00")).astimezone(NPT)
            delay = (began - at(began.date(), SCHEDULED_START)).total_seconds() / 60
            logger.info("SESSION scheduled run began %s NPT = %+.0f min vs the %s NPT cron", began.strftime("%H:%M:%S"),
                        delay, SCHEDULED_START.strftime("%H:%M"))
        except ValueError:
            logger.warning("SESSION could not parse RUN_STARTED_AT=%r", started)
    elif event != "schedule":
        logger.info("SESSION this is a %s run (not the scheduled cron): missed slots are caught up", event)


def acquire_run_lock(use_lock: bool, factory: Callable[[], ProcessLock] = ProcessLock) -> Optional[ProcessLock]:
    """Take the cross-process lock. Returns the held lock, or None when ``use_lock`` is False.

    Raises :class:`LockBusy` when another run holds it (the caller exits 0: that run covers the work).
    """
    if not use_lock:
        logger.warning("LOCK disabled (--no-lock): nothing stops a second process from running concurrently")
        return None
    lock = factory()
    if not retry_db(lock.acquire, "acquire advisory lock"):
        raise LockBusy(f"another process holds the advisory lock {lock.name!r}")
    return lock


class LockBusy(RuntimeError):
    """Another process already runs the engine."""


def run_engine(single_day: bool, force: bool = False, clock: Any = None, state_path: Optional[Path] = STATE_PATH,
               max_wait_minutes: Optional[float] = MAX_WAIT_BEFORE_WAKE_MINUTES, use_lock: bool = True) -> int:
    logger.info("SESSION engine: tz=%s days=%s holidays=%d tables=%s->%s lookback=%d batch=%d first_candle=%s",
                MARKET_TZ, CRON_DAYS, len(HOLIDAYS), CANDLE_TABLE, INDICATOR_TABLE, LOOKBACK, BATCH_SIZE,
                SESSION_FIRST_CANDLE.strftime("%H:%M"))
    log_run_context()
    install_signal_handlers()
    lock: Optional[ProcessLock] = None
    try:
        try:
            lock = acquire_run_lock(use_lock)
        except LockBusy as exc:
            logger.warning("LOCK %s: exiting without work (the running process covers the session; "
                           "a missed slot is caught up by the next run)", exc)
            gh_annotation("notice", "Signal calculator not started", str(exc))
            return 0
        session = SignalSession(clock=clock, state_path=state_path, single_day=single_day, force=force)
        session.lock = lock
        return session.run(max_wait_minutes)
    except KeyboardInterrupt:
        logger.info("SESSION stopped by user / signal: ledger is saved after every stage; re-run to resume")
        return 130
    except LockLost as exc:
        logger.error("LOCK LOST: %s. Stopping so two processes never write concurrently; re-run to resume.", exc)
        gh_annotation("error", "Signal calculator lost its lock", str(exc))
        return 1
    finally:
        if lock is not None:
            lock.release()
        close_database_connection()
        logger.info("SESSION engine stopped")


def data_quality_report(session: Session) -> dict[str, Any]:
    """Read-only source candle quality checks; report issues without modifying data."""
    checks = {
        "duplicate_source_keys": f"""SELECT COUNT(*) FROM (
            SELECT stock_symbol, timeframe, candle_start
            FROM {CANDLE_TABLE} GROUP BY 1,2,3 HAVING COUNT(*) > 1) q""",
        "invalid_prices": f"""SELECT COUNT(*) FROM {CANDLE_TABLE}
            WHERE open IS NULL OR high IS NULL OR low IS NULL OR close IS NULL
              OR open <= 0 OR high <= 0 OR low <= 0 OR close <= 0""",
        "negative_or_missing_volume": f"""SELECT COUNT(*) FROM {CANDLE_TABLE}
            WHERE volume IS NULL OR volume < 0""",
        "invalid_ohlc": f"""SELECT COUNT(*) FROM {CANDLE_TABLE}
            WHERE high IS NULL OR low IS NULL OR open IS NULL OR close IS NULL
              OR high < GREATEST(open, close, low)
              OR low > LEAST(open, close, high)""",
        "future_candles": f"""SELECT COUNT(*) FROM {CANDLE_TABLE}
            WHERE candle_start > :now""",
    }
    out: dict[str, Any] = {}
    now = _db_param(session, now_npt())
    for key, sql in checks.items():
        out[key] = session.execute(text(sql), {"now": now}).scalar()
    out["by_series"] = session.execute(text(f"""SELECT stock_symbol, timeframe,
        COUNT(*) AS candles, MIN(candle_start) AS first_candle, MAX(candle_start) AS latest
        FROM {CANDLE_TABLE} GROUP BY 1,2 ORDER BY 1,2""")).all()
    # Interval gaps are listed for investigation only; the engine never fills them.
    out["duplicate_timestamps"] = session.execute(text(f"""SELECT stock_symbol, timeframe,
        candle_start, COUNT(*) AS rows FROM {CANDLE_TABLE}
        GROUP BY 1,2,3 HAVING COUNT(*) > 1 ORDER BY 4 DESC LIMIT 100""")).all()
    out["interval_gaps"] = session.execute(text(f"""WITH ordered AS (
        SELECT stock_symbol, timeframe, candle_start,
               LAG(candle_start) OVER (PARTITION BY stock_symbol,timeframe ORDER BY candle_start) prev
        FROM {CANDLE_TABLE})
        SELECT stock_symbol,timeframe,prev,candle_start FROM ordered
        WHERE prev IS NOT NULL AND candle_start-prev > CASE timeframe
          WHEN '15m' THEN interval '15 minutes'
          WHEN '1h' THEN interval '1 hour'
          WHEN '1day' THEN interval '1 day'
          WHEN '1d' THEN interval '1 day' ELSE interval '0' END
        ORDER BY candle_start DESC LIMIT 100""")).all()
    return out


def print_quality_report(session: Session) -> None:
    report = data_quality_report(session)
    print("Source candle quality checks (read-only):")
    for key, value in report.items():
        if key != "by_series":
            print(f"  {key}: {value}")
    print("Series history:")
    for row in report["by_series"]:
        print(" ", row)


# ==========================================================================
# 9. Diagnostics + CLI
# ==========================================================================
def diagnose() -> None:
    """Confirm timestamp storage, candle alignment and the UPSERT constraint."""
    with SessionLocal() as s:
        print("DB session timezone:", s.execute(text("SHOW TIMEZONE")).scalar())
        col = s.execute(text(
            "SELECT data_type FROM information_schema.columns "
            "WHERE table_name = :t AND column_name = 'candle_start'"), {"t": CANDLE_TABLE}).scalar()
        print(f"{CANDLE_TABLE}.candle_start type:", col)
        print("Schema problems:", verify_schema(s) or "none")
        print("Timeframes in table:", s.execute(text(
            f"SELECT DISTINCT timeframe FROM {CANDLE_TABLE} ORDER BY 1")).scalars().all(),
            "| supported:", list(TIMEFRAMES))
        print(f"\nCandle start times in the last {RECENT_DAYS} days (Asia/Kathmandu):")
        since = _db_param(s, now_npt() - timedelta(days=RECENT_DAYS))
        rows = s.execute(text(
            f"SELECT timeframe, candle_start FROM {CANDLE_TABLE} WHERE candle_start > :since"),
            {"since": since}).all()
        seen: dict[tuple[str, str], int] = {}
        for tf, ts in rows:
            key = (tf, _utc(ts).tz_convert(NPT).strftime("%H:%M"))
            seen[key] = seen.get(key, 0) + 1
        for (tf, t), n in sorted(seen.items()):
            print(f"  {tf:>5} {t}  x{n}")
    repo = IndicatorRepository()
    print("\nUPSERT target:", repo.conflict_cols or "NONE (fallback mode; see warning above)")
    print("Today is not a configured holiday / excluded weekday:", is_trading_day(now_npt().date()),
          f"(whether it traded is decided by candles at {NO_TRADE_DECISION:%H:%M})")


# ==========================================================================
# 10. Built-in test suite (--test)
# ==========================================================================
def run_tests() -> bool:
    """Unit tests (no database) plus PostgreSQL tests when TEST_DATABASE_URL is set.

    The PostgreSQL tests use a DISPOSABLE database: they create and drop their own
    schema. Their table DDL is assumed; adjust it to match your real schema.
    """
    import statistics
    import unittest
    import uuid
    from unittest.mock import MagicMock, patch

    sc = sys.modules[__name__]
    URL = os.getenv("TEST_DATABASE_URL")
    IND = INDICATOR_COLUMNS

    # ---- independent reference implementations (plain Python) -----------------
    def ref_ema(x, n):
        out = [None] * len(x)
        if len(x) >= n:
            out[n - 1] = sum(x[:n]) / n
            for i in range(n, len(x)):
                out[i] = out[i - 1] + 2 / (n + 1) * (x[i] - out[i - 1])
        return out


    def ref_rsi(x, n=14):
        out = [None] * len(x)
        d = [b - a for a, b in zip(x, x[1:])]
        if len(d) < n:
            return out
        g = sum(max(v, 0) for v in d[:n]) / n
        l = sum(max(-v, 0) for v in d[:n]) / n
        for i in range(n, len(x)):
            if i > n:
                g = (g * (n - 1) + max(d[i - 1], 0)) / n
                l = (l * (n - 1) + max(-d[i - 1], 0)) / n
            out[i] = 100 * g / (g + l) if g + l else 50.0
        return out


    def ts(s):
        return pd.Timestamp(s, tz=sc.MARKET_TZ)


    class Maths(unittest.TestCase):
        @classmethod
        def setUpClass(cls):
            rng = np.random.default_rng(1)
            cls.p = [float(v) for v in 500 + np.cumsum(rng.normal(0, 3, 200))]
            cls.v = [float(v) for v in rng.integers(0, 9000, 200)]
            cls.r = sc.calculate_all_indicators(sc._make_candles(cls.p, cls.v))

        def same(self, col, ref):
            exp = np.array([np.nan if v is None else v for v in ref], float)
            np.testing.assert_allclose(self.r[col].to_numpy(float), exp, rtol=1e-9, atol=1e-6,
                                       equal_nan=True, err_msg=col)

        def test_ema_rsi(self):
            self.same("ema_9", ref_ema(self.p, 9))
            self.same("ema_21", ref_ema(self.p, 21))
            self.same("rsi_14", ref_rsi(self.p))

        def test_macd(self):
            line = [None if b is None else a - b
                    for a, b in zip(ref_ema(self.p, 12), ref_ema(self.p, 26))]
            sig = [None] * 25 + ref_ema(line[25:], 9)
            self.same("macd_line", line)
            self.same("macd_signal", sig)
            self.same("macd_histogram", [None if s is None else a - s for a, s in zip(line, sig)])

        def test_bollinger_and_volume(self):
            mid, up, low, avg, rv = ([None] * 200 for _ in range(5))
            for i in range(19, 200):
                w = self.p[i - 19:i + 1]
                mid[i], sd = statistics.fmean(w), statistics.pstdev(w)
                up[i], low[i] = mid[i] + 2 * sd, mid[i] - 2 * sd
                if i >= 20:
                    avg[i] = statistics.fmean(self.v[i - 20:i])
                    rv[i] = self.v[i] / avg[i] if avg[i] else None
            for col, ref in [("bb_middle", mid), ("bb_upper", up), ("bb_lower", low),
                             ("volume_sma_20", avg), ("rvol_20", rv)]:
                self.same(col, ref)

        def test_no_future_leakage(self):
            part = sc.calculate_all_indicators(sc._make_candles(self.p[:90], self.v[:90]))
            pd.testing.assert_frame_equal(part, self.r.iloc[:90])

        def test_insufficient_history(self):
            r = sc.calculate_all_indicators(sc._make_candles(self.p[:8], self.v[:8]))
            self.assertTrue(r[sc.INDICATOR_COLUMNS].isna().all().all())

        def test_zero_window_after_large_volumes(self):
            r = sc.calculate_rvol(pd.Series([123456789.37] * 25 + [0.0] * 20 + [50.0]))
            self.assertTrue(math.isnan(r.rvol_20.iloc[-1]))

        def test_mixed_series_rejected(self):
            df = sc._make_candles([1, 2], [1, 1])
            df.loc[1, "stock_symbol"] = "B"
            with self.assertRaises(ValueError):
                sc.calculate_all_indicators(df)

        def test_built_in_self_test(self):
            with patch("builtins.print"):
                self.assertTrue(sc.run_self_test())


    class Cleaning(unittest.TestCase):
        def test_missing_volume_bad_close_duplicates_order(self):
            df = sc._make_candles([10, 11, 12, 0], [5, None, 7, 1])
            out = sc._clean_candles(pd.concat([df.iloc[::-1], df.iloc[[0]]]))
            self.assertEqual(len(out), 3)
            self.assertTrue(out.candle_start.is_monotonic_increasing)
            self.assertTrue(math.isnan(out.volume.iloc[1]))

        def test_naive_timestamps(self):
            s = pd.Series([datetime(2026, 11, 27, 11, 0)])
            with patch.object(sc, "NAIVE_TZ", "Asia/Kathmandu"):
                self.assertEqual(sc._utc_series(s).iloc[0], ts("2026-11-27 11:00"))
                self.assertEqual(sc._as_naive(ts("2026-11-27 11:00")), datetime(2026, 11, 27, 11, 0))


    class Schedule(unittest.TestCase):
        D = date(2026, 11, 26)

        def test_completion_boundaries(self):
            for start, now, tf, expected in [
                ("11:00", "11:14:59", "15m", False), ("11:00", "11:15", "15m", True),
                ("11:00", "11:59", "1h", False), ("11:00", "12:00", "1h", True),
                ("14:30", "15:00", "1h", True), ("11:00", "14:59", "1day", False),
                ("11:00", "15:00", "1day", True), ("15:00", "15:00", "15m", False),
            ]:
                df = pd.DataFrame({"candle_start": [ts("2026-11-27 " + start).tz_convert("UTC")]})
                got = len(sc.filter_completed_candles(df, tf, ts("2026-11-27 " + now)))
                self.assertEqual(got == 1, expected, (start, now, tf))

        def test_no_weekday_calendar_by_default_but_configurable(self):
            week = [datetime(2026, 11, d).date() for d in range(22, 29)]  # Sunday..Saturday
            self.assertTrue(all(sc.is_trading_day(d) for d in week))     # candles decide, not the weekday
            with patch.object(sc, "TRADING_WEEKDAYS", frozenset(range(5))):                 # SIGNAL_TRADING_DAYS=mon..fri
                self.assertEqual([sc.is_trading_day(d) for d in week], [False] + [True] * 5 + [False])

        def test_holiday(self):
            d = datetime(2026, 11, 27).date()
            with patch.object(sc, "HOLIDAYS", frozenset({d})):
                self.assertFalse(sc.is_trading_day(d))

        def test_required_nepal_timetable(self):
            slots = {x.key: x for x in sc.build_day_schedule(self.D)}
            hms = lambda k: slots[k].at.strftime("%H:%M:%S")
            self.assertEqual([hms(k) for k in ("init", "confirm", "daily", "wrapup", "idle")],
                             ["10:25:00", "11:20:30", "15:05:20", "15:08:00", "15:35:00"])
            self.assertNotIn("presession", slots)
            t15 = sorted(k for k in slots if k.startswith("tick:15m"))
            self.assertEqual(len(t15), 16)
            self.assertEqual((t15[0], t15[-1]), ("tick:15m:1115", "tick:15m:1500"))
            self.assertTrue(all(slots[k].at.second == 20 for k in t15))
            self.assertEqual(sorted(k for k in slots if k.startswith("tick:1h")),
                             ["tick:1h:1200", "tick:1h:1300", "tick:1h:1400", "tick:1h:1500"])
            self.assertEqual(len(slots), len(sc.build_day_schedule(self.D)))          # unique keys
            self.assertEqual([x.at for x in sc.build_day_schedule(self.D)],
                             sorted(x.at for x in sc.build_day_schedule(self.D)))

        def test_timezone_is_nepal_utc_plus_0545(self):
            for slot in sc.build_day_schedule(self.D):
                self.assertEqual(slot.at.utcoffset(), timedelta(hours=5, minutes=45))
            self.assertEqual(sc.at(self.D, sc.WAKE_TIME).astimezone(timezone.utc).strftime("%H:%M"), "04:40")
            # the workflow cron "20 4 * * *" (UTC) is 10:05 NPT: 20 minutes before the 10:25 wake
            cron = datetime(2026, 11, 26, 4, 20, tzinfo=timezone.utc).astimezone(sc.NPT)
            self.assertEqual(cron.strftime("%H:%M"), "10:05")

        def test_each_tick_targets_the_right_candle(self):
            slots = {x.key: x for x in sc.build_day_schedule(self.D)}
            hm = lambda k: slots[k].candle_start.strftime("%H:%M")
            self.assertNotIn("tick:15m:1100", slots)           # the old 10:45-11:00 candle is NOT scheduled any more
            self.assertEqual(hm("tick:15m:1115"), "11:00")     # the first candle of the new grid: 11:00-11:15
            self.assertEqual((hm("tick:15m:1500"), hm("tick:1h:1200"), hm("tick:1h:1500"), hm("daily")),
                             ("14:45", "11:00", "14:00", "11:00"))

        def test_expected_candle_is_complete_and_the_next_one_is_not(self):
            for slot in sc.build_day_schedule(self.D):
                if slot.stage not in ("tick", "daily"):
                    continue
                tf = slot.timeframes[0]
                length = sc._TIMEFRAME_LENGTH[tf].to_pytimedelta()
                frame = pd.DataFrame({"candle_start": [pd.Timestamp(slot.candle_start).tz_convert("UTC"),
                                                       pd.Timestamp(slot.candle_start + length).tz_convert("UTC")]})
                done = sc.filter_completed_candles(frame, tf, slot.at)
                if tf in sc._DAILY_TIMEFRAMES:
                    self.assertEqual(len(done), 1, slot.key)
                elif slot.candle_start + length <= sc.at(self.D, sc.CLOSE_TIME):
                    self.assertEqual(len(done), 1, slot.key)       # the expected candle yes, the one after no

        def test_final_ticks_at_15_00_are_scheduled_and_run(self):
            """Regression: the 15:00:20 jobs used to be gated out by `t <= 15:00`, skipping the final 15m / 1h."""
            slots = {x.key: x for x in sc.build_day_schedule(self.D)}
            self.assertEqual(slots["tick:15m:1500"].at.strftime("%H:%M:%S"), "15:00:20")
            self.assertEqual(slots["tick:1h:1500"].at.strftime("%H:%M:%S"), "15:00:20")

        def test_plan_due_catch_up_policy(self):
            slots = sc.build_day_schedule(self.D)
            now = sc.at(self.D, time(13, 10))
            due = [s for s in slots if s.at <= now]
            plan = sc.plan_due(due, now)
            ran = [(s.key, m) for s, m in plan if s.stage == "tick" and m != "coalesced"]
            self.assertEqual(sorted(k for k, _ in ran), ["tick:15m:1300", "tick:1h:1300"])
            self.assertEqual({m for _, m in ran}, {"catch_up"})
            self.assertTrue(all(m == "coalesced" for s, m in plan if s.stage == "tick" and s.key not in
                                ("tick:15m:1300", "tick:1h:1300")))
            on_time = sc.plan_due([slots[0]], slots[0].at + timedelta(seconds=5))
            self.assertEqual(on_time[0][1], "normal")


    class FakeSession(sc.SignalSession):
        """SignalSession with every database hook replaced by a recorder; runs on a virtual clock."""

        def __init__(self, clock, state_path=None, **kw):
            super().__init__(clock=clock, state_path=state_path, **kw)
            self.calls, self.probes, self.health = [], [], 0
            self.probe_result = sc.Probe.TODAY_FOUND
            self.ready_at = None        # callable(now, slot) -> bool; None = candle always there
            self.counts_fn = None       # callable(now, slot) -> SlotCounts (overrides ready_at)
            self.behind = 0
            self.fail = None            # {"after": time, "tf": ("15m",), "n": int}
            self.crash_at = None

        def health_check(self):
            self.health += 1

        def probe_market_day(self, today):
            self.probes.append(self.clock.now())
            r = self.probe_result
            return r(self.clock.now()) if callable(r) else r

        def read_slot_counts(self, slot):
            now = self.clock.now()
            if self.counts_fn is not None:
                return self.counts_fn(now, slot)
            ok = True if self.ready_at is None else self.ready_at(now, slot)
            return sc.SlotCounts(100 if ok else 0, 100 if ok else None, False)

        def process(self, timeframes, as_of, stale_only=False):
            now = self.clock.now()
            if self.crash_at and now.time() >= self.crash_at:
                self.crash_at = None
                raise KeyboardInterrupt("simulated crash")
            f = self.fail
            if f and f["n"] > 0 and tuple(timeframes) == f["tf"] and now.time() >= f["after"]:
                f["n"] -= 1
                raise RuntimeError("simulated transient failure")
            self.calls.append((now.strftime("%H:%M:%S"), tuple(timeframes), stale_only))
            return [sc.TimeframeResult(tf, candidates=1, pending=1, upserted=1) for tf in timeframes]

        def completeness(self, as_of):
            return {tf: {"symbols": 1, "behind": self.behind, "sample": []} for tf in sc.TIMEFRAMES}

        def times(self, tfs):
            return [c[0] for c in self.calls if c[1] == tuple(tfs)]


    def tick_time(h, m, s=20):
        """Wall time a tick scheduled at h:m:s actually RUNS: the readiness check adds its stability polls."""
        base = datetime(2026, 11, 26, h, m, s, tzinfo=sc.NPT)
        return (base + timedelta(seconds=sc.READY_POLL_SECONDS * (sc.READY_STABLE_POLLS - 1))).strftime("%H:%M:%S")


    class SessionLifecycle(unittest.TestCase):
        D = date(2026, 11, 26)

        def setUp(self):
            self._tmp = tempfile.TemporaryDirectory()
            self.addCleanup(self._tmp.cleanup)
            self.ledger = Path(self._tmp.name) / "state.json"

        def clock(self, h, m, s=0, day=None):
            d = day or self.D
            return sc.SimulatedClock(datetime(d.year, d.month, d.day, h, m, s, tzinfo=sc.NPT))

        def session(self, h, m, **kw):
            single = kw.pop("single_day", True)
            return FakeSession(self.clock(h, m), self.ledger, single_day=single, **kw)

        def test_full_day_runs_every_stage_once_at_the_right_time(self):
            s = self.session(10, 0)
            self.assertEqual(s.run(), 0)
            self.assertEqual(s.health, 1)
            ready_delay = sc.READY_POLL_SECONDS * (sc.READY_STABLE_POLLS - 1)         # stability polls before each tick runs
            exp15 = [(datetime(2026, 11, 26, h, m, 20, tzinfo=sc.NPT) + timedelta(seconds=ready_delay)).strftime("%H:%M:%S")
                     for h in range(11, 15) for m in (0, 15, 30, 45)][1:]          # 11:15 ... 14:45 (no 11:00 tick)
            exp15.append((datetime(2026, 11, 26, 15, 0, 20, tzinfo=sc.NPT) + timedelta(seconds=ready_delay)).strftime("%H:%M:%S"))
            self.assertEqual(len(s.times(("15m",))), 16)
            self.assertEqual(s.times(("15m",)), exp15)
            self.assertEqual(len(s.times(("1h",))), 4)
            # the 1h tick runs CONCURRENTLY with the 15m tick of its boundary: same virtual instant, not 25 s later
            self.assertEqual(s.times(("1h",)), [tick_time(h, 0) for h in (12, 13, 14, 15)])
            self.assertEqual(len(s.times(("1day", "1d"))), 1)
            self.assertTrue(s.times(("1day", "1d"))[0] >= "15:05:20")
            # NOTHING runs before the first candle (11:00-11:15) completes: no pre-market / pre-session calculation
            self.assertGreaterEqual(min(c[0] for c in s.calls), "11:15:20")
            self.assertEqual(min(s.calls)[1], ("15m",))
            self.assertEqual(s.calls[-1][1:], (tuple(sc.active_timeframes()), True))     # wrap-up: stale only
            self.assertEqual(len(s.calls), 16 + 4 + 1 + 1)
            self.assertTrue(all(c[2] for c in s.calls))                                   # corrections checked on EVERY run
            self.assertEqual(s.clock.now().strftime("%H:%M"), "15:08")                    # single-day exits, no idle wait
            self.assertFalse(any(c[0] < "11:15:00" for c in s.calls))

        def test_run_returns_exit_code_and_ledger_is_complete(self):
            s = self.session(10, 0)
            self.assertEqual(s.run(), 0)
            stages = json.loads(self.ledger.read_text())["stages"]
            self.assertEqual(stages["wrapup"]["result"], "ok")
            self.assertEqual(stages["tick:15m:1500"]["result"], "ok")
            self.assertEqual([p.name for p in self.ledger.parent.iterdir()], ["state.json"])   # atomic save, no temp files

        def test_restart_midday_resumes_without_repeating_work(self):
            crash = self.session(10, 0)
            crash.crash_at = time(12, 40)
            with self.assertRaises(KeyboardInterrupt):
                crash.run()
            done_before = [c for c in crash.calls]
            resumed = self.session(12, 50)
            self.assertEqual(resumed.run(), 0)
            self.assertEqual(resumed.health, 1)                                    # init runs on every start
            t15 = resumed.times(("15m",))
            self.assertEqual(t15[0], "12:50:00")                                   # ONE catch-up for the missed 12:45 tick
            self.assertEqual(len(t15), 1 + 9)                                      # then 13:00 ... 15:00
            self.assertEqual(len(resumed.times(("1h",))), 3)                       # 12:00 was done before the crash
            self.assertTrue(all(c[0] >= "12:50:00" for c in resumed.calls))        # nothing replayed from before
            self.assertEqual(len(resumed.times(("1day", "1d"))), 1)
            self.assertTrue(done_before)

        def test_lost_ledger_replays_cheaply_never_per_missed_tick(self):
            s = self.session(15, 20)
            self.assertEqual(s.run(), 0)
            self.assertEqual(len(s.times(("15m",))), 1)       # 16 missed ticks -> one catch-up
            self.assertEqual(len(s.times(("1h",))), 1)
            self.assertEqual(len(s.times(("1day", "1d"))), 1)
            self.assertEqual(len([c for c in s.calls if c[1] == tuple(sc.active_timeframes())]), 1)   # one wrap-up
            self.assertEqual(s.clock.now().strftime("%H:%M:%S"), "15:20:00")   # no waiting for 15:35 in single-day mode

        def test_start_after_close_with_a_complete_ledger_does_nothing_twice(self):
            self.assertEqual(self.session(10, 0).run(), 0)
            again = self.session(15, 30)
            self.assertEqual(again.run(), 0)
            self.assertEqual(again.calls, [])                  # every stage already final
            self.assertEqual(again.health, 1)

        def test_day_without_candles_ends_at_the_11_20_decision(self):
            s = self.session(10, 0, )
            s.probe_result = sc.Probe.NO_TODAY
            self.assertEqual(s.run(), 0)
            self.assertEqual(s.calls, [])                               # no calculation at all on a day without candles
            self.assertGreaterEqual(s.clock.now(), datetime(2026, 11, 26, 11, 20, 30, tzinfo=sc.NPT))   # AFTER the 11:15 candle
            self.assertLess(s.clock.now(), datetime(2026, 11, 26, 11, 22, tzinfo=sc.NPT))
            self.assertEqual(json.loads(self.ledger.read_text())["stages"]["confirm"]["result"], "no_trading")

        def test_no_trading_outcome_is_rechecked_after_a_restart(self):
            first = self.session(10, 0)
            first.probe_result = sc.Probe.NO_TODAY
            first.run()
            later = self.session(13, 0)                        # floorsheet engine recovered: candles exist now
            self.assertEqual(later.run(), 0)
            self.assertEqual(later.times(("15m",))[:2], ["13:00:00", tick_time(13, 0)])   # ONE catch-up, then the live ticks
            self.assertEqual(later.times(("1h",))[:2], ["13:00:00", tick_time(13, 0)])    # 1h runs CONCURRENTLY with 15m

        def test_unverifiable_market_day_is_not_declared_non_trading(self):
            s = self.session(10, 0)
            s.probe_result = sc.Probe.FAILED
            s.run()
            self.assertNotEqual(json.loads(self.ledger.read_text())["stages"].get("confirm", {}).get("result"), "no_trading")

        def test_configured_holiday_exits_at_once(self):
            s = self.session(10, 0)
            with patch.object(sc, "HOLIDAYS", frozenset({self.D})):
                self.assertEqual(s.run(), 0)
            self.assertEqual((s.calls, s.health), ([], 0))
            self.assertEqual(s.clock.now().strftime("%H:%M"), "10:00")

        def test_single_day_started_far_too_early_exits_without_waiting(self):
            s = self.session(8, 0)
            self.assertEqual(s.run(), 0)
            self.assertEqual((s.calls, s.health), ([], 0))
            self.assertEqual(s.clock.now().strftime("%H:%M"), "08:00")

        def test_expected_candle_wait_then_process(self):
            s = self.session(10, 0)
            s.ready_at = lambda now, slot: now >= slot.at + timedelta(seconds=35)
            s.run()
            self.assertEqual(s.times(("15m",))[0], "11:16:00")   # first sight 11:15:55 + one stability poll

        def test_expected_candle_missing_times_out_and_still_processes(self):
            s = self.session(10, 0)
            s.ready_at = lambda now, slot: False
            s.run()
            self.assertEqual(s.times(("15m",))[0], "11:16:50")  # 11:15:20 + 90 s timeout
            self.assertEqual(len(s.times(("15m",))), 16)

        def test_failed_stage_is_retried_then_succeeds(self):
            s = self.session(10, 0)
            s.fail = {"after": time(11, 15), "tf": ("15m",), "n": 2}
            self.assertEqual(s.run(), 0)
            entry = json.loads(self.ledger.read_text())["stages"]["tick:15m:1115"]
            self.assertEqual((entry["result"], entry["attempts"]), ("ok", 3))
            polls = sc.READY_POLL_SECONDS * (sc.READY_STABLE_POLLS - 1)
            third_attempt = datetime(2026, 11, 26, 11, 15, 20, tzinfo=sc.NPT) + timedelta(
                seconds=3 * polls + 2 * sc.SLOT_RETRY_DELAY_SECONDS)       # each attempt re-polls readiness
            self.assertIn(third_attempt.strftime("%H:%M:%S"), s.times(("15m",)))

        def test_stage_gives_up_after_three_attempts_and_next_tick_covers(self):
            s = self.session(10, 0)
            s.fail = {"after": time(11, 15), "tf": ("15m",), "n": 3}
            self.assertEqual(s.run(), 0)                      # later ticks + clean verification: not degraded
            self.assertEqual(json.loads(self.ledger.read_text())["stages"]["tick:15m:1115"]["result"], "failed_final")
            self.assertIn(tick_time(11, 30), s.times(("15m",)))

        def test_unresolved_symbols_after_wrapup_make_the_run_degraded(self):
            s = self.session(10, 0)
            s.behind = 2
            self.assertEqual(s.run(), 1)

        def test_loop_mode_waits_for_idle_then_sleeps_to_next_wake(self):
            s = self.session(15, 0, single_day=False)
            s.run_session()
            self.assertEqual(s.clock.now().strftime("%H:%M:%S"), "15:35:00")
            self.assertEqual(sc.next_session_start(s.clock.now()).strftime("%Y-%m-%d %H:%M"), "2026-11-27 10:25")

        def test_corrupt_or_foreign_ledger_is_ignored(self):
            self.ledger.write_text("{ not json")
            self.assertEqual(sc.SessionState.load(self.ledger, self.D).stages, {})
            self.ledger.write_text(json.dumps({"version": 1, "day": "2026-11-25", "stages": {"wrapup": {"result": "ok"}}}))
            self.assertEqual(sc.SessionState.load(self.ledger, self.D).stages, {})
            self.assertEqual(self.session(10, 0).run(), 0)       # and the session still works

        def test_init_is_never_restored_from_the_ledger(self):
            st = sc.SessionState(self.ledger, self.D)
            st.mark("init", "ok", datetime(2026, 11, 26, 10, 25, tzinfo=sc.NPT))
            st.mark("confirm", "ok", datetime(2026, 11, 26, 11, 5, tzinfo=sc.NPT))
            loaded = sc.SessionState.load(self.ledger, self.D)
            self.assertFalse(loaded.is_final("init"))
            self.assertTrue(loaded.is_final("confirm"))


    class Processing(unittest.TestCase):
        T = pd.Timestamp("2026-11-27 05:15", tz="UTC")

        def run_it(self, latest, processed, upsert=None, recompute=False):
            sc._INSUFFICIENT.clear()
            repo = MagicMock()
            repo.upsert.side_effect = upsert or (lambda s, r: len(r))
            data = {s: sc._make_candles([100.0] * 40, [10] * 40).assign(stock_symbol=s) for s in latest}
            with patch.object(sc, "get_repo", return_value=repo), \
                 patch.object(sc, "find_latest_completed", return_value=latest), \
                 patch.object(sc, "get_processed_candles", return_value=processed), \
                 patch.object(sc, "get_candles_batch", return_value=data), \
                 patch.object(sc, "filter_completed_candles", side_effect=lambda c, *a: c):
                return sc.process_timeframe("1h", self.T, recompute)

        def test_only_new_candles(self):
            r = self.run_it({"A": self.T, "B": self.T}, {"A": self.T})
            self.assertEqual((r.pending, r.inserted, r.updated), (1, 1, 0))

        def test_recompute(self):
            r = self.run_it({"A": self.T}, {"A": self.T}, recompute=True)
            self.assertEqual((r.pending, r.updated), (1, 1))

        def test_one_bad_symbol_does_not_sink_batch(self):
            def upsert(session, records):
                if any(x["stock_symbol"] == "B" for x in records):
                    raise ValueError("numeric overflow")
                return len(records)
            r = self.run_it({"A": self.T, "B": self.T, "C": self.T}, {}, upsert)
            self.assertEqual((r.upserted, r.calc_failures), (2, 1))

        def test_timeframe_failure_isolated(self):
            with patch.object(sc, "process_timeframe",
                              side_effect=[RuntimeError("x"), sc.TimeframeResult("1h")]):
                out = sc.run_cycle(["15m", "1h"], ts("2026-11-27 12:00"))
            self.assertEqual([r.failed_batches for r in out], [1, 0])

        def test_transient_error_retried(self):
            err = sys.modules["sqlalchemy.exc"].OperationalError
            fn = MagicMock(side_effect=[err("select 1", {}, Exception("down")), "ok"])
            with patch.object(sc.time_module, "sleep"):
                self.assertEqual(sc.retry_db(fn, "t"), "ok")

        def test_redaction(self):
            rec = logging.LogRecord("x", 40, "", 0, "postgresql://u:p@ss@host/db password=abc", (), None)
            out = sc.RedactingFormatter("%(message)s").format(rec)
            self.assertNotIn("ss@", out)
            self.assertNotIn("abc", out)


    @unittest.skipUnless(URL, "set TEST_DATABASE_URL to run")
    class Postgres(unittest.TestCase):
        @classmethod
        def setUpClass(cls):
            from sqlalchemy import create_engine, text
            from sqlalchemy.orm import sessionmaker
            cls.text = staticmethod(text)
            cls.schema = "sig_test_" + uuid.uuid4().hex[:8]
            cls.engine = create_engine(URL, connect_args={"options": f"-csearch_path={cls.schema}"})
            with cls.engine.begin() as c:
                c.execute(text(f"CREATE SCHEMA {cls.schema}"))
                c.execute(text(
                    f"CREATE TABLE {sc.CANDLE_TABLE} (stock_symbol text, timeframe text, "
                    "candle_start timestamptz, open numeric, high numeric, low numeric, close numeric, "
                    "volume numeric, created_at timestamptz DEFAULT now(), "
                    "updated_at timestamptz DEFAULT now())"))
                c.execute(text(
                    f"CREATE TABLE {sc.INDICATOR_TABLE} (id serial PRIMARY KEY, stock_symbol text NOT NULL, "
                    "timeframe text NOT NULL, candle_start timestamptz NOT NULL, "
                    + ", ".join(f"{n} numeric(20,8)" for n in IND)
                    + ", created_at timestamptz, updated_at timestamptz, "
                      "UNIQUE (stock_symbol, timeframe))"))
            cls.saved = (sc.engine, sc.SessionLocal, sc._repo)
            sc.engine, sc.SessionLocal, sc._repo = cls.engine, sessionmaker(bind=cls.engine), None
            sc.IndicatorRepository.__init__.__defaults__, cls.defaults = (cls.engine,), sc.IndicatorRepository.__init__.__defaults__
            cls.sc = sc
            cls.start = datetime(2026, 11, 20, 5, 15, tzinfo=timezone.utc)  # 11:00 NPT

        @classmethod
        def tearDownClass(cls):
            with cls.engine.begin() as c:
                c.execute(cls.text(f"DROP SCHEMA {cls.schema} CASCADE"))
            cls.engine.dispose()
            sc.engine, sc.SessionLocal, sc._repo = cls.saved
            sc.IndicatorRepository.__init__.__defaults__ = cls.defaults

        def t(self, i):
            """i-th 15m candle on a realistic grid: 16 candles per day, 11:00 ... 14:45 NPT (inside the session)."""
            return self.start + timedelta(days=i // 16, minutes=15 * (i % 16))

        def add(self, sym, n, offset=0):
            rows = [{"s": sym, "t": self.t(i), "c": 100 + i % 7}
                    for i in range(offset, offset + n)]
            with self.engine.begin() as c:
                c.execute(self.text(
                    f"INSERT INTO {sc.CANDLE_TABLE} (stock_symbol,timeframe,candle_start,open,high,low,"
                    "close,volume) VALUES (:s,'15m',:t,:c,:c,:c,:c,100)"), rows)

        def rows(self):
            with self.engine.connect() as c:
                return dict(c.execute(self.text(
                    f"SELECT stock_symbol, candle_start FROM {sc.INDICATOR_TABLE}")).all())

        def test_lifecycle(self):
            sc, late = self.sc, self.start + timedelta(days=60)  # older than any recent window
            self.add("AAA", 40)
            self.add("BBB", 40)
            first = sc.run_cycle(["15m"], late, force=True)[0]
            self.assertEqual((first.inserted, first.failed_batches), (2, 0))
            self.assertEqual(sc.run_cycle(["15m"], late, force=True)[0].pending, 0)
            self.add("AAA", 1, 40)
            self.add("AAA", 1, 40)   # duplicate candle
            self.add("NEW", 30)      # new stock
            r = sc.run_cycle(["15m"], late, force=True)[0]
            self.assertEqual((r.inserted, r.updated), (1, 1))
            self.assertEqual(len(self.rows()), 3)
            # an older as_of must never move a row backwards
            sc.run_cycle(["15m"], self.start + timedelta(hours=7), force=True, recompute=True)
            self.assertEqual(self.rows()["AAA"], self.t(40))

        # ---- NEW (written for review; require TEST_DATABASE_URL - NOT executed where no PostgreSQL exists) -----
        def _record(self, sym, start, v=1.0):
            return {"stock_symbol": sym, "timeframe": "15m", "candle_start": start,
                    **{c: v for c in self.sc.INDICATOR_COLUMNS}}

        def test_correction_older_than_ten_days_inside_the_window_is_detected(self):
            sc = self.sc
            self.reset()
            self.add("AAA", 400)
            self.add("BBB", 400)
            as_of = self.start + timedelta(days=40)
            first = sc.run_cycle(["15m"], as_of, force=True)[0]
            self.assertEqual(first.inserted, 2)
            self.assertEqual(sc.run_cycle(["15m"], as_of, force=True, stale_only=True)[0].pending, 0)
            with self.engine.begin() as c:   # AAA: candle 150 (~24 days old, 249 candles back = INSIDE the 300 window)
                c.execute(self.text(f"UPDATE {sc.CANDLE_TABLE} SET close = close + 5, high = high + 5, updated_at = now() "
                                    "WHERE stock_symbol = 'AAA' AND candle_start = :t"), {"t": self.t(150)})
                # BBB: candle 0 (399 back = OUTSIDE the window): must NOT trigger a recalculation
                c.execute(self.text(f"UPDATE {sc.CANDLE_TABLE} SET updated_at = now() "
                                    "WHERE stock_symbol = 'BBB' AND candle_start = :t"), {"t": self.t(0)})
            r = sc.run_cycle(["15m"], as_of, force=True, stale_only=True)[0]
            self.assertEqual((r.pending, r.corrections), (1, 1))
            self.assertEqual(sc.run_cycle(["15m"], as_of, force=True, stale_only=True)[0].pending, 0)   # converged

        def test_older_calculation_cannot_overwrite_newer_and_repeat_is_idempotent(self):
            sc = self.sc
            self.reset()
            repo = sc.get_repo()
            with sc.SessionLocal() as s:
                repo.upsert(s, [self._record("ZZZ", self.t(10), 1.0)])
                repo.upsert(s, [self._record("ZZZ", self.t(5), 9.0)])     # older candle: ignored
                repo.upsert(s, [self._record("ZZZ", self.t(10), 1.0)])    # repeat: idempotent
                s.commit()
            with self.engine.connect() as c:
                rows = c.execute(self.text(f"SELECT candle_start, rsi_14 FROM {sc.INDICATOR_TABLE} "
                                           "WHERE stock_symbol = 'ZZZ'")).all()
            self.assertEqual(len(rows), 1)
            self.assertEqual((rows[0][0], float(rows[0][1])), (self.t(10), 1.0))
            with sc.SessionLocal() as s:                                   # a NEWER candle does replace it
                repo.upsert(s, [self._record("ZZZ", self.t(11), 2.0)])
                s.commit()
            with self.engine.connect() as c:
                self.assertEqual(c.execute(self.text(f"SELECT candle_start FROM {sc.INDICATOR_TABLE}")).scalar(), self.t(11))

        def test_advisory_lock_excludes_a_second_connection_and_releases(self):
            sc = self.sc
            connect = lambda: self.engine.connect().execution_options(isolation_level="AUTOCOMMIT")  # noqa: E731
            a, b = sc.ProcessLock("sig_test_" + self.schema, connect), sc.ProcessLock("sig_test_" + self.schema, connect)
            self.assertTrue(a.acquire())
            try:
                self.assertFalse(b.acquire())
            finally:
                a.release()
            self.assertTrue(b.acquire())
            b.release()

        def test_failed_batch_rolls_back_completely(self):
            sc = self.sc
            self.reset()
            repo = sc.get_repo()
            s = sc.SessionLocal()
            repo.upsert(s, [self._record("RB", self.t(3))])
            s.rollback()
            s.close()
            with self.engine.connect() as c:
                self.assertEqual(c.execute(self.text(f"SELECT COUNT(*) FROM {sc.INDICATOR_TABLE}")).scalar(), 0)

        # ---- session / retrieval tests against a real PostgreSQL ------------------------------------------
        TODAY = date(2026, 11, 26)

        def reset(self):
            with self.engine.begin() as c:
                c.execute(self.text(f"DELETE FROM {sc.INDICATOR_TABLE}"))
                c.execute(self.text(f"DELETE FROM {sc.CANDLE_TABLE}"))
            sc._INSUFFICIENT.clear()
            sc._repo = None

        @staticmethod
        def npt(d, h, m):
            return datetime(d.year, d.month, d.day, h, m, tzinfo=sc.NPT)

        def seed(self, sym, tf, starts, bad=()):
            rows = []
            for i, t in enumerate(starts):
                p = 100 + (i % 9) + i * 0.01
                rows.append({"s": sym, "tf": tf, "t": t, "o": 0 if i in bad else p, "c": p})
            with self.engine.begin() as c:
                c.execute(self.text(
                    f"INSERT INTO {sc.CANDLE_TABLE} (stock_symbol,timeframe,candle_start,open,high,low,close,volume) "
                    "VALUES (:s,:tf,:t,:o,:c,:c,:c,100)"), rows)

        def seed_market(self, symbols=("AAA", "BBB", "CCC")):
            prior = [self.TODAY - timedelta(days=n) for n in range(16, 0, -1)]
            grid15 = [(10, 30), (10, 45)] + [(h, m) for h in range(11, 15) for m in (0, 15, 30, 45)]
            for sym in symbols:
                self.seed(sym, "15m", [self.npt(d, h, m) for d in prior + [self.TODAY] for h, m in grid15])
                self.seed(sym, "1h", [self.npt(d, h, 0) for d in prior + [self.TODAY] for h in (11, 12, 13, 14)])
                self.seed(sym, "1d", [self.npt(d, 11, 0) for d in prior + [self.TODAY]])

        def indicator_rows(self):
            with self.engine.connect() as c:
                return {(s, tf): ts for s, tf, ts in c.execute(self.text(
                    f"SELECT stock_symbol, timeframe, candle_start FROM {sc.INDICATOR_TABLE}")).all()}

        def run_day(self, start=(10, 20), session_cls=None, clock=None, state_path=None, events=None):
            clock = clock or sc.SimulatedClock(self.npt(self.TODAY, *start))
            events = [] if events is None else events
            orig = sc.IndicatorRepository.upsert

            def spy(repo, session, records):
                events.extend((clock.now(), r["stock_symbol"], r["timeframe"], r["candle_start"]) for r in records)
                return orig(repo, session, records)
            with patch.object(sc.IndicatorRepository, "upsert", autospec=True, side_effect=spy):
                sess = (session_cls or sc.SignalSession)(clock=clock, state_path=state_path, single_day=True)
                return sess, sess.run(), events

        def test_lookback_is_per_symbol_valid_chronological_and_causal(self):
            self.reset()
            base = self.npt(self.TODAY - timedelta(days=30), 11, 0)
            starts = lambda n: [base + timedelta(minutes=15 * i) for i in range(n)]
            self.seed("LB1", "15m", starts(150), bad={140, 141, 142})   # 3 invalid rows inside the newest 100
            self.seed("LB2", "15m", starts(30))
            self.seed("LB3", "15m", starts(120))
            as_of = base + timedelta(minutes=15 * 144)                  # LB1 rows after this are "future"
            with sc.SessionLocal() as s:
                got = sc.get_candles_batch(s, ["LB1", "LB2", "LB3"], "15m", 100, as_of)
            self.assertEqual({k: len(v) for k, v in got.items()}, {"LB1": 103, "LB2": 30, "LB3": 103})   # +3 margin
            with sc.SessionLocal() as s:
                used = {sym: len(sc.calculate_for_symbol_timeframe(s, sym, "15m", 100, as_of))
                        for sym in ("LB1", "LB2", "LB3")}
            self.assertEqual(used, {"LB1": 100, "LB2": 30, "LB3": 100})    # exactly `lookback` valid completed candles
            for sym, df in got.items():
                self.assertTrue((df.stock_symbol == sym).all())          # never another symbol's rows
                self.assertTrue(df.candle_start.is_monotonic_increasing and df.candle_start.is_unique)
                self.assertTrue((df.candle_start <= pd.Timestamp(as_of)).all())   # no future data
            self.assertEqual(got["LB1"].candle_start.iloc[-1], pd.Timestamp(starts(150)[144]))  # newest row <= as_of is fetched ...
            with sc.SessionLocal() as s:                                   # ... the forming one is dropped, bad rows skipped
                res = sc.calculate_for_symbol_timeframe(s, "LB1", "15m", 100, as_of)
            self.assertEqual(res.candle_start.iloc[-1], pd.Timestamp(starts(150)[143]))
            self.assertTrue(res.candle_start.is_monotonic_increasing)

        def test_session_end_to_end_is_causal_unique_and_idempotent(self):
            self.reset()
            self.seed_market()
            sess, code, events = self.run_day()
            self.assertEqual(code, 0)
            rows = self.indicator_rows()
            self.assertEqual(len(rows), 9)                               # one row per symbol x (15m, 1h, 1d)
            for sym in ("AAA", "BBB", "CCC"):
                self.assertEqual(rows[(sym, "15m")], self.npt(self.TODAY, 14, 45))
                self.assertEqual(rows[(sym, "1h")], self.npt(self.TODAY, 14, 0))
                self.assertEqual(rows[(sym, "1d")], self.npt(self.TODAY, 11, 0))
            length = {"15m": timedelta(minutes=15), "1h": timedelta(hours=1)}
            for when, sym, tf, start in events:                          # only COMPLETED candles are ever written
                end = self.npt(start.astimezone(sc.NPT).date(), 15, 0) if tf == "1d" else start + length[tf]
                self.assertLessEqual(end, when, (sym, tf, start, when))
            self.assertEqual(len({(s, tf, st) for _, s, tf, st in events}), len(events))   # no candle written twice
            first = {(w.strftime("%H:%M:%S"), st.astimezone(sc.NPT).strftime("%H:%M"))
                     for w, s, tf, st in events if tf == "15m" and s == "AAA"}
            self.assertTrue(any(w.startswith("11:15:") and st == "11:00" for w, st in first))   # 11:15 -> candle 11:00-11:15
            self.assertTrue(any(w.startswith("15:00:") and st == "14:45" for w, st in first))
            self.assertFalse({"10:30", "10:45"} & {st for _, st in first})   # pre-open / legacy 10:45 never calculated
            _, code2, events2 = self.run_day()                           # lost ledger + rerun: pure no-op
            self.assertEqual((code2, events2), (0, []))

        def test_restart_midday_writes_each_candle_once(self):
            self.reset()
            self.seed_market(("RS1", "RS2"))
            ledger = Path(tempfile.mkdtemp()) / "state.json"
            events = []

            class Crash(sc.SignalSession):
                crashed = False

                def process(self, tfs, as_of, stale_only=False):
                    if not self.crashed and self.clock.now().time() >= time(12, 40):
                        self.crashed = True
                        raise KeyboardInterrupt("simulated crash")
                    return super().process(tfs, as_of, stale_only)
            with self.assertRaises(KeyboardInterrupt):
                self.run_day(session_cls=Crash, state_path=ledger, events=events)
            _, code, _ = self.run_day(start=(12, 50), state_path=ledger, events=events)
            self.assertEqual(code, 0)
            self.assertEqual(len({(s, tf, st) for _, s, tf, st in events}), len(events))
            self.assertEqual(self.indicator_rows()[("RS1", "15m")], self.npt(self.TODAY, 14, 45))

        def test_stale_candle_is_recomputed_only_for_its_symbol(self):
            self.reset()
            self.seed_market()
            self.run_day()
            as_of = self.npt(self.TODAY, 15, 10)
            self.assertEqual(sc.process_timeframe("15m", as_of, stale_only=True).pending, 0)   # nothing stale yet
            with self.engine.begin() as c:                               # a late correction of AAA's newest candle
                c.execute(self.text(
                    f"UPDATE {sc.CANDLE_TABLE} SET open=open+1, high=high+1, low=low+1, close=close+1, "
                    "updated_at = now() + interval '1 minute' WHERE stock_symbol='AAA' AND timeframe='15m' "
                    "AND candle_start = :t"), {"t": self.npt(self.TODAY, 14, 45)})
            r = sc.process_timeframe("15m", as_of, stale_only=True)
            self.assertEqual((r.pending, r.upserted), (1, 1))
            self.assertEqual(sc.process_timeframe("15m", as_of, stale_only=False).pending, 0)

        def test_concurrent_15m_and_1h_cycles_write_only_their_own_rows(self):
            """NOT executed in the authoring environment (needs TEST_DATABASE_URL): the 15m and 1h cycles of a shared
            boundary run on two threads against a real PostgreSQL; each must commit its own rows, none may be lost."""
            self.reset()
            self.seed_market()
            as_of = self.npt(self.TODAY, 15, 10)
            out, errors = {}, []

            def go(tf):
                try:
                    out[tf] = sc.run_cycle([tf], as_of, force=True)[0]
                except Exception as exc:  # noqa: BLE001
                    errors.append(exc)
            threads = [threading.Thread(target=go, args=(tf,)) for tf in ("15m", "1h")]
            for t in threads:
                t.start()
            for t in threads:
                t.join(120)
            self.assertEqual(errors, [])
            for tf in ("15m", "1h"):
                self.assertEqual((out[tf].failed_batches, out[tf].calc_failures), (0, 0), tf)
            rows = self.indicator_rows()
            self.assertEqual(len(rows), 6)                                   # 3 symbols x (15m, 1h), no duplicates
            for sym in ("AAA", "BBB", "CCC"):
                self.assertEqual(rows[(sym, "15m")], self.npt(self.TODAY, 14, 45))
                self.assertEqual(rows[(sym, "1h")], self.npt(self.TODAY, 14, 0))
            self.assertEqual(sc.run_cycle(["15m", "1h"], as_of, force=True)[0].pending, 0)   # idempotent re-run

        def test_rollback(self):
            sc = self.sc
            repo = sc.IndicatorRepository(self.engine)
            rec = {"stock_symbol": "RB", "timeframe": "15m", "candle_start": self.start,
                   **{n: 1.0 for n in IND}}
            with sc.SessionLocal() as s:
                repo.upsert(s, [rec])
                s.rollback()
            self.assertNotIn("RB", self.rows())


    # ======================================================================================================
    # New suites: schedule table, readiness, data handling, warm-up, locking, timeframe alias, SQL shape
    # ======================================================================================================
    class ScheduleTable(unittest.TestCase):
        D = date(2026, 11, 26)

        def slots(self):
            return {x.key: x for x in sc.build_day_schedule(self.D)}

        def test_15m_table_matches_the_specification(self):
            sl = self.slots()
            exp = {}
            t = datetime(2026, 11, 26, 11, 15, tzinfo=sc.NPT)
            while t <= datetime(2026, 11, 26, 15, 0, tzinfo=sc.NPT):
                exp[t.strftime("%H:%M")] = ((t - timedelta(minutes=15)).strftime("%H:%M"), t.strftime("%H:%M"))
                t += timedelta(minutes=15)
            self.assertEqual(len(exp), 16)
            self.assertEqual(sorted(exp)[0], "11:15")
            for calc, (start, end) in exp.items():
                slot = sl[f"tick:15m:{calc.replace(':', '')}"]
                self.assertEqual((slot.candle_start.strftime("%H:%M"), slot.candle_end().strftime("%H:%M")), (start, end))
                self.assertEqual(slot.at.strftime("%H:%M"), calc)

        def test_hourly_table_matches_the_specification(self):
            sl = self.slots()
            exp = {"12:00": ("11:00", "12:00"), "13:00": ("12:00", "13:00"), "14:00": ("13:00", "14:00"),
                   "15:00": ("14:00", "15:00")}
            self.assertEqual(sorted(k for k in sl if k.startswith("tick:1h")), [f"tick:1h:{c.replace(':', '')}" for c in exp])
            for calc, (a, b) in exp.items():
                slot = sl[f"tick:1h:{calc.replace(':', '')}"]
                self.assertEqual((slot.candle_start.strftime("%H:%M"), slot.candle_end().strftime("%H:%M")), (a, b))

        def test_no_pre_market_slot_and_every_calculation_waits_for_its_candle_end(self):
            sl = self.slots()
            self.assertFalse(any(x.stage == "presession" for x in sl.values()))
            self.assertFalse(hasattr(sc, "PRESESSION_EXEC_TIME"))
            calc = [x for x in sl.values() if x.stage in ("tick", "daily")]
            self.assertEqual(min(x.at for x in calc).strftime("%H:%M:%S"), "11:15:20")
            for x in calc:
                self.assertGreaterEqual(x.at, x.candle_end(), x.key)
            self.assertFalse(hasattr(sc.SignalSession, "_stage_presession"))

        def test_daily_only_after_close_and_no_conflict_at_15_00(self):
            sl = self.slots()
            self.assertGreater(sl["daily"].at, sc.at(self.D, time(15, 0)))
            self.assertEqual(sl["daily"].at.strftime("%H:%M:%S"), "15:05:20")
            order = [x.key for x in sc.build_day_schedule(self.D) if x.at >= sc.at(self.D, time(15, 0))]
            self.assertEqual(order[:2], ["tick:15m:1500", "tick:1h:1500"])
            self.assertLess(order.index("tick:1h:1500"), order.index("daily"))
            self.assertLess(order.index("daily"), order.index("wrapup"))

        def test_calculation_before_candle_end_is_refused(self):
            s_ = FakeSession(sc.SimulatedClock(datetime(2026, 11, 26, 11, 14, 59, tzinfo=sc.NPT)), None, single_day=True)
            slot = self.slots()["tick:15m:1115"]
            with self.assertRaises(RuntimeError):
                s_._stage_tick(slot, "normal")
            self.assertEqual(s_.calls, [])

        def test_weekend_style_non_trading_day_does_no_calculation(self):
            with patch.object(sc, "TRADING_WEEKDAYS", frozenset(range(0, 5))):    # SIGNAL_TRADING_DAYS=mon..fri
                s_ = FakeSession(sc.SimulatedClock(datetime(2026, 11, 28, 10, 0, tzinfo=sc.NPT)), None, single_day=True)  # Saturday
                self.assertEqual(s_.run(), 0)
                self.assertEqual(s_.calls, [])

        def test_each_candle_calculated_once_per_timeframe_in_a_clean_day(self):
            s_ = FakeSession(sc.SimulatedClock(datetime(2026, 11, 26, 10, 0, tzinfo=sc.NPT)), None, single_day=True)
            s_.run()
            ticks = [c for c in s_.calls if c[1] in (("15m",), ("1h",))]
            self.assertEqual(len(ticks), 20)                                       # 16 x 15m + 4 x 1h
            self.assertEqual(len({c[0][:5] + str(c[1]) for c in ticks}), 20)       # one run per (minute, timeframe)

        def test_daily_not_ready_is_retried_and_never_calculated_from_a_partial_candle(self):
            s_ = FakeSession(sc.SimulatedClock(datetime(2026, 11, 26, 10, 0, tzinfo=sc.NPT)), None, single_day=True)
            s_.counts_fn = lambda now, slot: (sc.SlotCounts(0, None, False) if slot.stage == "daily" else sc.SlotCounts(100, 100, False))
            s_.run()
            self.assertTrue(all("1day" not in c[1] and "1d" not in c[1] for c in s_.calls))   # daily never calculated
            self.assertNotIn(s_.state.get("daily").get("result"), ("ok", "caught_up"))


    class ReadinessTests(unittest.TestCase):
        C = sc.SlotCounts

        def test_classification_distinguishes_every_case(self):
            R = sc.Readiness
            self.assertEqual(sc.classify_readiness(self.C(0, 90, False)), R.NOT_GENERATED)      # not written yet / failure
            self.assertEqual(sc.classify_readiness(self.C(0, 90, True)), R.NO_TRADES)           # writer moved past: empty window
            self.assertEqual(sc.classify_readiness(self.C(10, 100, False)), R.PARTIAL)          # far fewer than previous window
            self.assertEqual(sc.classify_readiness(self.C(80, 100, False), previous_count=60), R.GROWING)
            self.assertEqual(sc.classify_readiness(self.C(80, 100, False), previous_count=80), R.READY)
            self.assertEqual(sc.classify_readiness(self.C(5, None, False)), R.READY)            # first window: no baseline
            self.assertEqual(sc.classify_readiness(self.C(60, 100, False), min_coverage=0.5), R.READY)

        def test_missing_candle_is_never_a_zero_candle(self):
            df = sc._make_candles([10.0, 11.0, 12.0], [5, 5, 5], "15m")
            self.assertEqual(len(sc.calculate_all_indicators(df)), 3)                           # no synthetic rows

        def test_delayed_candle_waits_then_processes_and_logs_status(self):
            s_ = FakeSession(sc.SimulatedClock(datetime(2026, 11, 26, 10, 0, tzinfo=sc.NPT)), None, single_day=True)
            s_.counts_fn = lambda now, slot: sc.SlotCounts(0 if now < slot.at + timedelta(seconds=40) else 120, 120, False)
            s_.run()
            self.assertEqual(s_.times(("15m",))[0], "11:16:05")      # first sight 11:16:00 (+40s) + one stability poll

        def test_growing_count_waits_for_stability(self):
            s_ = FakeSession(sc.SimulatedClock(datetime(2026, 11, 26, 10, 0, tzinfo=sc.NPT)), None, single_day=True)
            seen = {"n": 0}

            def counts(now, slot):
                if slot.key != "tick:15m:1115":
                    return sc.SlotCounts(100, 100, False)
                seen["n"] += 1
                return sc.SlotCounts(min(40 + 20 * seen["n"], 100), 100, False)   # 60, 80, 100, 100 ...
            s_.counts_fn = counts
            s_.run()
            self.assertGreaterEqual(seen["n"], 4)

        def test_no_trade_window_proceeds_immediately(self):
            s_ = FakeSession(sc.SimulatedClock(datetime(2026, 11, 26, 10, 0, tzinfo=sc.NPT)), None, single_day=True)
            s_.counts_fn = lambda now, slot: (sc.SlotCounts(0, 50, True) if slot.key == "tick:15m:1130"
                                              else sc.SlotCounts(100, 100, False))
            s_.run()
            self.assertIn(("11:30:20"), s_.times(("15m",)))                     # no 90 s timeout wait

        def test_timeout_when_not_generated_still_runs_and_is_recorded(self):
            s_ = FakeSession(sc.SimulatedClock(datetime(2026, 11, 26, 10, 0, tzinfo=sc.NPT)), None, single_day=True)
            s_.counts_fn = lambda now, slot: sc.SlotCounts(0, 100, False)
            s_.run()
            self.assertEqual(s_.times(("15m",))[0], "11:16:50")


    class DataHandling(unittest.TestCase):
        def frame(self, rows, tf="15m"):
            return pd.DataFrame({"stock_symbol": "X", "timeframe": tf,
                                 "candle_start": [ts(t).tz_convert("UTC") for t, *_ in rows],
                                 "open": [r[1] for r in rows], "high": [r[1] for r in rows],
                                 "low": [r[1] for r in rows], "close": [r[1] for r in rows],
                                 "volume": [r[2] for r in rows],
                                 "updated_at": [pd.Timestamp(r[3], tz="UTC") for r in rows]})

        def test_session_window_rejects_pre_open_and_post_close_candles(self):
            df = self.frame([("2026-11-26 10:30", 1, 1, "2026-11-26"), ("2026-11-26 10:45", 2, 1, "2026-11-26"),
                             ("2026-11-26 11:00", 3, 1, "2026-11-26"), ("2026-11-26 14:45", 4, 1, "2026-11-26"),
                             ("2026-11-26 15:00", 5, 1, "2026-11-26"), ("2026-11-26 15:15", 6, 1, "2026-11-26")])
            out = sc._clean_candles(df)
            self.assertEqual(out.close.tolist(), [3.0, 4.0])             # new grid: 10:30 / 10:45 / post-close rejected
            self.assertEqual(len(sc.filter_completed_candles(df, "15m", ts("2026-11-26 16:00"))), 2)   # same rule on raw frames
            with patch.object(sc, "SESSION_FIRST_CANDLE", time(10, 45)):   # legacy 10:45 candles kept as history only
                self.assertEqual(sc._clean_candles(df).close.tolist(), [2.0, 3.0, 4.0])
            with patch.object(sc, "SESSION_FIRST_CANDLE", time(10, 30)):
                self.assertEqual(sc._clean_candles(df).close.tolist(), [1.0, 2.0, 3.0, 4.0])

        def test_duplicate_timestamp_resolution_is_deterministic(self):
            rows = [("2026-11-26 11:00", 10, 1, "2026-11-26 05:00"), ("2026-11-26 11:00", 11, 1, "2026-11-26 06:00"),
                    ("2026-11-26 11:15", 12, 1, "2026-11-26 05:00"), ("2026-11-26 11:00", 99, 1, "2026-11-26 04:00")]
            outs = []
            for order in ([0, 1, 2, 3], [3, 2, 1, 0], [1, 3, 0, 2]):
                out = sc._clean_candles(self.frame([rows[i] for i in order]))
                outs.append(out.close.tolist())
            self.assertEqual(outs[0], [11.0, 12.0])                               # newest updated_at wins
            self.assertTrue(all(o == outs[0] for o in outs))                       # independent of input order

        def test_out_of_order_input_is_sorted(self):
            rows = [("2026-11-26 11:30", 3, 1, "2026-11-26"), ("2026-11-26 11:00", 1, 1, "2026-11-26"),
                    ("2026-11-26 11:15", 2, 1, "2026-11-26")]
            self.assertEqual(sc._clean_candles(self.frame(rows)).close.tolist(), [1.0, 2.0, 3.0])

        def test_missing_volume_is_not_zero(self):
            v = pd.Series([np.nan] + [100.0] * 25)
            r = sc.calculate_rvol(v)
            self.assertTrue(math.isnan(r.volume_sma_20.iloc[10]))                  # window contains a NaN -> unknown, not 0
            self.assertTrue(math.isnan(r.rvol_20.iloc[10]))

        def test_gap_in_time_is_not_filled(self):
            p = [10.0 + i for i in range(30)]
            full = sc._make_candles(p, [1] * 30, "15m")
            gap = full.drop(index=[10, 11, 12]).reset_index(drop=True)
            r = sc.calculate_all_indicators(gap)
            self.assertEqual(len(r), 27)
            ref = sc.calculate_all_indicators(sc._make_candles([x for i, x in enumerate(p) if i not in (10, 11, 12)], [1] * 27, "15m"))
            np.testing.assert_allclose(r[sc.INDICATOR_COLUMNS].to_numpy(float), ref[sc.INDICATOR_COLUMNS].to_numpy(float), equal_nan=True)

        def test_provisional_history_is_flagged_and_strict_warmup_blanks_recursive_values(self):
            p = [100 + (i % 7) for i in range(60)]
            raw = sc._make_candles(p, [10] * 60, "1h").assign(updated_at=pd.Timestamp("2026-01-01", tz="UTC"))
            raw["candle_start"] = [ts("2026-01-04 11:00") + timedelta(days=i) for i in range(60)]
            raw["candle_start"] = raw["candle_start"].dt.tz_convert("UTC")
            _, meta = sc.calculate_with_meta(None, "TEST", "1day", 300, ts("2027-06-01 16:00"), raw=raw.assign(timeframe="1day"))
            self.assertTrue(meta.provisional)
            self.assertEqual(meta.history, 60)
            self.assertIsNotNone(meta.source_updated_at)
            with patch.object(sc, "STRICT_WARMUP", True):
                out, _ = sc.calculate_with_meta(None, "TEST", "1day", 300, ts("2027-06-01 16:00"), tail=1, raw=raw.assign(timeframe="1day"))
            self.assertTrue(out[sc._RECURSIVE_COLUMNS].isna().all().all())
            self.assertFalse(math.isnan(out.bb_middle.iloc[0]))                    # exact (window) indicators are kept

        def test_symbols_and_timeframes_are_independent(self):
            a = sc._make_candles([float(x) for x in np.linspace(10, 20, 60)], [5] * 60, "1h")
            b = sc._make_candles([float(x) for x in np.linspace(50, 40, 60)], [9] * 60, "1h").assign(stock_symbol="OTHER")
            ra, rb = sc.calculate_all_indicators(a), sc.calculate_all_indicators(b)
            self.assertNotEqual(ra.ema_21.iloc[-1], rb.ema_21.iloc[-1])
            with self.assertRaises(ValueError):
                sc.calculate_all_indicators(pd.concat([a, b]))
            c = sc._make_candles([float(x) for x in np.linspace(10, 20, 60)], [5] * 60, "15m")
            pd.testing.assert_frame_equal(ra[sc.INDICATOR_COLUMNS], sc.calculate_all_indicators(c)[sc.INDICATOR_COLUMNS])


    class WarmUp(unittest.TestCase):
        def test_100_vs_200_vs_300_candles(self):
            rng = np.random.default_rng(11)
            n = 1500
            p = 300 * np.exp(np.cumsum(rng.normal(0, 0.015, n)))
            ref = sc.calculate_all_indicators(sc._make_candles(p, np.full(n, 1000.0)))
            worst = {w: 0.0 for w in (100, 200, 300)}
            for e in range(900, 1400, 50):
                for w in worst:
                    last = sc.calculate_all_indicators(sc._make_candles(p[e - w + 1:e + 1], np.full(w, 1000.0))).iloc[-1]
                    worst[w] = max(worst[w], abs(last.rsi_14 - ref.rsi_14.iloc[e]),
                                   abs(last.macd_line - ref.macd_line.iloc[e]) / p[e] * 100)
            self.assertGreater(worst[100], 1e-3)          # 100 candles: visibly different from the long-history value
            self.assertLess(worst[200], 1e-3)
            self.assertLess(worst[300], 1e-6)             # 300 candles: converged
            self.assertLess(worst[300], worst[200] < worst[100] and worst[200] or 1)
            self.assertEqual(sc.DEFAULT_LOOKBACK, 300)

        def test_rolling_indicators_are_exact_with_a_short_window(self):
            rng = np.random.default_rng(3)
            p = 100 + np.cumsum(rng.normal(0, 1, 400)); v = rng.integers(10, 900, 400).astype(float)
            full = sc.calculate_all_indicators(sc._make_candles(p, v)).iloc[-1]
            short = sc.calculate_all_indicators(sc._make_candles(p[-30:], v[-30:])).iloc[-1]
            for c in ("bb_middle", "bb_upper", "bb_lower", "volume_sma_20", "rvol_20"):
                self.assertAlmostEqual(full[c], short[c], places=9, msg=c)


    class FakePg:
        """Minimal stand-in for PostgreSQL advisory-lock semantics (logic test only, NOT PostgreSQL)."""
        def __init__(self, exclusive=True):
            self.owner, self.exclusive, self.n = {}, exclusive, 0

        def connect(self):
            self.n += 1
            return FakePg.Conn(self, self.n)

        class Conn:
            def __init__(self, srv, pid):
                self.srv, self.pid, self.closed = srv, pid, False

            def execute(self, sql, params=None):
                if self.closed:
                    raise RuntimeError("connection closed")
                k = (params or {}).get("k")
                val = None
                if "pg_try_advisory_lock" in sql:
                    cur = self.srv.owner.get(k)
                    val = cur is None or cur == self.pid or not self.srv.exclusive
                    if val:
                        self.srv.owner[k] = self.pid
                elif "pg_advisory_unlock" in sql:
                    if self.srv.owner.get(k) == self.pid:
                        del self.srv.owner[k]
                    val = True
                elif "pg_backend_pid" in sql:
                    val = self.pid
                return type("R", (), {"scalar": lambda _s: val})()

            def close(self):
                self.closed = True
                for k in [k for k, v in self.srv.owner.items() if v == self.pid]:
                    del self.srv.owner[k]


    class LockTests(unittest.TestCase):
        def setUp(self):
            self._t = sc.text
            sc.text = lambda q: q              # the fake connections read the SQL string
            self.addCleanup(lambda: setattr(sc, "text", self._t))

        def test_two_processes_cannot_hold_the_lock(self):
            srv = FakePg()
            a, b = sc.ProcessLock("t", srv.connect), sc.ProcessLock("t", srv.connect)
            self.assertTrue(a.acquire())
            self.assertFalse(b.acquire())
            a.release()
            self.assertTrue(b.acquire())
            b.release()
            self.assertEqual(srv.owner, {})

        def test_lock_is_released_when_the_holder_dies(self):
            srv = FakePg()
            a = sc.ProcessLock("t", srv.connect)
            a.acquire()
            a._conn.close()                                     # process killed / network drop: server drops the session
            self.assertTrue(sc.ProcessLock("t", srv.connect).acquire())
            with self.assertRaises(sc.LockLost):
                a.heartbeat(force=True)                         # and the old holder notices instead of assuming

        def test_non_exclusive_pooler_is_detected_and_refused(self):
            srv = FakePg(exclusive=False)
            with self.assertRaises(RuntimeError):
                sc.ProcessLock("t", srv.connect).acquire()

        def test_busy_lock_means_exit_zero_without_work(self):
            srv = FakePg()
            holder = sc.ProcessLock("nepse_signal_calculator", srv.connect)
            holder.acquire()
            with patch.object(sc, "ProcessLock", lambda: sc.ProcessLock.__wrapped__) if False else patch.object(
                    sc, "acquire_run_lock", side_effect=sc.LockBusy("busy")):
                with patch.object(sc, "SignalSession") as ss:
                    self.assertEqual(sc.run_engine(True), 0)
                    ss.assert_not_called()

        def test_lock_name_key_is_stable_and_distinct(self):
            self.assertEqual(sc.advisory_key("a"), sc.advisory_key("a"))
            self.assertNotEqual(sc.advisory_key("a"), sc.advisory_key("b"))
            self.assertTrue(-2**63 <= sc.advisory_key("nepse_signal_calculator") < 2**63)


    class TimeframeAndSql(unittest.TestCase):
        def test_one_daily_alias_only(self):
            self.assertEqual(sc.resolve_daily_timeframes({"1d"}), ["1d"])                      # legacy data keeps working
            self.assertEqual(sc.resolve_daily_timeframes({"1day"}), ["1day"])
            self.assertEqual(sc.resolve_daily_timeframes(set()), ["1day"])                     # canonical default
            n = {"1d": ts("2026-11-20 11:00"), "1day": ts("2026-11-26 11:00")}
            self.assertEqual(sc.resolve_daily_timeframes(n.keys(), n), ["1day"])               # never both
            n["1d"] = ts("2026-11-27 11:00")
            self.assertEqual(sc.resolve_daily_timeframes(n.keys(), n), ["1d"])
            self.assertEqual(sc.resolve_daily_timeframes(n.keys(), n, "1day"), ["1day"])
            with self.assertRaises(ValueError):
                sc.resolve_daily_timeframes(set(), None, "daily")

        def test_stale_scan_floor_covers_the_whole_window_and_exceeds_10_days(self):
            as_of = ts("2026-11-26 15:00").to_pydatetime()
            for tf in ("15m", "1h", "1day"):
                days = (as_of - sc.stale_scan_floor(tf, as_of, 300)).days
                trading_days_needed = math.ceil(300 / sc._CANDLES_PER_DAY[tf])
                self.assertGreaterEqual(days, trading_days_needed * 7 / 5)     # 5-day trading week
                self.assertGreater(days, 10)

        def test_stale_sql_checks_the_calculation_window_not_ten_days(self):
            captured = []

            class Sess:
                def execute(self, q, params=None):
                    captured.append((q, params))
                    return type("R", (), {"scalar": lambda _s: "timestamp with time zone",
                                          "scalars": lambda _s: type("S", (), {"all": lambda _x: ["AAA"]})()})()
            sc._COLUMN_TYPE_CACHE.clear()
            repo = type("Repo", (), {"has_source_cols": True})()
            with patch.object(sc, "text", lambda q: q), patch.object(sc, "get_repo", return_value=repo):
                out = sc.find_stale_symbols(Sess(), "15m", ts("2026-11-26 12:00").to_pydatetime(), 300)
            self.assertEqual(out, {"AAA"})
            sql, params = captured[-1]
            self.assertNotIn("10 days", sql)
            self.assertIn("DENSE_RANK() OVER (PARTITION BY c.stock_symbol ORDER BY c.candle_start DESC)", sql)
            self.assertIn("w.rn <= :lookback", sql)
            self.assertIn("COALESCE(i.source_updated_at, i.updated_at)", sql)
            self.assertIn("source_candle_count", sql)
            self.assertEqual(params["lookback"], 300)
            self.assertIn("Asia/Kathmandu", sql)                                       # session window applied
            sc._COLUMN_TYPE_CACHE.clear()

        def test_session_window_sql_for_both_column_types(self):
            for typ, needle in (("timestamp with time zone", "candle_start AT TIME ZONE 'Asia/Kathmandu'"),
                                ("timestamp without time zone", "AT TIME ZONE 'Asia/Kathmandu'")):
                sc._COLUMN_TYPE_CACHE[(sc.CANDLE_TABLE, "candle_start")] = typ
                q = sc.session_window_sql(None)
                self.assertIn(needle, q)
                self.assertIn("TIME '11:00:00'", q)
                self.assertIn("< TIME '15:00:00'", q)
            self.assertIn("AT TIME ZONE 'UTC') AT TIME ZONE", q)                      # naive: read in NAIVE_TZ first
            sc._COLUMN_TYPE_CACHE.clear()

        def test_classify_inserted_updated_unchanged(self):
            T = ts("2026-11-26 11:00")
            rec = {"stock_symbol": "A", "timeframe": "15m", "candle_start": T.to_pydatetime(), **{c: 1.0 for c in sc.INDICATOR_COLUMNS}}
            same = {"stock_symbol": "A", "candle_start": T.to_pydatetime(), **{c: 1.0 for c in sc.INDICATOR_COLUMNS}}
            diff = {**same, "rsi_14": 55.0}
            self.assertEqual(sc._classify([rec], {"A": same}, {}), (0, 0, 1))
            self.assertEqual(sc._classify([rec], {"A": diff}, {}), (0, 1, 0))
            self.assertEqual(sc._classify([rec], {}, {}), (1, 0, 0))
            self.assertEqual(sc._classify([rec], None, {"A": T}), (0, 1, 0))

        def test_log_line_reports_the_required_fields(self):
            s_ = FakeSession(sc.SimulatedClock(datetime(2026, 11, 26, 11, 0, 30, tzinfo=sc.NPT)), None)
            r = sc.TimeframeResult("15m", candidates=10, pending=4, upserted=4, inserted=1, updated=2, unchanged=1,
                                   corrections=1, latest_candle=ts("2026-11-26 10:45").tz_convert("UTC"))
            slot = sc.build_day_schedule(date(2026, 11, 26))[3]
            logging.disable(logging.NOTSET)
            self.addCleanup(logging.disable, logging.CRITICAL)
            with self.assertLogs("signal_engine", level="INFO") as cap:
                s_.log_execution(slot, [r], sc.Readiness.READY, 1.5)
            line = cap.output[0]
            for key in ("time_npt=", "tf=15m", "candle=", "actual_candle=2026-11-26 10:45", "ready=ready", "symbols=10",
                        "processed=4", "skipped=6", "failed=0", "corrections=1", "inserted=1", "updated=2",
                        "unchanged=1", "duration="):
                self.assertIn(key, line)


    # ======================================================================================================
    # New-grid schedule + concurrency suites (real threads, barriers and events; no timing-only assertions)
    # ======================================================================================================
    class NewGridSchedule(unittest.TestCase):
        """The 11:00 candle grid: 16 x 15m + 4 x 1h calculations, the daily calculation after the close."""
        D = date(2026, 11, 26)

        def ticks(self, tf):
            return [x for x in sc.build_day_schedule(self.D) if x.stage == "tick" and x.timeframes == (tf,)]

        def test_exactly_16_quarter_hour_calculations_from_11_15_to_15_00(self):
            slots = self.ticks("15m")
            self.assertEqual(len(slots), 16)
            expected = [f"{m // 60}:{m % 60:02d}" for m in range(11 * 60 + 15, 15 * 60 + 1, 15)]
            self.assertEqual([x.at.strftime("%-H:%M") if os.name != "nt" else x.at.strftime("%#H:%M") for x in slots],
                             expected)
            self.assertEqual(slots[0].at.strftime("%H:%M:%S"), "11:15:20")          # first calculation
            self.assertEqual((slots[0].candle_start.strftime("%H:%M"), slots[0].candle_end().strftime("%H:%M")),
                             ("11:00", "11:15"))                                      # ... processes 11:00-11:15
            self.assertEqual((slots[-1].candle_start.strftime("%H:%M"), slots[-1].candle_end().strftime("%H:%M")),
                             ("14:45", "15:00"))                                      # last candle 2:45-3:00

        def test_the_candles_tile_the_session_exactly_and_10_45_is_never_scheduled(self):
            slots = self.ticks("15m")
            for earlier, later in zip(slots, slots[1:]):
                self.assertEqual(earlier.candle_end(), later.candle_start)            # contiguous, no gap / overlap
            self.assertEqual(slots[0].candle_start, sc.at(self.D, time(11, 0)))
            self.assertEqual(slots[-1].candle_end(), sc.at(self.D, time(15, 0)))
            every = sc.build_day_schedule(self.D)
            self.assertFalse(any(x.candle_start is not None and x.candle_start.time() == time(10, 45) for x in every))
            self.assertFalse(any(x.candle_start is not None and x.candle_start < sc.at(self.D, time(11, 0))
                                 for x in every if x.stage == "tick"))
            self.assertNotIn("tick:15m:1100", {x.key for x in every})

        def test_exactly_4_hourly_calculations_at_12_13_14_15(self):
            slots = self.ticks("1h")
            self.assertEqual(len(slots), 4)
            self.assertEqual([(x.at.strftime("%H:%M"), x.candle_start.strftime("%H:%M"), x.candle_end().strftime("%H:%M"))
                              for x in slots],
                             [("12:00", "11:00", "12:00"), ("13:00", "12:00", "13:00"),
                              ("14:00", "13:00", "14:00"), ("15:00", "14:00", "15:00")])

        def test_every_hourly_boundary_is_also_a_quarter_hour_boundary_scheduled_at_the_same_instant(self):
            slots = {x.key: x for x in sc.build_day_schedule(self.D)}
            for hh in ("1200", "1300", "1400", "1500"):
                self.assertEqual(slots[f"tick:15m:{hh}"].at, slots[f"tick:1h:{hh}"].at)
            shared = {x.at for x in self.ticks("1h")} & {x.at for x in self.ticks("15m")}
            self.assertEqual(len(shared), 4)

        def test_daily_is_scheduled_after_the_close_and_once(self):
            daily = [x for x in sc.build_day_schedule(self.D) if x.stage == "daily"]
            self.assertEqual(len(daily), 1)
            self.assertGreaterEqual(daily[0].at, sc.at(self.D, time(15, 5)))
            self.assertGreater(daily[0].at, sc.at(self.D, sc.CLOSE_TIME))
            self.assertEqual(daily[0].timeframes, tuple(sc.DAILY_JOB_TIMEFRAMES))      # the daily alias list, never both here

        def test_confirm_decision_comes_after_the_first_candle_has_been_written(self):
            slots = {x.key: x for x in sc.build_day_schedule(self.D)}
            self.assertGreater(slots["confirm"].at, slots["tick:15m:1115"].at)
            self.assertGreater(slots["confirm"].at, sc.at(self.D, time(11, 15)))

        def test_timezone_is_asia_kathmandu(self):
            for x in sc.build_day_schedule(self.D):
                self.assertEqual(str(x.at.tzinfo), "Asia/Kathmandu")
                self.assertEqual(x.at.utcoffset(), timedelta(hours=5, minutes=45))
            first = self.ticks("15m")[0].at.astimezone(timezone.utc)
            self.assertEqual(first.strftime("%H:%M:%S"), "05:30:20")                    # 11:15:20 NPT == 05:30:20 UTC

        def test_schedule_does_not_depend_on_the_session_window_setting(self):
            base = [(x.key, x.at) for x in sc.build_day_schedule(self.D)]
            with patch.object(sc, "SESSION_FIRST_CANDLE", time(10, 45)):                # legacy history window
                self.assertEqual([(x.key, x.at) for x in sc.build_day_schedule(self.D)], base)

        def test_plan_batches_groups_the_shared_boundary_and_keeps_barriers(self):
            slots = {x.key: x for x in sc.build_day_schedule(self.D)}
            at_12 = [slots["tick:15m:1200"], slots["tick:1h:1200"]]
            batches = sc.plan_batches(sc.plan_due(at_12, sc.at(self.D, time(12, 0), 25)))
            self.assertEqual([[s.key for s, _ in b] for b in batches], [["tick:15m:1200", "tick:1h:1200"]])
            tail = [slots["tick:15m:1500"], slots["tick:1h:1500"], slots["daily"], slots["wrapup"]]
            batches = sc.plan_batches(sc.plan_due(tail, sc.at(self.D, time(15, 9))))
            self.assertEqual([[s.key for s, _ in b] for b in batches],
                             [["tick:15m:1500", "tick:1h:1500"], ["daily"], ["wrapup"]])   # daily / wrap-up never overlap
            lone = sc.plan_batches(sc.plan_due([slots["tick:15m:1215"]], sc.at(self.D, time(12, 15), 25)))
            self.assertEqual(len(lone), 1)
            self.assertEqual(len(lone[0]), 1)


    class Hooked(FakeSession):
        """FakeSession whose process() runs on REAL worker threads and is steered by events / barriers."""

        def __init__(self, clock, **kw):
            super().__init__(clock, None, **kw)
            self.events = []                      # (phase, timeframe, thread ident, clock object, ok)
            self._ev = threading.Lock()
            self.barrier = None                   # both timeframes must be inside process() at the same time
            self.raise_for = {}                   # timeframe -> exception to raise
            self.gate = {}                        # timeframe -> Event to wait for before finishing
            self.entered = {tf: threading.Event() for tf in ("15m", "1h", "1day", "1d")}
            self.ended = {tf: threading.Event() for tf in ("15m", "1h", "1day", "1d")}

        def process(self, timeframes, as_of, stale_only=False):
            tf = timeframes[0]
            with self._ev:
                self.events.append(("start", tf, threading.get_ident(), self.clock, True))
            self.entered[tf].set()
            ok = False
            try:
                if self.barrier is not None:
                    self.barrier.wait(timeout=5)  # raises BrokenBarrierError if the jobs are NOT truly concurrent
                gate = self.gate.get(tf)
                if gate is not None and not gate.wait(timeout=5):
                    raise RuntimeError("gate timeout")
                exc = self.raise_for.get(tf)
                if exc is not None:
                    raise exc
                out = super().process(timeframes, as_of, stale_only)
                ok = True
                return out
            finally:
                with self._ev:
                    self.events.append(("end", tf, threading.get_ident(), self.clock, ok))
                self.ended[tf].set()

        def phases(self, kind):
            return [i for i, e in enumerate(self.events) if e[0] == kind]


    class ConcurrencyTests(unittest.TestCase):
        D = date(2026, 11, 26)

        def boundary(self, hour=12, **kw):
            s_ = Hooked(sc.SimulatedClock(datetime(2026, 11, 26, hour, 0, 20, tzinfo=sc.NPT)), **kw)
            s_.day = sc.DayStatus.TRADING
            slots = {x.key: x for x in sc.build_day_schedule(self.D)}
            return s_, slots[f"tick:15m:{hour}00"], slots[f"tick:1h:{hour}00"]

        # ---- the two jobs really overlap -----------------------------------------------------------------
        def test_15m_and_1h_start_independently_overlap_and_both_finish(self):
            s_, a, b = self.boundary()
            s_.barrier = threading.Barrier(2, timeout=5)      # sequential execution would break this barrier
            s_._run_batch([(a, "normal"), (b, "normal")])
            self.assertEqual(s_.state.get(a.key)["result"], "ok")
            self.assertEqual(s_.state.get(b.key)["result"], "ok")
            starts, ends = s_.phases("start"), s_.phases("end")
            self.assertEqual((len(starts), len(ends)), (2, 2))
            self.assertLess(max(starts), min(ends))           # BOTH had started before EITHER finished
            idents = {e[1]: e[2] for e in s_.events if e[0] == "start"}
            self.assertNotEqual(idents["15m"], idents["1h"])                  # two worker threads
            self.assertNotIn(threading.get_ident(), idents.values())          # neither is the scheduler thread
            self.assertTrue(all(e[4] for e in s_.events if e[0] == "end"))
            self.assertEqual((s_.stats.cycles, s_.stats.written), (2, 2))     # statistics aggregated, none lost
            self.assertEqual(s_._inflight, set())

        def test_each_worker_has_its_own_clock_branch_and_readiness_context(self):
            s_, a, b = self.boundary()
            base = s_.clock
            s_._run_batch([(a, "normal"), (b, "normal")])
            clocks = {e[1]: e[3] for e in s_.events if e[0] == "start"}
            self.assertIsNot(clocks["15m"], clocks["1h"])
            self.assertIsNot(clocks["15m"], base)
            self.assertIs(s_.clock, base)                                      # the scheduler thread keeps the base clock
            self.assertEqual(s_.last_ready, {})                                # worker readiness never leaks out
            # two workers each waited 5 s for a stable count IN PARALLEL: the session moved on by 5 s, not 10 s
            self.assertEqual(s_.clock.now().strftime("%H:%M:%S"), "12:00:25")

        def test_one_timeframes_readiness_wait_does_not_block_the_other(self):
            s_, a, b = self.boundary()
            s_.counts_fn = lambda now, slot: (sc.SlotCounts(0, 100, False) if slot.timeframes == ("15m",)
                                              else sc.SlotCounts(100, 100, False))
            s_._run_batch([(a, "normal"), (b, "normal")])
            self.assertEqual(s_.times(("1h",)), ["12:00:25"])                 # ready at once, not behind the 15m wait
            self.assertEqual(s_.times(("15m",)), ["12:01:50"])                # 12:00:20 + 90 s SIGNAL_READY_TIMEOUT
            self.assertEqual(s_.state.get(a.key)["result"], "ok")
            self.assertEqual(s_.state.get(b.key)["result"], "ok")

        # ---- failure isolation + independent retry --------------------------------------------------------
        def test_15m_failure_does_not_stop_1h_and_is_retried_alone(self):
            s_, a, b = self.boundary()
            s_.raise_for["15m"] = RuntimeError("15m boom")
            s_.gate["1h"] = s_.ended["15m"]                                    # 1h only finishes AFTER 15m has failed
            s_._run_batch([(a, "normal"), (b, "normal")])                      # must not raise
            self.assertEqual(s_.state.get(b.key)["result"], "ok")
            fail = s_.state.get(a.key)
            self.assertEqual((fail["result"], fail["attempts"]), ("failed", 1))
            self.assertIn("retry_at", fail)
            s_.raise_for.clear()
            s_.clock.sleep(sc.SLOT_RETRY_DELAY_SECONDS)
            s_._execute(a, "normal")                                           # the 15m retry runs alone
            self.assertEqual((s_.state.get(a.key)["result"], s_.state.get(a.key)["attempts"]), ("ok", 2))
            self.assertEqual(s_.state.get(b.key)["attempts"], 1)               # 1h was NOT re-run
            self.assertEqual(len([e for e in s_.events if e[:2] == ("start", "1h")]), 1)

        def test_1h_failure_does_not_stop_15m_and_is_retried_alone(self):
            s_, a, b = self.boundary()
            s_.raise_for["1h"] = RuntimeError("1h boom")
            s_.gate["15m"] = s_.ended["1h"]
            s_._run_batch([(a, "normal"), (b, "normal")])
            self.assertEqual(s_.state.get(a.key)["result"], "ok")
            self.assertEqual((s_.state.get(b.key)["result"], s_.state.get(b.key)["attempts"]), ("failed", 1))
            s_.raise_for.clear()
            s_.clock.sleep(sc.SLOT_RETRY_DELAY_SECONDS)
            s_._execute(b, "normal")
            self.assertEqual((s_.state.get(b.key)["result"], s_.state.get(b.key)["attempts"]), ("ok", 2))
            self.assertEqual(s_.state.get(a.key)["attempts"], 1)

        def test_lost_lock_in_one_worker_is_raised_after_the_sibling_finished_cleanly(self):
            s_, a, b = self.boundary()
            s_.raise_for["15m"] = sc.LockLost("simulated")
            s_.gate["15m"] = s_.entered["1h"]                                  # 1h is already past its abort check ...
            s_.gate["1h"] = s_.ended["15m"]                                    # ... and finishes AFTER the 15m LockLost
            with self.assertRaises(sc.LockLost):
                s_._run_batch([(a, "normal"), (b, "normal")])
            self.assertEqual(s_.state.get(b.key)["result"], "ok")              # sibling's finished work is recorded
            self.assertFalse(s_.state.is_final(a.key))                         # the interrupted slot is resumed later
            self.assertNotIn("failed", {v.get("result") for v in s_.state.stages.values()})
            self.assertTrue(s_._abort.is_set())
            self.assertEqual(s_._inflight, set())

        def test_a_sibling_that_has_not_started_is_stopped_without_recording_a_failure(self):
            s_, a, b = self.boundary()
            s_._abort.set()                                                    # what a LockLost in the other worker does
            with self.assertRaises(sc.SessionAborted):
                s_._execute(b, "normal")                                       # aborted at once: nothing is processed
            self.assertEqual(s_.calls, [])
            self.assertEqual(s_.state.stages, {})                              # no "failed" entry: it is simply resumed later
            self.assertEqual(s_._inflight, set())

        # ---- duplicate prevention --------------------------------------------------------------------------
        def test_the_same_slot_cannot_run_twice(self):
            s_, a, _ = self.boundary()
            release = threading.Event()
            s_.gate["15m"] = release
            first = threading.Thread(target=s_._execute, args=(a, "normal"))
            first.start()
            self.assertTrue(s_.entered["15m"].wait(5))
            s_._execute(a, "normal")                                           # in flight: ignored, returns at once
            release.set()
            first.join(5)
            self.assertFalse(first.is_alive())
            s_._execute(a, "normal")                                           # finished: ignored as well
            self.assertEqual(len([e for e in s_.events if e[:2] == ("start", "15m")]), 1)
            self.assertEqual(s_.state.get(a.key)["result"], "ok")

        # ---- database session ownership ---------------------------------------------------------------------
        def test_workers_use_independent_sessions_and_never_share_one(self):
            registry, lock = [], threading.Lock()

            class Tracked:
                def __init__(self):
                    self.users, self.closed = set(), False
                    with lock:
                        registry.append(self)

                def touch(self):
                    self.users.add(threading.get_ident())

                def execute(self, *a, **k):
                    self.touch()
                    return type("R", (), {"scalar": lambda _s: datetime.now(timezone.utc)})()

                def commit(self):
                    self.touch()

                def rollback(self):
                    self.touch()

                def close(self):
                    self.closed = True

                def __enter__(self):
                    self.touch()
                    return self

                def __exit__(self, *exc):
                    self.close()

            both_inside = threading.Barrier(2, timeout=5)
            as_of = ts("2026-11-27 15:10")
            latest = {"A": ts("2026-11-27 14:45").tz_convert("UTC"), "B": ts("2026-11-27 14:45").tz_convert("UTC")}
            repo = MagicMock()

            def upsert(session, records):
                session.touch()
                return len(records)
            repo.upsert.side_effect = upsert

            def candles(session, symbols, timeframe, lookback, as_of_):
                session.touch()
                both_inside.wait()                    # BOTH timeframes read at the same time, each on its own session
                return {s: sc._make_candles([100.0] * 40, [10] * 40, timeframe).assign(stock_symbol=s) for s in symbols}
            results = {}

            def go(tf):
                results[tf] = sc.run_cycle([tf], as_of, force=True)[0]
            with patch.object(sc, "SessionLocal", Tracked), patch.object(sc, "get_repo", return_value=repo), \
                 patch.object(sc, "find_latest_completed", return_value=latest), \
                 patch.object(sc, "get_processed_candles", return_value={}), \
                 patch.object(sc, "get_candles_batch", side_effect=candles), \
                 patch.object(sc, "filter_completed_candles", side_effect=lambda c, *a: c):
                threads = [threading.Thread(target=go, args=(tf,)) for tf in ("15m", "1h")]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join(15)
            self.assertEqual({tf: (r.upserted, r.failed_batches, r.calc_failures) for tf, r in results.items()},
                             {"15m": (2, 0, 0), "1h": (2, 0, 0)})
            self.assertGreaterEqual(len(registry), 4)                          # scan + batch session per timeframe
            self.assertTrue(all(len(x.users) == 1 for x in registry))          # no session touched by two threads
            self.assertTrue(all(x.closed for x in registry))                   # every session closed (no leaks)

        # ---- thread-level locks -----------------------------------------------------------------------------
        def test_different_timeframes_are_not_serialised_but_the_same_timeframe_is(self):
            overlap = threading.Barrier(2, timeout=5)
            seen = {"now": 0, "max": 0}
            guard = threading.Lock()

            def fake(tf, as_of, recompute=False, stale_only=False):
                with guard:
                    seen["now"] += 1
                    seen["max"] = max(seen["max"], seen["now"])
                try:
                    if tf in ("15m", "1h") and fake.rendezvous:
                        overlap.wait()                 # only passes when 15m and 1h are inside AT THE SAME TIME
                    else:
                        time_module.sleep(0.02)
                finally:
                    with guard:
                        seen["now"] -= 1
                return sc.TimeframeResult(tf)
            out, errors = {}, []

            def go(key, tfs):
                try:
                    out[key] = sc.run_cycle(tfs, ts("2026-11-27 12:00"), force=True)
                except Exception as exc:  # noqa: BLE001
                    errors.append(exc)
            with patch.object(sc, "process_timeframe", side_effect=fake):
                fake.rendezvous = True                                          # (1) 15m || 1h must overlap
                t1 = threading.Thread(target=go, args=("a", ["15m"]))
                t2 = threading.Thread(target=go, args=("b", ["1h"]))
                for t in (t1, t2):
                    t.start()
                for t in (t1, t2):
                    t.join(10)
                self.assertEqual(errors, [])
                self.assertEqual([r.failed_batches for r in out["a"] + out["b"]], [0, 0])
                self.assertEqual(seen["max"], 2)
                fake.rendezvous = False                                         # (2) the SAME timeframe never overlaps
                seen["max"] = 0
                threads = [threading.Thread(target=go, args=(f"x{i}", ["15m"])) for i in range(4)]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join(10)
                self.assertEqual(seen["max"], 1)
                seen["max"] = 0                                                  # (3) 1day and 1d are ONE logical series
                threads = [threading.Thread(target=go, args=(f"d{i}", [tf])) for i, tf in enumerate(("1day", "1d", "1day", "1d"))]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join(10)
                self.assertEqual(seen["max"], 1)

        def test_registry_lock_is_never_held_while_processing(self):
            held_during = []

            def fake(tf, as_of, recompute=False, stale_only=False):
                held_during.append(sc._RUN_LOCK.locked())
                return sc.TimeframeResult(tf)
            with patch.object(sc, "process_timeframe", side_effect=fake):
                sc.run_cycle(["15m", "1h"], ts("2026-11-27 12:00"), force=True)
            self.assertEqual(held_during, [False, False])

        def test_statistics_and_ledger_survive_concurrent_writers(self):
            stats = sc.SessionStats()
            errors = []

            def hammer_stats():
                try:
                    for _ in range(2000):
                        stats.add([sc.TimeframeResult("15m", pending=1, upserted=2, calc_failures=1, insufficient=3)])
                except Exception as exc:  # noqa: BLE001
                    errors.append(exc)
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "state.json"
                state = sc.SessionState(path, self.D)

                def hammer_ledger(n):
                    try:
                        for i in range(20):
                            state.mark(f"tick:{n}:{i}", "ok", datetime(2026, 11, 26, 12, 0, tzinfo=sc.NPT), attempts=1)
                    except Exception as exc:  # noqa: BLE001
                        errors.append(exc)
                threads = [threading.Thread(target=hammer_stats) for _ in range(8)] + \
                         [threading.Thread(target=hammer_ledger, args=(n,)) for n in range(8)]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join(30)
                self.assertEqual(errors, [])
                self.assertEqual((stats.cycles, stats.pending, stats.written, stats.calc_failures, stats.insufficient),
                                 (16000, 16000, 32000, 16000, 48000))
                self.assertEqual(len(json.loads(path.read_text())["stages"]), 160)   # valid JSON, nothing lost
                self.assertEqual([p.name for p in path.parent.iterdir()], ["state.json"])   # no temp-file leftovers

        def test_lock_heartbeat_is_safe_from_several_threads(self):
            srv, errors = FakePg(), []
            with patch.object(sc, "text", lambda q: q):
                lock = sc.ProcessLock("t", srv.connect)
                self.assertTrue(lock.acquire())

                def beat():
                    try:
                        for _ in range(50):
                            lock.heartbeat(force=True)
                    except Exception as exc:  # noqa: BLE001
                        errors.append(exc)
                threads = [threading.Thread(target=beat) for _ in range(6)]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join(10)
                self.assertEqual(errors, [])
                self.assertTrue(lock.held)
                lock.release()
                self.assertEqual(srv.owner, {})

        def test_no_lock_flag_still_means_no_process_lock(self):
            self.assertIsNone(sc.acquire_run_lock(False))

        def test_simulated_clock_branches_are_independent_and_rejoin_at_the_latest(self):
            clock = sc.SimulatedClock(datetime(2026, 11, 26, 12, 0, 0, tzinfo=sc.NPT))
            a, b = clock.fork(), clock.fork()
            a.sleep(30)
            b.sleep(10)
            self.assertEqual(clock.now().strftime("%H:%M:%S"), "12:00:00")
            clock.join([a, b])
            self.assertEqual(clock.now().strftime("%H:%M:%S"), "12:00:30")
            real = sc.RealClock()
            self.assertIs(real.fork(), real)

        # ---- the whole day through the real scheduler path ---------------------------------------------------
        def test_full_day_every_shared_boundary_runs_both_jobs_at_the_same_time(self):
            class Boundary(FakeSession):
                def __init__(self, *a, **k):
                    super().__init__(*a, **k)
                    self.barriers = {k: threading.Barrier(2, timeout=5) for k in ("12:00", "13:00", "14:00", "15:00")}

                def process(self, timeframes, as_of, stale_only=False):
                    if tuple(timeframes) in (("15m",), ("1h",)):
                        barrier = self.barriers.get(self.clock.now().strftime("%H:%M"))
                        if barrier is not None:
                            barrier.wait()             # BrokenBarrierError (= failed slot) unless truly concurrent
                    return super().process(timeframes, as_of, stale_only)
            s_ = Boundary(sc.SimulatedClock(datetime(2026, 11, 26, 10, 0, tzinfo=sc.NPT)), None, single_day=True)
            self.assertEqual(s_.run(), 0)
            self.assertEqual(len(s_.times(("15m",))), 16)
            self.assertEqual(len(s_.times(("1h",))), 4)
            self.assertTrue(all(not b.broken and b.n_waiting == 0 for b in s_.barriers.values()))
            for key, entry in s_.state.stages.items():
                if key.startswith("tick:1h"):
                    self.assertEqual((entry["result"], entry["attempts"]), ("ok", 1), key)

        def test_catch_up_with_both_timeframes_due_runs_them_concurrently_and_coalesces_the_rest(self):
            class CatchUp(FakeSession):
                def __init__(self, *a, **k):
                    super().__init__(*a, **k)
                    self.barriers = {m: threading.Barrier(2, timeout=5) for m in ("13:10", "14:00", "15:00")}

                def process(self, timeframes, as_of, stale_only=False):
                    if tuple(timeframes) in (("15m",), ("1h",)):
                        barrier = self.barriers.get(self.clock.now().strftime("%H:%M"))
                        if barrier is not None:
                            barrier.wait()
                    return super().process(timeframes, as_of, stale_only)
            s_ = CatchUp(sc.SimulatedClock(datetime(2026, 11, 26, 13, 10, tzinfo=sc.NPT)), None, single_day=True)
            self.assertEqual(s_.run(), 0)
            # 13:10: ONE catch-up per timeframe, both at the same instant (the 15m 13:00 grid tick + the 1h 13:00 tick)
            self.assertEqual((s_.times(("15m",))[0], s_.times(("1h",))[0]), ("13:10:00", "13:10:00"))
            self.assertEqual((len(s_.times(("15m",))), len(s_.times(("1h",)))), (1 + 8, 1 + 2))
            self.assertTrue(all(not b.broken and b.n_waiting == 0 for b in s_.barriers.values()))
            ledger = {k: v["result"] for k, v in s_.state.stages.items() if k.startswith("tick:")}
            self.assertEqual(ledger["tick:15m:1245"], "coalesced")             # missed slots coalesced, never lost
            self.assertEqual(ledger["tick:15m:1300"], "caught_up")
            self.assertNotIn("failed", ledger.values())


    loader = unittest.TestLoader()
    suite = unittest.TestSuite(
        loader.loadTestsFromTestCase(case)
        for case in (Maths, Cleaning, Schedule, ScheduleTable, ReadinessTests, DataHandling, WarmUp, LockTests,
                     TimeframeAndSql, NewGridSchedule, ConcurrencyTests, SessionLifecycle, Processing, Postgres))
    logging.disable(logging.CRITICAL)
    try:
        return unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful()
    finally:
        logging.disable(logging.NOTSET)


# ==========================================================================
# 11. SQL checks and recommended indexes (--print-sql; nothing is executed)
# ==========================================================================
SQL_REFERENCE = r"""
-- Read-only checks (psql)
-- 1. Stocks in market_candles
SELECT COUNT(DISTINCT stock_symbol) FROM market_candles;
-- 2. Indicator records
SELECT timeframe, COUNT(*) FROM technical_indicators GROUP BY 1 ORDER BY 1;
-- 3. Available timeframes
SELECT timeframe, COUNT(*), MIN(candle_start), MAX(candle_start) FROM market_candles GROUP BY 1 ORDER BY 1;
-- 4. Latest candle vs stored indicator. The newest candle may still be forming during market hours.
--    'no record' is expected for series with fewer than 9 candles.
WITH c AS (SELECT stock_symbol, timeframe, MAX(candle_start) latest, COUNT(DISTINCT candle_start) n
           FROM market_candles GROUP BY 1, 2)
SELECT c.*, i.candle_start AS stored,
       CASE WHEN i.stock_symbol IS NULL THEN 'no record'
            WHEN i.candle_start < c.latest THEN 'behind' ELSE 'ok' END AS status
FROM c LEFT JOIN technical_indicators i USING (stock_symbol, timeframe)
ORDER BY status, 1, 2;
-- 5. Missing indicator records only
SELECT c.stock_symbol, c.timeframe, COUNT(*) AS candles
FROM market_candles c
WHERE NOT EXISTS (SELECT 1 FROM technical_indicators i
                  WHERE i.stock_symbol = c.stock_symbol AND i.timeframe = c.timeframe)
GROUP BY 1, 2 ORDER BY 1, 2;
-- 6. Duplicate indicator rows (must return nothing)
SELECT stock_symbol, timeframe, COUNT(*) FROM technical_indicators GROUP BY 1, 2 HAVING COUNT(*) > 1;
-- 7. Duplicate source candles
SELECT stock_symbol, timeframe, candle_start, COUNT(*) FROM market_candles
GROUP BY 1, 2, 3 HAVING COUNT(*) > 1 ORDER BY 4 DESC LIMIT 50;
-- 8. Source OHLCV issues (investigate; never auto-fill)
SELECT * FROM market_candles
WHERE close IS NULL OR close <= 0 OR volume < 0
   OR high < GREATEST(open, close, low)
   OR low > LEAST(open, close, high)
   OR candle_start > now();
-- 9. Orphan or impossible values (must return nothing)
SELECT * FROM technical_indicators
WHERE rsi_14 NOT BETWEEN 0 AND 100 OR bb_upper < bb_middle OR bb_middle < bb_lower
   OR rvol_20 < 0 OR candle_start > now();
-- 10. Column types (needed to set SIGNAL_NAIVE_TZ and check numeric precision)
SELECT table_name, column_name, data_type, numeric_precision, numeric_scale
FROM information_schema.columns
WHERE table_name IN ('market_candles', 'technical_indicators') ORDER BY 1, ordinal_position;

-- 11. Daily timeframe aliases actually stored (the engine processes ONE of them; see resolve_daily_timeframes)
SELECT timeframe, COUNT(*), MAX(candle_start) FROM market_candles WHERE timeframe IN ('1day', '1d') GROUP BY 1;
-- 12. Candles outside the market session window (excluded by the engine; informational)
SELECT timeframe, COUNT(*) FROM market_candles
WHERE timeframe IN ('15m', '1h')
  AND (CAST(candle_start AT TIME ZONE 'Asia/Kathmandu' AS time) < TIME '11:00' OR
       CAST(candle_start AT TIME ZONE 'Asia/Kathmandu' AS time) >= TIME '15:00')   -- timestamptz columns only
GROUP BY 1;
-- 13. Duplicate-candle ordering needs created_at/updated_at; confirm both exist
SELECT column_name FROM information_schema.columns
WHERE table_name = 'market_candles' AND column_name IN ('created_at', 'updated_at');

-- OPTIONAL, ADDITIVE migration (nullable columns, no rewrite, safe to run on a live table). The engine detects the
-- columns and then records WHICH source version each row used (precise, clock-skew-free correction detection):
ALTER TABLE technical_indicators
    ADD COLUMN IF NOT EXISTS source_updated_at  timestamptz,
    ADD COLUMN IF NOT EXISTS source_candle_count integer;
-- Rows written before the migration keep NULL and fall back to updated_at until their next recalculation.
-- Helps correction detection scan (candles corrected recently):
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_candles_tf_updated ON market_candles (timeframe, updated_at);

-- Check existing indexes first (\d market_candles). CONCURRENTLY cannot run inside a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_candles_sym_tf_start
    ON market_candles (stock_symbol, timeframe, candle_start DESC);
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_candles_tf_sym_start
    ON market_candles (timeframe, stock_symbol, candle_start DESC);
-- Run only if no such constraint exists AND validation query 6 returns no rows.
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS uq_indicators_symbol_tf
    ON technical_indicators (stock_symbol, timeframe);
"""


class RedactingFormatter(logging.Formatter):
    """Mask passwords in URLs / DSNs, including those inside tracebacks."""

    def format(self, record: logging.LogRecord) -> str:
        out = re.sub(r"(://[^:/@\s]+:)[^\s]+@", r"\1***@", super().format(record))
        return re.sub(r"(password\s*=\s*)('[^']*'|\S+)", r"\1***", out, flags=re.I)


def _main(argv: Optional[Sequence[str]] = None) -> int:
    p = argparse.ArgumentParser(description="NEPSE technical indicator engine (calculation + scheduler)")
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--run", action="store_true",
                      help="run the daily session engine (add --single-day to exit after today's session)")
    mode.add_argument("--once", action="store_true", help="run one catch-up cycle (writes to DB) and exit")
    mode.add_argument("--calc", action="store_true", help="calculate and PRINT indicators (no DB writes)")
    mode.add_argument("--diagnose", action="store_true", help="timestamps, candle alignment, constraints")
    mode.add_argument("--quality-check", action="store_true", help="read-only source candle quality report")
    mode.add_argument("--self-test", action="store_true", help="run DB-free maths tests")
    mode.add_argument("--verify-schema", action="store_true", help="check tables/columns exist")
    mode.add_argument("--test", action="store_true", help="run the built-in test suite")
    mode.add_argument("--print-sql", action="store_true", help="print validation and index SQL")
    mode.add_argument("--list-symbols", action="store_true", help="print all symbols in market_candles")
    p.add_argument("--symbol", action="append", help="--calc: symbol (repeatable); default all")
    p.add_argument("--timeframe", action="append", choices=list(TIMEFRAMES), help="repeatable")
    p.add_argument("--lookback", type=int, default=DEFAULT_LOOKBACK, help="--calc: candles of history")
    p.add_argument("--tail", type=int, default=5, help="--calc: rows to print per symbol/timeframe")
    p.add_argument("--as-of", help="--once/--calc: ISO time (naive = Asia/Kathmandu), default now")
    p.add_argument("--force", action="store_true", help="--once / --run: ignore the trading-day checks")
    p.add_argument("--recompute", action="store_true", help="--once: recalculate all symbols")
    p.add_argument("--no-lock", action="store_true",
                   help="--run/--once: do NOT take the PostgreSQL advisory lock (only if a pooler makes it unusable)")
    p.add_argument("--single-day", action="store_true", help="--run: today's session only, then exit (CI)")
    p.add_argument("--max-wait-minutes", type=float, default=MAX_WAIT_BEFORE_WAKE_MINUTES,
                   help="--run --single-day: exit at once when started more than this many minutes before the 10:25 "
                        "wake (default %(default)s; negative = wait however long it takes)")
    p.add_argument("--state-file", default=str(STATE_PATH),
                   help="--run: stage-ledger JSON file (default %(default)s; 'none' = in memory only)")
    p.add_argument("--simulate-clock", help="--run: replay with a virtual NPT clock starting at this ISO time "
                                            "(sleeping is instant; DB writes are REAL - use a test database)")
    p.add_argument("--log-level", default=os.getenv("LOG_LEVEL", "INFO"))
    args = p.parse_args(argv)

    log_format = "%(asctime)s %(levelname)-7s %(name)s: %(message)s"
    logging.basicConfig(level=args.log_level.upper(), format=log_format)
    for handler in logging.getLogger().handlers:
        handler.setFormatter(RedactingFormatter(log_format))

    if args.test:
        return 0 if run_tests() else 1
    if args.print_sql:
        print(SQL_REFERENCE)
        return 0
    if args.self_test:
        return 0 if run_self_test() else 1
    if args.run:
        clock = None
        if args.simulate_clock:
            start = datetime.fromisoformat(args.simulate_clock)
            clock = SimulatedClock(start if start.tzinfo else start.replace(tzinfo=NPT))
        state_path = None if args.state_file.lower() == "none" else Path(args.state_file)
        return run_engine(single_day=args.single_day, force=args.force, clock=clock, state_path=state_path,
                          max_wait_minutes=args.max_wait_minutes, use_lock=not args.no_lock)

    as_of = None
    if args.as_of:
        as_of = datetime.fromisoformat(args.as_of)
        as_of = as_of.replace(tzinfo=NPT) if as_of.tzinfo is None else as_of.astimezone(NPT)

    try:
        if args.diagnose:
            diagnose()
        elif args.quality_check:
            with SessionLocal() as session:
                print_quality_report(session)
        elif args.once:
            try:
                lock = acquire_run_lock(not args.no_lock)
            except LockBusy as exc:
                logger.warning("LOCK %s: --once not run", exc)
                return 0
            try:
                tfs = args.timeframe
                if not tfs:
                    SignalSession(single_day=True).resolve_timeframes()   # one daily alias, never both
                    tfs = list(active_timeframes())
                results = run_cycle(tfs, as_of, force=args.force, recompute=args.recompute, stale_only=True)
            finally:
                if lock is not None:
                    lock.release()
            if any(r.failed_batches or r.calc_failures for r in results):
                return 1
        elif args.verify_schema:
            with SessionLocal() as session:
                problems = verify_schema(session)
            print("Schema OK" if not problems else f"Schema problems: {problems}")
            return 0 if not problems else 1
        elif args.list_symbols:
            with SessionLocal() as session:
                for s in get_all_stock_symbols(session):
                    print(s)
        elif args.calc:
            with SessionLocal() as session:
                result = calculate_all(session, args.symbol, args.timeframe, args.lookback,
                                       as_of=as_of, tail=args.tail)
            with pd.option_context("display.max_columns", None, "display.width", 250):
                print(result.to_string(index=False) if not result.empty else "No results.")
    finally:
        close_database_connection()
    return 0


if __name__ == "__main__":
    sys.exit(_main())