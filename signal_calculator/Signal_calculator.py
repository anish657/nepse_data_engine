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
| NPT   | Stage      | What happens |
|-------|------------|--------------|
| 10:25 | init       | wake: DB health check, schema check, rebuild UPSERT strategy (runs on EVERY process start) |
| 10:30 | presession | settle anything completed but unprocessed (e.g. yesterday); nothing of today is complete yet |
| 11:00 | tick 15m   | closes the 10:45 PRE-SESSION candle (+20 s). The 10:30 candle completed 10:45 (no run, by design) |
| 11:05 | confirm    | market-day decision (11:05:30): a candle dated today must exist, else "no trading data today" -> exit |
| 11:15-15:00 | tick 15m | every 15 minutes (+20 s); 11:15 is the first REGULAR candle (11:00-11:15) |
| 12:00 13:00 14:00 15:00 | tick 1h | candles 11:00-12:00 ... 14:00-15:00 (+20 s) |
| 15:05 | daily      | 1d candle (+20 s) |
| 15:08 | wrapup     | process leftovers + candles corrected after we read them, verify completeness, final summary |
| 15:35 | idle       | loop mode: log idle, sleep until next 10:25. --single-day: exits right after wrap-up instead |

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
  candle anyway). Missed init/presession/confirm/daily/wrapup run once, immediately.
* A tick waits up to SIGNAL_READY_TIMEOUT seconds for the candle it expects to appear (the floorsheet engine
  writes candles ~3 s after the boundary). On timeout it processes what is complete and the next tick catches up.
* A failed slot is retried (3 attempts, 30 s apart); the data stays consistent because every batch is one transaction.
* Exit code 1 when, after the wrap-up, any symbol is still behind its newest completed candle, or the daily/wrap-up
  stage failed. GitHub annotations and a step summary are written when running under Actions.

Settings (environment)
----------------------
SIGNAL_TRADING_DAYS (default: all days), SIGNAL_HOLIDAYS, SIGNAL_NAIVE_TZ, SIGNAL_BATCH_SIZE (25),
SIGNAL_LOOKBACK (100), SIGNAL_SETTLE_SECONDS (20), SIGNAL_READY_TIMEOUT (90), SIGNAL_DB_RETRIES (3),
SIGNAL_DB_RETRY_DELAY (2), SIGNAL_CANDLE_TABLE, SIGNAL_INDICATOR_TABLE, SIGNAL_STATE_PATH,
LOG_LEVEL (DEBUG shows each symbol).

## Check before the first write
1. `--diagnose`: if candle_start is `timestamp without time zone` and shows Nepal wall-clock
   values, set `SIGNAL_NAIVE_TZ=Asia/Kathmandu` (default `UTC`). With timestamptz the setting is ignored.
2. Candle grid: the floorsheet engine writes 15m candles at 10:30, 10:45 (pre-session) then 11:00, 11:15 ...;
   1h candles at 11:00, 12:00 ... 14:00; the 1d candle at 11:00. The calculator never assumes a grid: it uses
   candle_start + timeframe length, so any grid works as long as the end time is <= market close.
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

## Troubleshooting
| Symptom | Check |
|---|---|
| Nothing processed | SESSION/STAGE log lines: day status, "expected candle not found", --diagnose timeframes |
| Values lag by hours | SIGNAL_NAIVE_TZ |
| "No UNIQUE constraint" warning | --print-sql query 6, then the index SQL (--print-sql) |
| numeric field overflow | query 9; widen the column (rvol_20 can be large) |
| Symbol has no row | fewer than 9 candles, or search log for FAILED |
| Session ended "no trading data" on a trading day | the floorsheet engine wrote no candle by 11:05; re-run the workflow later: the confirm slot is re-checked and the day is caught up |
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
from dataclasses import dataclass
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

# "1day" and "1d" are both accepted; whichever the table does not use is a no-op.
TIMEFRAMES: tuple[str, ...] = ("15m", "1h", "1day", "1d")
DAILY_JOB_TIMEFRAMES = ["1day", "1d"]
_TIMEFRAME_LENGTH = {
    "15m": pd.Timedelta(minutes=15),
    "1h": pd.Timedelta(hours=1),
    "1day": pd.Timedelta(days=1),
    "1d": pd.Timedelta(days=1),  # alias, in case rows use '1d'
}
_DAILY_TIMEFRAMES = {"1day", "1d"}

MARKET_TZ = "Asia/Kathmandu"
MARKET_CLOSE = time(15, 0)
# Zone of the values in a "timestamp WITHOUT time zone" column (ignored for timestamptz).
NAIVE_TZ = os.getenv("SIGNAL_NAIVE_TZ", "UTC")

# Candles fetched per (symbol, timeframe). Slowest indicator needs 34 candles;
# the extra history lets the recursive (EMA / Wilder) values converge.
DEFAULT_LOOKBACK = 100
LOOKBACK = int(os.getenv("SIGNAL_LOOKBACK", "100"))

RSI_PERIOD = 14
MACD_FAST, MACD_SLOW, MACD_SIGNAL = 12, 26, 9
EMA_SHORT, EMA_LONG = 9, 21
BB_PERIOD, BB_STD = 20, 2.0
VOLUME_PERIOD = 20

CANDLE_COLUMNS = ["stock_symbol", "timeframe", "candle_start", "open", "high", "low", "close", "volume"]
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


def _db_param(session: Session, value: datetime) -> datetime:
    """Express a query bound the same way market_candles.candle_start is stored."""
    data_type = session.execute(
        text("SELECT data_type FROM information_schema.columns WHERE table_schema = current_schema() "
             "AND table_name = :t AND column_name = 'candle_start'"), {"t": CANDLE_TABLE}).scalar()
    return _as_naive(value) if data_type == "timestamp without time zone" else value


# Same validity rules as _clean_candles, applied IN SQL so that LIMIT counts only usable candles
# (a few bad rows can no longer leave a symbol with fewer than ``lookback`` valid candles).
_VALID_CANDLE_SQL = (
    "open > 0 AND high > 0 AND low > 0 AND close > 0 "
    "AND high >= GREATEST(open, low, close) AND low <= LEAST(open, high, close) "
    "AND (volume IS NULL OR volume >= 0)"
)


def get_candles_batch(
    session: Session,
    symbols: Sequence[str],
    timeframe: str,
    lookback: int = DEFAULT_LOOKBACK,
    as_of: Optional[datetime] = None,
) -> dict[str, pd.DataFrame]:
    """Newest ``lookback`` candles for each symbol, in ONE query.

    Duplicate candle_start rows resolve to the most recently updated one, and do
    not consume the LIMIT. Incomplete candles are not filtered here.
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
    sql = f"""
        SELECT c.* FROM unnest(CAST(:symbols AS text[])) AS s(sym)
        CROSS JOIN LATERAL (
            SELECT DISTINCT ON (candle_start)
                   stock_symbol, timeframe, candle_start, open, high, low, close, volume
            FROM {CANDLE_TABLE}
            WHERE stock_symbol = s.sym AND timeframe = :tf AND {_VALID_CANDLE_SQL} {bound}
            ORDER BY candle_start DESC, updated_at DESC NULLS LAST
            LIMIT :limit
        ) AS c
    """
    df = pd.DataFrame(session.execute(text(sql), params).all(), columns=CANDLE_COLUMNS)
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
    duplicates = int(out.duplicated(subset=["candle_start"], keep=False).sum())
    if duplicates:
        logger.warning("Detected %d duplicate timestamp row(s); newest source update retained", duplicates)
    out = out.drop_duplicates(subset=["candle_start"], keep="last")
    return out.sort_values("candle_start").reset_index(drop=True)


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
def calculate_for_symbol_timeframe(
    session: Session,
    stock_symbol: str,
    timeframe: str,
    lookback: int = DEFAULT_LOOKBACK,
    as_of: Optional[datetime] = None,
    tail: Optional[int] = None,
    raw: Optional[pd.DataFrame] = None,
) -> pd.DataFrame:
    """Fetch, filter to completed candles, compute indicators for one pair.

    ``tail`` keeps only the last N result rows (warm-up rows are still used for
    the math, they are just not returned).
    """
    if raw is None:
        raw = get_historical_candles(session, stock_symbol, timeframe, lookback, as_of)
    candles = filter_completed_candles(raw, timeframe, as_of)
    if lookback and len(candles) > lookback:      # retrieval keeps a +3 margin for unfinished candles; use exactly `lookback`
        candles = candles.tail(lookback).reset_index(drop=True)
    if candles.empty:
        logger.info("%s %s: no completed candles", stock_symbol, timeframe)
        return pd.DataFrame(columns=RESULT_COLUMNS)
    if len(candles) < MACD_SLOW + MACD_SIGNAL - 1:
        logger.info(
            "%s %s: only %d candles; slower indicators will be NaN", stock_symbol, timeframe, len(candles)
        )
    result = calculate_all_indicators(candles)
    return result.tail(tail).reset_index(drop=True) if tail else result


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
    start = pd.Timestamp("2026-01-04 04:45", tz="UTC")  # 10:30 Asia/Kathmandu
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

    c = _make_candles([100.0] * 3, [1, 1, 1], "1h")  # 10:30, 11:30, 12:30 NPT
    as_of = pd.Timestamp("2026-01-04 07:00", tz="UTC")  # 12:45 NPT
    done = filter_completed_candles(c, "1h", as_of)
    check("completed filter: 12:30 candle excluded at 12:45", len(done) == 2)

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

WAKE_TIME = time(10, 25)             # wake: health + schema check
PRESESSION_EXEC_TIME = time(10, 30)  # pre-session settle (nothing of today is complete yet)
OPEN_TIME = time(11, 0)              # regular session; first tick closes the 10:45 pre-session candle
CLOSE_TIME = time(15, 0)             # market closes
DAILY_TIME = time(15, 5)             # daily (1d) processing
WRAPUP_TIME = time(15, 8)            # leftovers + corrected candles, verification, summary
SLEEP_TIME = time(15, 35)            # idle until the next wake
NO_TRADE_DECISION = time(11, 5)      # the confirm slot (11:05:30): no candle dated today -> no trading data
CONFIRM_SECOND = 30
TICK_MINUTES = (0, 15, 30, 45)
# Hourly ticks at 12:00, 13:00, 14:00, 15:00 close the 11:00-12:00 ... 14:00-15:00 candles.
HOURLY_EXECUTION_HOURS = (12, 13, 14, 15)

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
    """Next wake-up: 10:25 tomorrow. Every day is a candidate; a day without candles ends itself at 11:05."""
    return at(now.astimezone(NPT).date() + timedelta(days=1), WAKE_TIME)


@dataclass(frozen=True)
class Slot:
    """One scheduled unit of work of the daily session."""
    at: datetime                              # when it becomes due (NPT)
    stage: str                                # init | presession | confirm | tick | daily | wrapup | idle
    key: str                                  # unique ledger key within the day
    timeframes: tuple[str, ...] = ()
    candle_start: Optional[datetime] = None   # the candle this slot expects to have just completed (NPT)

    def describe(self) -> str:
        if self.candle_start is None:
            return self.key
        kind = "pre-session candle" if self.candle_start.time() < OPEN_TIME else "candle"
        return f"{self.key} [{kind} {self.candle_start:%H:%M}]"


def build_day_schedule(day: date, settle: Optional[int] = None) -> list[Slot]:
    """The complete NPT timetable of one session, sorted by due time. Pure function (unit-tested)."""
    s = SETTLE_SECONDS if settle is None else settle
    open_dt, close_dt = at(day, OPEN_TIME), at(day, CLOSE_TIME)
    slots = [
        Slot(at(day, WAKE_TIME), "init", "init"),
        Slot(at(day, PRESESSION_EXEC_TIME), "presession", "presession"),
        Slot(at(day, NO_TRADE_DECISION, CONFIRM_SECOND), "confirm", "confirm"),
    ]
    boundary = open_dt
    while boundary <= close_dt:
        hhmm = boundary.strftime("%H%M")
        # boundary 11:00 closes the 10:45 PRE-SESSION candle; 11:15 closes the first regular candle (11:00)
        slots.append(Slot(boundary + timedelta(seconds=s), "tick", f"tick:15m:{hhmm}", ("15m",),
                          boundary - timedelta(minutes=15)))
        if boundary.minute == 0 and boundary.hour in HOURLY_EXECUTION_HOURS:
            slots.append(Slot(boundary + timedelta(seconds=s), "tick", f"tick:1h:{hhmm}", ("1h",),
                              boundary - timedelta(hours=1)))
        boundary += timedelta(minutes=15)
    slots += [
        Slot(at(day, DAILY_TIME, s), "daily", "daily", tuple(DAILY_JOB_TIMEFRAMES), open_dt),
        Slot(at(day, WRAPUP_TIME), "wrapup", "wrapup", tuple(TIMEFRAMES)),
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
    * Older data never overwrites newer data (``candle_start`` guard).
    """

    def __init__(self, bind=engine) -> None:
        self.table = Table(INDICATOR_TABLE, MetaData(), autoload_with=bind)
        missing = [c for c in (*_KEY_COLUMNS, *_UPSERT_COLUMNS, "created_at", "updated_at")
                   if c not in self.table.c]
        if missing:
            raise RuntimeError(f"{INDICATOR_TABLE} is missing columns: {missing}")
        self.conflict_cols = self._detect_conflict_target(bind)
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

    def upsert(self, session: Session, records: list[dict[str, Any]]) -> int:
        """Upsert ``records`` (one per stock/timeframe) inside the caller's transaction."""
        if not records:
            return 0
        now = datetime.now(timezone.utc)
        t = self.table
        if not getattr(t.c.candle_start.type, "timezone", False):
            records = [{**r, "candle_start": _as_naive(r["candle_start"])} for r in records]
        rows = [{**r, "created_at": now, "updated_at": now} for r in records]

        if self.conflict_cols:
            stmt = pg_insert(t).values(rows)
            set_ = {c: stmt.excluded[c] for c in _UPSERT_COLUMNS}
            set_["updated_at"] = stmt.excluded.updated_at
            stmt = stmt.on_conflict_do_update(
                index_elements=list(self.conflict_cols),
                set_=set_,
                where=t.c.candle_start <= stmt.excluded.candle_start,  # never go backwards
            )
            session.execute(stmt)
            return len(rows)

        for r in rows:  # fallback path
            session.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:k, 0))"),
                {"k": f"{INDICATOR_TABLE}:{r['stock_symbol']}:{r['timeframe']}"},
            )
            values = {c: r[c] for c in _UPSERT_COLUMNS}
            res = session.execute(
                update(t)
                .where(t.c.stock_symbol == r["stock_symbol"], t.c.timeframe == r["timeframe"],
                       t.c.candle_start <= r["candle_start"])
                .values(**values, updated_at=now)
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
    pending: int = 0          # symbols whose latest completed candle is new
    upserted: int = 0
    insufficient: int = 0     # not enough history for any indicator yet
    calc_failures: int = 0
    failed_batches: int = 0
    inserted: int = 0
    updated: int = 0


_INSUFFICIENT: set[tuple[str, str, pd.Timestamp]] = set()
_RUN_LOCK = threading.Lock()  # serialises cycles even if invoked from several threads


def find_latest_completed(session: Session, timeframe: str, as_of: datetime) -> dict[str, pd.Timestamp]:
    """Latest COMPLETED candle_start for EVERY symbol of one timeframe, however old.

    Candles older than one timeframe length are certainly complete and are
    aggregated in SQL; only the newest few rows are checked in Python.
    """
    cut = _db_param(session, as_of - _TIMEFRAME_LENGTH[timeframe].to_pytimedelta())
    params = {"tf": timeframe, "cut": cut, "as_of": _db_param(session, as_of)}
    old = session.execute(
        text(f"SELECT stock_symbol, MAX(candle_start) FROM {CANDLE_TABLE} "
             f"WHERE timeframe = :tf AND candle_start <= :cut AND {_VALID_CANDLE_SQL} GROUP BY stock_symbol"),
        params).all()
    latest = {sym: _utc(ts) for sym, ts in old if sym}
    new = session.execute(
        text(f"SELECT stock_symbol, candle_start FROM {CANDLE_TABLE} WHERE timeframe = :tf "
             f"AND candle_start > :cut AND candle_start <= :as_of AND {_VALID_CANDLE_SQL}"), params).all()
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


def find_stale_symbols(session: Session, timeframe: str) -> set[str]:
    """Symbols whose stored indicator row is OLDER than a candle it was computed from.

    A candle (the newest one or one inside the 10-day history window) whose ``updated_at`` is later than the
    indicator row's ``updated_at`` was written / corrected after we calculated: its row must be recomputed.
    Everything else is left alone, so the wrap-up no longer recomputes every symbol blindly.
    """
    rows = session.execute(text(f"""
        SELECT i.stock_symbol FROM {INDICATOR_TABLE} i
        WHERE i.timeframe = :tf AND EXISTS (
            SELECT 1 FROM {CANDLE_TABLE} c
            WHERE c.stock_symbol = i.stock_symbol AND c.timeframe = i.timeframe
              AND c.candle_start <= i.candle_start
              AND c.candle_start > i.candle_start - interval '10 days'
              AND c.updated_at > i.updated_at)"""), {"tf": timeframe}).scalars().all()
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


def _process_batch(repo: IndicatorRepository, timeframe: str, symbols: Sequence[str],
                   as_of: datetime, res: TimeframeResult, processed: dict[str, pd.Timestamp]) -> None:
    """Calculate + upsert one batch in ONE transaction (all-or-nothing)."""
    with SessionLocal() as session:
        try:
            records: list[dict[str, Any]] = []
            failures = insufficient = 0
            candles = get_candles_batch(session, symbols, timeframe, LOOKBACK, as_of)
            for sym in symbols:
                try:
                    out = calculate_for_symbol_timeframe(
                        session, sym, timeframe, LOOKBACK, as_of, tail=1,
                        raw=candles.get(sym, pd.DataFrame(columns=CANDLE_COLUMNS)))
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
                    logger.debug("%s %s skipped: insufficient history", sym, timeframe)
                    _INSUFFICIENT.add((sym, timeframe, pd.Timestamp(rec["candle_start"])))
                    insufficient += 1
                    continue
                logger.debug("%s %s calculated for %s", sym, timeframe, rec["candle_start"])
                records.append(rec)
            written = repo.upsert(session, records)
            session.commit()
        except Exception:
            session.rollback()  # no partial writes
            raise
    updated = sum(r["stock_symbol"] in processed for r in records)
    res.upserted += written
    res.updated += updated
    res.inserted += len(records) - updated
    res.calc_failures += failures
    res.insufficient += insufficient


def process_timeframe(timeframe: str, as_of: datetime, recompute: bool = False,
                      stale_only: bool = False) -> TimeframeResult:
    """Process every stock for one timeframe.

    By default only symbols with a new completed candle are processed.
    ``stale_only`` adds the symbols whose source candles were written / corrected after their indicator row.
    ``recompute`` redoes all of them (picks up corrected / backfilled candles).
    """
    result = TimeframeResult(timeframe)
    repo = get_repo()

    def scan() -> tuple[dict[str, pd.Timestamp], dict[str, pd.Timestamp], set[str]]:
        with SessionLocal() as s:
            stale = find_stale_symbols(s, timeframe) if stale_only and not recompute else set()
            return find_latest_completed(s, timeframe, as_of), get_processed_candles(s, timeframe), stale

    latest, processed, stale = retry_db(scan, f"scan {timeframe}")
    result.candidates = len(latest)
    pending = sorted(
        sym for sym, ts in latest.items()
        if recompute or sym in stale or ((sym not in processed or processed[sym] < ts)
                                         and (sym, timeframe, ts) not in _INSUFFICIENT)
    )
    result.pending = len(pending)
    logger.info("[%s] DB read: newest completed candle for %d symbol(s), %d stored indicator row(s), %d stale, %d pending",
                timeframe, result.candidates, len(processed), len(stale), len(pending))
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
    """Run one processing cycle for the given timeframes (serialised, trading-day gated)."""
    as_of = as_of or now_npt()
    if not force and not is_trading_day(as_of.astimezone(NPT).date()):
        logger.info("Skipping %s: %s is not a trading day", list(timeframes), as_of.date())
        return []
    results: list[TimeframeResult] = []
    with _RUN_LOCK:
        for tf in timeframes:
            started = time_module.monotonic()
            try:
                r = process_timeframe(tf, as_of, recompute, stale_only)
            except Exception:  # noqa: BLE001 - one timeframe must not block the others
                logger.exception("[%s] timeframe failed", tf)
                r = TimeframeResult(tf, failed_batches=1)
            results.append(r)
            logger.info(
                "[%s] CYCLE as_of=%s symbols=%d pending=%d | DB write: ok=%d (inserted=%d updated=%d, committed) "
                "insufficient_history=%d calc_failures=%d failed_batches=%d (%.1fs)",
                tf, as_of.strftime("%Y-%m-%d %H:%M:%S%z"), r.candidates, r.pending, r.upserted, r.inserted,
                r.updated, r.insufficient, r.calc_failures, r.failed_batches,
                time_module.monotonic() - started)
    return results


# ==========================================================================
# 8. Session engine (floorsheet-style daily lifecycle; the only scheduler)
# ==========================================================================
class Probe(str, Enum):
    """Result of ONE read-only market-day check of market_candles."""
    TODAY_FOUND = "today_found"                  # a valid candle dated today (NPT) exists
    NO_TODAY = "no_candle_dated_today"           # query fine: nothing of today
    FAILED = "check_failed"                      # DB error: says NOTHING about trading


class DayStatus(str, Enum):
    UNKNOWN = "unknown"
    TRADING = "trading_day"
    NO_TRADING = "no_trading_data_day"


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
        entry: dict[str, Any] = {"result": result, "at": when.isoformat(),
                                 "attempts": self.attempts(key) if attempts is None else attempts}
        if retry_at is not None:
            entry["retry_at"] = retry_at.isoformat()
        entry.update({k: v for k, v in detail.items() if v is not None})
        self.stages[key] = entry
        self.save()

    def save(self) -> None:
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


class SimulatedClock:
    """Virtual NPT time for tests and ``--simulate-clock``: sleeping advances it instantly."""

    def __init__(self, start: datetime) -> None:
        self._t = start.astimezone(NPT) if start.tzinfo else start.replace(tzinfo=NPT)

    def now(self) -> datetime:
        return self._t

    def sleep(self, seconds: float) -> None:
        self._t += timedelta(seconds=max(seconds, 0))


@dataclass
class SessionStats:
    cycles: int = 0
    pending: int = 0
    written: int = 0
    insufficient: int = 0
    calc_failures: int = 0
    failed_batches: int = 0

    def add(self, results: Sequence[TimeframeResult]) -> None:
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
    """ONE controlled daily session: init -> pre-session -> market-day confirmation -> 15m / 1h ticks ->
    daily -> wrap-up (+ verification) -> idle / exit. Restart-safe: see the module docstring."""

    def __init__(self, clock: Any = None, state_path: Optional[Path] = STATE_PATH, single_day: bool = False,
                 force: bool = False, settle: Optional[int] = None) -> None:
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
        logger.info("DB health check OK: schema verified, UPSERT strategy detected")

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

    def candle_ready(self, slot: Slot) -> bool:
        """Has the candle this slot expects been written (by the floorsheet engine)? One symbol is enough:
        the writer upserts a whole window in a single transaction."""
        assert slot.candle_start is not None

        def query() -> bool:
            with SessionLocal() as s:
                return s.execute(text(
                    f"SELECT 1 FROM {CANDLE_TABLE} WHERE timeframe = ANY(:tfs) AND candle_start = :cs "
                    "AND close > 0 LIMIT 1"),
                    {"tfs": list(slot.timeframes), "cs": _db_param(s, slot.candle_start)}).first() is not None
        return retry_db(query, f"candle-ready {slot.key}")

    def process(self, timeframes: Sequence[str], as_of: datetime, stale_only: bool = False) -> list[TimeframeResult]:
        return run_cycle(list(timeframes), as_of, force=True, stale_only=stale_only)

    def completeness(self, as_of: datetime) -> dict[str, dict[str, Any]]:
        """Per timeframe: symbols whose newest completed candle is NOT yet reflected in technical_indicators."""
        out: dict[str, dict[str, Any]] = {}

        def query() -> None:
            with SessionLocal() as s:
                for tf in TIMEFRAMES:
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

    def _wait_candle_ready(self, slot: Slot) -> bool:
        deadline = self.clock.now() + timedelta(seconds=READY_TIMEOUT_SECONDS)
        waited = False
        while True:
            try:
                if self.candle_ready(slot):
                    if waited:
                        logger.info("DB expected candle %s appeared", slot.candle_start.strftime("%H:%M"))
                    return True
            except Exception:  # noqa: BLE001
                logger.exception("DB candle-ready check failed")
            if self.clock.now() >= deadline:
                logger.warning("DB expected %s candle %s not found after %ds; processing what is complete "
                               "(a later tick catches up)", "/".join(slot.timeframes),
                               slot.candle_start.strftime("%H:%M"), READY_TIMEOUT_SECONDS)
                return False
            waited = True
            self.clock.sleep(READY_POLL_SECONDS)

    # ---- market-day detection ---------------------------------------------------------------------------------
    def _set_day(self, status: DayStatus, why: str) -> None:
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

    def _stage_presession(self, slot: Slot, mode: str) -> dict[str, Any]:
        today = slot.at.date()
        results = self.process(TIMEFRAMES, self.clock.now())
        self.stats.add(results)
        if self._probe_once(today) != Probe.TODAY_FOUND:
            logger.info("SESSION pre-session: no candle of %s yet (expected: the 10:30 candle is written at 10:45)", today)
        logger.info("SESSION pre-session: today's 10:30 / 10:45 candles are NOT complete before 10:45 / 11:00 and are "
                    "never treated as regular candles; the 11:15 tick is the first regular 15m run")
        self._raise_on_failed_batches(results)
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
        if mode == "normal" and slot.candle_start is not None:
            self._wait_candle_ready(slot)
        results = self.process(slot.timeframes, self.clock.now())
        self.stats.add(results)
        self._raise_on_failed_batches(results)
        return {}

    def _stage_daily(self, slot: Slot, mode: str) -> dict[str, Any]:
        return self._stage_tick(slot, mode)

    def _stage_wrapup(self, slot: Slot, mode: str) -> dict[str, Any]:
        today = slot.at.date()
        as_of = self.clock.now()
        if self.day == DayStatus.UNKNOWN and not self.force:
            if self._probe_once(today) == Probe.NO_TODAY:
                self._set_day(DayStatus.NO_TRADING, f"still no candle dated {today} at wrap-up")
        if self.day == DayStatus.NO_TRADING:
            self.verdict, self.verdict_detail = "no_trading", "no candle dated today"
            return {"result": "skipped", "note": "no trading data today"}
        # leftovers + candles that were corrected after we read them (stale_only), then verify
        results = self.process(TIMEFRAMES, as_of, stale_only=True)
        self.stats.add(results)
        report = self.completeness(as_of)
        behind = sum(v["behind"] for v in report.values())
        for tf, v in report.items():
            logger.info("WRAPUP %-5s symbols=%d behind=%d%s", tf, v["symbols"], v["behind"],
                        f" sample={v['sample']}" if v["behind"] else "")
        failed_slots = [k for k in ("daily",) if self.state.get(k).get("result") == "failed_final"]
        if behind or failed_slots:
            self.verdict = "degraded"
            self.verdict_detail = f"{behind} symbol(s) behind after wrap-up; failed stages={failed_slots or '-'}"
        else:
            self.verdict, self.verdict_detail = "completed", "all timeframes up to date"
        s = self.stats
        logger.log(logging.ERROR if self.verdict == "degraded" else logging.INFO,
                   "WRAPUP %s: %s | cycles=%d written=%d insufficient=%d calc_failures=%d failed_batches=%d",
                   self.verdict.upper(), self.verdict_detail, s.cycles, s.written, s.insufficient,
                   s.calc_failures, s.failed_batches)
        self._raise_on_failed_batches(results)
        return {"verdict": self.verdict}

    def _stage_idle(self, slot: Slot, mode: str) -> dict[str, Any]:
        logger.info("SESSION idle: daily processing finished; next wake %s NPT", WAKE_TIME.strftime("%H:%M"))
        return {}

    @staticmethod
    def _raise_on_failed_batches(results: Sequence[TimeframeResult]) -> None:
        failed = sum(r.failed_batches for r in results)
        if failed:
            raise RuntimeError(f"{failed} batch(es) rolled back (database unavailable); will retry")

    # ---- execution --------------------------------------------------------------------------------------------
    def _execute(self, slot: Slot, mode: str) -> None:
        now = self.clock.now()
        if mode == "coalesced":
            self.state.mark(slot.key, "coalesced", now)
            logger.info("RECOVERY %s coalesced into the newest %s tick (the watermark covers every candle since)",
                        slot.key, slot.timeframes[0])
            return
        attempt = self.state.attempts(slot.key) + 1
        late = (now - slot.at).total_seconds()
        logger.info("STAGE START %s mode=%s attempt=%d due=%s late=%.0fs", slot.describe(), mode, attempt,
                    slot.at.strftime("%H:%M:%S"), late)
        if mode in ("catch_up", "late"):
            logger.info("RECOVERY %s handled %.0fs after its slot (catch-up)", slot.key, late)
        t0 = time_module.monotonic()
        try:
            detail = getattr(self, f"_stage_{slot.stage}")(slot, mode)
        except KeyboardInterrupt:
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

    def _next_wake(self, slot: Slot) -> datetime:
        retry = self.state.retry_at(slot.key)
        return max(slot.at, retry) if retry else slot.at

    def run_session(self) -> SessionResult:
        """Run (or resume) today's session. Safe to call again after a crash or on a later start."""
        today = self.clock.now().date()
        self.state = SessionState.load(self.state_path, today)
        self.stats, self.day, self.verdict, self.verdict_detail = SessionStats(), DayStatus.UNKNOWN, None, ""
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
            now = self.clock.now()
            due = [s for s in pending if self._next_wake(s) <= now]
            if not due:
                self._sleep_until(min(self._next_wake(s) for s in pending), f"{pending[0].describe()}")
                continue
            for slot, mode in plan_due(due, now):
                self._execute(slot, mode)
                if self.day == DayStatus.NO_TRADING and slot.stage in ("confirm", "tick"):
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


def run_engine(single_day: bool, force: bool = False, clock: Any = None, state_path: Optional[Path] = STATE_PATH,
               max_wait_minutes: Optional[float] = MAX_WAIT_BEFORE_WAKE_MINUTES) -> int:
    logger.info("SESSION engine: tz=%s days=%s holidays=%d tables=%s->%s lookback=%d batch=%d",
                MARKET_TZ, CRON_DAYS, len(HOLIDAYS), CANDLE_TABLE, INDICATOR_TABLE, LOOKBACK, BATCH_SIZE)
    log_run_context()
    install_signal_handlers()
    session = SignalSession(clock=clock, state_path=state_path, single_day=single_day, force=force)
    try:
        return session.run(max_wait_minutes)
    except KeyboardInterrupt:
        logger.info("SESSION stopped by user / signal: ledger is saved after every stage; re-run to resume")
        return 130
    finally:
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
          "(whether it traded is decided by candles at 11:05)")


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
            self.assertEqual([hms(k) for k in ("init", "presession", "confirm", "daily", "wrapup", "idle")],
                             ["10:25:00", "10:30:00", "11:05:30", "15:05:20", "15:08:00", "15:35:00"])
            t15 = sorted(k for k in slots if k.startswith("tick:15m"))
            self.assertEqual(len(t15), 17)
            self.assertEqual((t15[0], t15[-1]), ("tick:15m:1100", "tick:15m:1500"))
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
            self.assertEqual(hm("tick:15m:1100"), "10:45")     # closes the PRE-SESSION candle, not a regular one
            self.assertEqual(hm("tick:15m:1115"), "11:00")     # first REGULAR candle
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
            self.behind = 0
            self.fail = None            # {"after": time, "tf": ("15m",), "n": int}
            self.crash_at = None

        def health_check(self):
            self.health += 1

        def probe_market_day(self, today):
            self.probes.append(self.clock.now())
            r = self.probe_result
            return r(self.clock.now()) if callable(r) else r

        def candle_ready(self, slot):
            return True if self.ready_at is None else self.ready_at(self.clock.now(), slot)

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
            exp15 = [f"{h:02d}:{m:02d}:20" for h in range(11, 15) for m in (0, 15, 30, 45)] + ["15:00:20"]
            self.assertEqual(s.times(("15m",)), exp15)
            self.assertEqual(s.times(("1h",)), ["12:00:20", "13:00:20", "14:00:20", "15:00:20"])
            self.assertEqual(s.times(("1day", "1d")), ["15:05:20"])
            self.assertEqual(s.calls[0], ("10:30:00", tuple(sc.TIMEFRAMES), False))      # pre-session settle
            self.assertEqual(s.calls[-1], ("15:08:00", tuple(sc.TIMEFRAMES), True))      # wrap-up: stale only
            self.assertEqual(len(s.calls), 1 + 17 + 4 + 1 + 1)
            self.assertEqual(len(set(s.calls)), len(s.calls))                             # nothing twice
            self.assertEqual(s.clock.now().strftime("%H:%M"), "15:08")                    # single-day exits, no idle wait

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
            self.assertNotIn(("10:30:00", tuple(sc.TIMEFRAMES), False), resumed.calls)   # pre-session not repeated
            t15 = resumed.times(("15m",))
            self.assertEqual(t15[0], "12:50:00")                                   # ONE catch-up for the missed 12:45 tick
            self.assertEqual(t15[1:], [f"{h}:{m}:20" for h, m in
                                       [(13, "00"), (13, "15"), (13, "30"), (13, "45"), (14, "00"), (14, "15"),
                                        (14, "30"), (14, "45"), (15, "00")]])
            self.assertEqual(resumed.times(("1h",)), ["13:00:20", "14:00:20", "15:00:20"])   # 12:00 was done before the crash
            self.assertEqual(len(resumed.times(("1day", "1d"))), 1)
            self.assertTrue(done_before)

        def test_lost_ledger_replays_cheaply_never_per_missed_tick(self):
            s = self.session(15, 20)
            self.assertEqual(s.run(), 0)
            self.assertEqual(len(s.times(("15m",))), 1)       # 17 missed ticks -> one catch-up
            self.assertEqual(len(s.times(("1h",))), 1)
            self.assertEqual(len(s.times(("1day", "1d"))), 1)
            self.assertEqual(len([c for c in s.calls if c[2]]), 1)     # one wrap-up
            self.assertEqual(s.clock.now().strftime("%H:%M:%S"), "15:20:00")   # no waiting for 15:35 in single-day mode

        def test_start_after_close_with_a_complete_ledger_does_nothing_twice(self):
            self.assertEqual(self.session(10, 0).run(), 0)
            again = self.session(15, 30)
            self.assertEqual(again.run(), 0)
            self.assertEqual(again.calls, [])                  # every stage already final
            self.assertEqual(again.health, 1)

        def test_day_without_candles_ends_at_the_11_05_decision(self):
            s = self.session(10, 0, )
            s.probe_result = sc.Probe.NO_TODAY
            self.assertEqual(s.run(), 0)
            self.assertEqual([c[0] for c in s.calls], ["10:30:00"])     # only the pre-session settle, no tick processed
            self.assertLess(s.clock.now(), datetime(2026, 11, 26, 11, 7, tzinfo=sc.NPT))
            self.assertEqual(json.loads(self.ledger.read_text())["stages"]["confirm"]["result"], "no_trading")

        def test_no_trading_outcome_is_rechecked_after_a_restart(self):
            first = self.session(10, 0)
            first.probe_result = sc.Probe.NO_TODAY
            first.run()
            later = self.session(13, 0)                        # floorsheet engine recovered: candles exist now
            self.assertEqual(later.run(), 0)
            self.assertEqual(later.times(("15m",))[:2], ["13:00:00", "13:00:20"])   # ONE catch-up, then the live ticks
            self.assertEqual(later.times(("1h",))[:2], ["13:00:00", "13:00:20"])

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
            self.assertEqual(s.times(("15m",))[0], "11:00:55")

        def test_expected_candle_missing_times_out_and_still_processes(self):
            s = self.session(10, 0)
            s.ready_at = lambda now, slot: False
            s.run()
            self.assertEqual(s.times(("15m",))[0], "11:01:50")  # 11:00:20 + 90 s timeout
            self.assertEqual(len(s.times(("15m",))), 17)

        def test_failed_stage_is_retried_then_succeeds(self):
            s = self.session(10, 0)
            s.fail = {"after": time(11, 15), "tf": ("15m",), "n": 2}
            self.assertEqual(s.run(), 0)
            entry = json.loads(self.ledger.read_text())["stages"]["tick:15m:1115"]
            self.assertEqual((entry["result"], entry["attempts"]), ("ok", 3))
            self.assertIn("11:16:20", s.times(("15m",)))

        def test_stage_gives_up_after_three_attempts_and_next_tick_covers(self):
            s = self.session(10, 0)
            s.fail = {"after": time(11, 15), "tf": ("15m",), "n": 3}
            self.assertEqual(s.run(), 0)                      # later ticks + clean verification: not degraded
            self.assertEqual(json.loads(self.ledger.read_text())["stages"]["tick:15m:1115"]["result"], "failed_final")
            self.assertIn("11:30:20", s.times(("15m",)))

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
            st.mark("presession", "ok", datetime(2026, 11, 26, 10, 30, tzinfo=sc.NPT))
            loaded = sc.SessionState.load(self.ledger, self.D)
            self.assertFalse(loaded.is_final("init"))
            self.assertTrue(loaded.is_final("presession"))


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

        def add(self, sym, n, offset=0):
            rows = [{"s": sym, "t": self.start + timedelta(minutes=15 * i), "c": 100 + i % 7}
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
            sc, late = self.sc, self.start + timedelta(days=30)  # older than any recent window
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
            self.assertEqual(self.rows()["AAA"], self.start + timedelta(minutes=600))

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
            self.assertIn(("11:00:20", "10:45"), first)                  # first tick closes the PRE-SESSION candle
            self.assertIn(("11:15:20", "11:00"), first)                  # first REGULAR candle at 11:15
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

        def test_rollback(self):
            sc = self.sc
            repo = sc.IndicatorRepository(self.engine)
            rec = {"stock_symbol": "RB", "timeframe": "15m", "candle_start": self.start,
                   **{n: 1.0 for n in IND}}
            with sc.SessionLocal() as s:
                repo.upsert(s, [rec])
                s.rollback()
            self.assertNotIn("RB", self.rows())


    loader = unittest.TestLoader()
    suite = unittest.TestSuite(
        loader.loadTestsFromTestCase(case)
        for case in (Maths, Cleaning, Schedule, SessionLifecycle, Processing, Postgres))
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
                          max_wait_minutes=args.max_wait_minutes)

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
            results = run_cycle(args.timeframe or list(TIMEFRAMES), as_of, force=args.force,
                                recompute=args.recompute)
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