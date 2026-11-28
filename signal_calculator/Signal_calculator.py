"""
Signal_calculator.py
====================

All-in-one NEPSE technical indicator engine (single file):

  Part 1 - calculation : fetch candles from ``market_candles`` and compute
                         RSI, MACD, EMA, Bollinger Bands, volume SMA, RVOL.
  Part 2 - persistence : keep ONE latest row per (stock_symbol, timeframe) in
                         ``technical_indicators`` via an atomic UPSERT, driven by
                         an Asia/Kathmandu market-time scheduler.

Database access reuses the existing ``common.db`` module (engine, SessionLocal,
check_database_connection, close_database_connection). No second engine, no
credentials in this file.

Layout
------
  1. Calculation config        5. Scheduler config + market calendar
  2. Database retrieval        6. Retry helpers + repository (UPSERT)
  3. Data preparation          7. Incremental processing
  4. Pure calculations         8. Scheduler jobs + APScheduler setup
     (+ self-tests)            9. Diagnostics + CLI

Run
---
    python Signal_calculator.py --self-test          # maths checks, DB not touched
    python Signal_calculator.py --verify-schema
    python Signal_calculator.py --list-symbols
    python Signal_calculator.py --calc --symbol NABIL --timeframe 1h --tail 5   # print only
    python Signal_calculator.py --diagnose           # timestamps, alignment, constraint\n    python Signal_calculator.py --quality-check       # read-only OHLCV validation
    python Signal_calculator.py --once [--timeframe 15m] [--force] [--as-of 2026-11-26T12:00]
    python Signal_calculator.py --once --force --recompute   # rebuild all latest rows
    python Signal_calculator.py --run                # long-running scheduler

Requirements (pip install ...)
------------------------------
pandas>=2.0
numpy>=1.24
SQLAlchemy>=2.0,<3
psycopg2-binary>=2.9
APScheduler>=3.10,<4
tzdata; sys_platform == "win32"

Tests and SQL
-------------
    python Signal_calculator.py --test          # set TEST_DATABASE_URL for PostgreSQL tests
    python Signal_calculator.py --print-sql     # validation queries and indexes

## Check before the first write
1. `--diagnose`: if candle_start is `timestamp without time zone` and shows Nepal wall-clock
   values, set `SIGNAL_NAIVE_TZ=Asia/Kathmandu` (default `UTC`). Both tables are assumed to share
   one convention. With timestamptz the setting is ignored.
2. 1h candle starts: for 11:00, 12:00... keep the default; for 10:30, 11:30... set `SIGNAL_HOURLY_MINUTES=0,30`.
3. Compare a few values with your charting tool. Check `volume_sma_20` convention (below).

## Run during trading hours
    SIGNAL_HOLIDAYS=2026-12-25 python Signal_calculator.py --run

Start it before 10:30 under systemd, Docker or a Windows service with restart-on-failure.
Run ONE instance. The holiday list above is an example: use the official NEPSE calendar.

| NPT (Mon-Fri) | Job |
|---|---|
| 10:25 | wake, health and schema check |
| 10:30 | pre-session 15m execution (+20 s) |
| 10:45 to 11:00 | quiet; no scheduled jobs |
| 11:00 to 15:00 | regular 15m, every 15 minutes (+20 s) |
| 12:00 to 15:00 | 1h (+20 s) |
| 15:05 | daily (+20 s) |
| 15:08 | recompute all timeframes, final summary |
| 15:35 | log idle state; wait for next 10:25 wake |

## Settings (environment)
SIGNAL_TRADING_DAYS (mon,tue,wed,thu,fri), SIGNAL_HOLIDAYS, SIGNAL_NAIVE_TZ,
SIGNAL_HOURLY_MINUTES, SIGNAL_BATCH_SIZE (25), SIGNAL_LOOKBACK (100),
SIGNAL_SETTLE_SECONDS (20), SIGNAL_DB_RETRIES (3), SIGNAL_DB_RETRY_DELAY (2),
SIGNAL_CANDLE_TABLE, SIGNAL_INDICATOR_TABLE, LOG_LEVEL (DEBUG shows each symbol).

## Conventions and limits
- volume_sma_20 averages the PREVIOUS 20 candles (excludes the current one). Many charting
  tools include the current candle, so their figure will differ.
- Bollinger uses population standard deviation. RSI uses Wilder smoothing. EMAs are SMA seeded.
- Gaps are not filled; windows count available candles. Missing volume gives an empty RVOL.
- Prices are used as stored; bonus/rights adjustments are the candle source's job.
- Early closes are not modelled (15:00 close assumed).
- Late candle corrections are picked up by the post-close recompute or `--recompute`.

## Architecture
APScheduler (one worker thread) -> scan newest completed candle per symbol -> batches of 25:
one candle query, pure pandas/numpy maths, one UPSERT transaction. A non-transient batch
failure is retried symbol by symbol. Older candles never overwrite newer rows.

## Troubleshooting
| Symptom | Check |
|---|---|
| Nothing processed | trading day, holidays, `--diagnose` timeframes and timestamps |
| Values lag by hours | SIGNAL_NAIVE_TZ |
| "No UNIQUE constraint" warning | --print-sql query 6, then the index SQL (--print-sql) |
| numeric field overflow | query 9; widen the column (rvol_20 can be large) |
| Symbol has no row | fewer than 9 candles, or search log for FAILED |
| 1h one cycle late | SIGNAL_HOURLY_MINUTES, or raise SIGNAL_SETTLE_SECONDS |
| Job missed | restart, or `--once --force` |

Calculation conventions
-----------------------
* Every (stock_symbol, timeframe) series is processed in isolation, sorted
  ascending by ``candle_start``. Stocks / timeframes are never mixed.
* Only COMPLETED candles are used. A candle is complete when its end time
  <= ``as_of`` (default: now, UTC). End time = min(candle_start + timeframe
  length, market close of that local day). Market close defaults to 15:00
  Asia/Kathmandu, so the last 1h candle (14:30-15:00) completes at 15:00 and a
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
              missing volume -> NaN volume average; close <= 0 rows are skipped.
* RVOL      : ``rvol_20`` = volume / volume_sma_20; NaN when the average is 0
              or unavailable (no division by zero).
* Not enough history -> the indicator is NaN (None in ``to_records``); rows are
  never dropped or back-filled.
"""

from __future__ import annotations

import argparse
import logging
import math
import os
import re
import signal
import sys
import threading
import time as time_module
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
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
            WHERE stock_symbol = s.sym AND timeframe = :tf AND close IS NOT NULL {bound}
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
    valid_volume = np.isfinite(volume.to_numpy()) & (volume.to_numpy() >= 0)
    valid = finite_prices & positive_prices & valid_ohlc & valid_volume
    rejected = int((~valid).sum())
    if rejected:
        logger.warning("Rejected %d invalid OHLCV candle(s); reasons include non-finite/non-positive prices, inconsistent OHLC, or invalid volume", rejected)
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
# 5. Scheduler configuration (override via env vars; no credentials here)
# ==========================================================================
NPT = ZoneInfo(MARKET_TZ)

WAKE_TIME = time(10, 25)       # wake/check DB and initialise before pre-session
PRESESSION_EXEC_TIME = time(10, 30)  # begin producing indicators for pre-session candles
QUIET_START = time(10, 45)      # no jobs scheduled during the 15-minute quiet window
OPEN_TIME = time(11, 0)         # normal market session begins
CLOSE_TIME = time(15, 0)        # market closes
DAILY_TIME = time(15, 5)        # final daily calculation
WRAPUP_TIME = time(15, 8)        # post-close recomputation and summary
SLEEP_TIME = time(15, 35)        # enter idle period until next trading day

# NEPSE trades Monday-Friday (2026 schedule). Override if the exchange changes it again.
_DAY_NAMES = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")  # index = date.weekday()
CRON_DAYS = os.getenv("SIGNAL_TRADING_DAYS", "mon,tue,wed,thu,fri").replace(" ", "").lower()
TRADING_WEEKDAYS = frozenset(_DAY_NAMES.index(d) for d in CRON_DAYS.split(","))

BATCH_SIZE = int(os.getenv("SIGNAL_BATCH_SIZE", "25"))          # symbols per transaction
LOOKBACK = int(os.getenv("SIGNAL_LOOKBACK", "100"))             # candles of history per calc
SETTLE_SECONDS = int(os.getenv("SIGNAL_SETTLE_SECONDS", "20"))  # wait for the candle writer
RECENT_DAYS = int(os.getenv("SIGNAL_RECENT_DAYS", "14"))        # window to look for new candles
DB_RETRIES = int(os.getenv("SIGNAL_DB_RETRIES", "3"))
DB_RETRY_DELAY = float(os.getenv("SIGNAL_DB_RETRY_DELAY", "2"))
# Hourly jobs are intentionally fixed at 12:00, 13:00, 14:00 and 15:00 NPT.
# Candle alignment and first-hour pre-session inclusion must be verified against
# source timestamps before enabling any aggregation/combination behavior.
HOURLY_EXECUTION_HOURS = (12, 13, 14, 15)
HOURLY_MINUTES = "0"
PRESESSION_START = time.fromisoformat(os.getenv("SIGNAL_PRESESSION_START", "10:30"))
SESSION_OPEN = time.fromisoformat(os.getenv("SIGNAL_SESSION_OPEN", "11:00"))
# Optional market holidays, e.g. SIGNAL_HOLIDAYS=2026-10-20,2026-10-21
HOLIDAYS: frozenset[date] = frozenset(
    date.fromisoformat(d.strip()) for d in os.getenv("SIGNAL_HOLIDAYS", "").split(",") if d.strip()
)

_UPSERT_COLUMNS = ["candle_start", *INDICATOR_COLUMNS]
_KEY_COLUMNS = ("stock_symbol", "timeframe")


# ==========================================================================
# 5b. Market calendar helpers
# ==========================================================================
def now_npt() -> datetime:
    """Current time in Asia/Kathmandu (never relies on the server timezone)."""
    return datetime.now(NPT)


def is_trading_day(d: date) -> bool:
    """A configured trading weekday and not a configured holiday."""
    return d.weekday() in TRADING_WEEKDAYS and d not in HOLIDAYS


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
             "WHERE timeframe = :tf AND candle_start <= :cut AND close > 0 GROUP BY stock_symbol"),
        params).all()
    latest = {sym: _utc(ts) for sym, ts in old if sym}
    new = session.execute(
        text(f"SELECT stock_symbol, candle_start FROM {CANDLE_TABLE} WHERE timeframe = :tf "
             "AND candle_start > :cut AND candle_start <= :as_of AND close > 0"), params).all()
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


def process_timeframe(timeframe: str, as_of: datetime, recompute: bool = False) -> TimeframeResult:
    """Process every stock for one timeframe.

    By default only symbols with a new completed candle are processed.
    ``recompute`` redoes all of them (picks up corrected / backfilled candles).
    """
    result = TimeframeResult(timeframe)
    repo = get_repo()

    def scan() -> tuple[dict[str, pd.Timestamp], dict[str, pd.Timestamp]]:
        with SessionLocal() as s:
            return find_latest_completed(s, timeframe, as_of), get_processed_candles(s, timeframe)

    latest, processed = retry_db(scan, f"scan {timeframe}")
    result.candidates = len(latest)
    pending = sorted(
        sym for sym, ts in latest.items()
        if recompute or ((sym not in processed or processed[sym] < ts)
                         and (sym, timeframe, ts) not in _INSUFFICIENT)
    )
    result.pending = len(pending)
    if not pending:
        logger.info("[%s] no new completed candles (symbols=%d)", timeframe, result.candidates)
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
              force: bool = False, recompute: bool = False) -> list[TimeframeResult]:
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
                r = process_timeframe(tf, as_of, recompute)
            except Exception:  # noqa: BLE001 - one timeframe must not block the others
                logger.exception("[%s] timeframe failed", tf)
                r = TimeframeResult(tf, failed_batches=1)
            results.append(r)
            logger.info(
                "[%s] as_of=%s symbols=%d pending=%d inserted=%d updated=%d insufficient=%d "
                "calc_failures=%d failed_batches=%d (%.1fs)",
                tf, as_of.strftime("%Y-%m-%d %H:%M:%S%z"), r.candidates, r.pending, r.inserted,
                r.updated, r.insufficient, r.calc_failures, r.failed_batches,
                time_module.monotonic() - started)
    return results


# ==========================================================================
# 8. Scheduler jobs (thin wrappers around run_cycle)
# ==========================================================================
def _logged(name: str):
    """Log start/end of a job and swallow errors so the scheduler keeps running."""
    def deco(fn: Callable[[], None]) -> Callable[[], None]:
        def wrapper() -> None:
            logger.info("JOB START %s", name)
            t0 = time_module.monotonic()
            try:
                fn()
                logger.info("JOB OK    %s (%.1fs)", name, time_module.monotonic() - t0)
            except Exception:  # noqa: BLE001
                logger.exception("JOB FAIL  %s", name)
        wrapper.__name__ = fn.__name__
        return wrapper
    return deco


def _in_intraday_window(now: datetime) -> bool:
    """True during pre-session calculation (10:30-10:45) or regular session (11:00-15:00).

    The 10:45-11:00 quiet gap is intentional.
    """
    t = now.time()
    return (PRESESSION_EXEC_TIME <= t < QUIET_START) or (OPEN_TIME <= t <= CLOSE_TIME)


@_logged("initialize_session")
def job_initialize() -> None:
    """10:25: health-check DB, verify schema, (re)detect UPSERT strategy, reset state."""
    for attempt in range(1, DB_RETRIES + 1):
        if check_database_connection():
            break
        logger.warning("Initialisation: database unreachable (attempt %d/%d)", attempt, DB_RETRIES)
        time_module.sleep(DB_RETRY_DELAY * attempt)
    else:
        raise RuntimeError("Database unreachable at initialisation")
    with SessionLocal() as s:
        problems = verify_schema(s)
    if problems:
        raise RuntimeError(f"Schema problems: {problems}")
    _INSUFFICIENT.clear()
    get_repo(force_new=True)
    logger.info("Session initialised for %s", now_npt().date())


@_logged("process_15m")
def job_15m() -> None:
    now = now_npt()
    if _in_intraday_window(now):
        logger.info("15m execution window active (%s NPT)", now.strftime("%H:%M:%S"))
        run_cycle(["15m"])
    else:
        logger.debug("15m job skipped outside active windows (%s NPT)", now.strftime("%H:%M:%S"))


@_logged("process_1h")
def job_1h() -> None:
    if _in_intraday_window(now_npt()):
        run_cycle(["1h"])


@_logged("process_daily")
def job_daily() -> None:
    run_cycle(DAILY_JOB_TIMEFRAMES)


@_logged("market_wrapup")
def job_wrapup() -> None:
    """15:08: recompute all timeframes (catches late/corrected candles), then summarise."""
    if not is_trading_day(now_npt().date()):
        return
    results = run_cycle(list(TIMEFRAMES), recompute=True)
    failed = sum(r.failed_batches + r.calc_failures for r in results)
    logger.log(logging.ERROR if failed else logging.INFO,
               "FINAL DAILY RUN finished with %d failure(s)", failed)
    with SessionLocal() as s:
        rows = s.execute(text(
            f"SELECT timeframe, COUNT(*), MAX(candle_start) FROM {INDICATOR_TABLE} GROUP BY timeframe ORDER BY 1"
        )).all()
    for tf, n, latest in rows:
        logger.info("WRAP-UP %s: %d symbols stored, newest candle_start=%s", tf, n,
                    _utc(latest).tz_convert(NPT) if latest is not None else None)


@_logged("enter_idle")
def job_enter_idle() -> None:
    """15:35: no more market-data jobs today; scheduler remains asleep until 10:25."""
    logger.info("Daily processing finished. Idle until next scheduled wake at %s NPT.",
                WAKE_TIME.strftime("%H:%M"))


@_logged("startup_catchup")
def job_startup_catchup() -> None:
    """On every start (any day or hour): process completed candles missed while down."""
    run_cycle(list(TIMEFRAMES), force=True)


# ==========================================================================
# 8b. Scheduler construction (APScheduler)
# ==========================================================================
def build_scheduler():
    """Create the BlockingScheduler. Jobs: coalesced, single instance, single worker thread
    (so cycles queue instead of overlapping), 5-minute misfire grace for late wake-ups."""
    from apscheduler.executors.pool import ThreadPoolExecutor
    from apscheduler.schedulers.blocking import BlockingScheduler
    from apscheduler.triggers.combining import OrTrigger
    from apscheduler.triggers.cron import CronTrigger

    sched = BlockingScheduler(
        timezone=MARKET_TZ,
        executors={"default": ThreadPoolExecutor(1)},
        job_defaults={"coalesce": True, "max_instances": 1, "misfire_grace_time": 300},
    )

    def cron(**kw) -> CronTrigger:
        return CronTrigger(day_of_week=CRON_DAYS, timezone=MARKET_TZ, **kw)

    s = SETTLE_SECONDS
    # Daily wake/init at 10:25 NPT. Pre-session execution at 10:30, then deliberately
    # no scheduled work from 10:45 through 10:59. Regular session starts exactly 11:00.
    sched.add_job(job_initialize, cron(hour=WAKE_TIME.hour, minute=WAKE_TIME.minute, second=0),
                  id="wake_initialize", replace_existing=True)
    sched.add_job(job_15m, cron(hour=10, minute=30, second=s),
                  id="process_15m_pre_session", replace_existing=True)
    sched.add_job(  # regular 15m: exactly 11:00, then every 15 minutes through 15:00
        job_15m,
        OrTrigger([cron(hour=11, minute="0,15,30,45", second=s),
                   cron(hour="12-14", minute="0,15,30,45", second=s),
                   cron(hour=15, minute=0, second=s)]),
        id="process_15m_regular", replace_existing=True)
    sched.add_job(job_1h, cron(hour="12,13,14,15", minute=HOURLY_MINUTES, second=s),
                  id="process_1h", replace_existing=True)
    sched.add_job(job_daily, cron(hour=DAILY_TIME.hour, minute=DAILY_TIME.minute, second=s),
                  id="process_daily", replace_existing=True)
    sched.add_job(job_wrapup, cron(hour=WRAPUP_TIME.hour, minute=WRAPUP_TIME.minute, second=0),
                  id="market_wrapup", replace_existing=True)
    sched.add_job(job_enter_idle, cron(hour=SLEEP_TIME.hour, minute=SLEEP_TIME.minute, second=0),
                  id="enter_idle", replace_existing=True)
    return sched


def run_scheduler() -> int:
    logger.info("Starting signal engine: tz=%s days=%s holidays=%d tables=%s->%s",
                MARKET_TZ, CRON_DAYS, len(HOLIDAYS), CANDLE_TABLE, INDICATOR_TABLE)
    for attempt in range(1, 6):  # tolerate a DB that is still starting up
        if check_database_connection():
            break
        logger.warning("Database unreachable (attempt %d/5)", attempt)
        time_module.sleep(5 * attempt)
    else:
        logger.error("Database unreachable; exiting")
        return 1
    logger.info("Database connection OK")

    # Avoid doing catch-up work immediately when launched overnight/after close.
    # The 10:25 scheduled wake performs initialization; missed work can be caught up
    # during the active processing windows. If launched inside an active window, initialise now.
    current = now_npt()
    if WAKE_TIME <= current.time() <= SLEEP_TIME and is_trading_day(current.date()):
        job_initialize()
        if _in_intraday_window(current) or (OPEN_TIME <= current.time() <= CLOSE_TIME):
            job_startup_catchup()
    else:
        logger.info("Started outside daily active window; idling until %s NPT on a trading day",
                    WAKE_TIME.strftime("%H:%M"))
    sched = build_scheduler()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: sched.shutdown(wait=False))
    for job in sched.get_jobs():
        logger.info("Scheduled job %-18s trigger=%s", job.id, job.trigger)
    try:
        sched.start()
    finally:
        close_database_connection()
        logger.info("Scheduler stopped")
    return 0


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
    print("Today is a trading day:", is_trading_day(now_npt().date()))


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

        def test_trading_week(self):
            week = [datetime(2026, 11, d).date() for d in range(22, 29)]  # Sunday..Saturday
            self.assertEqual([sc.is_trading_day(d) for d in week], [False] + [True] * 5 + [False])

        def test_holiday(self):
            d = datetime(2026, 11, 27).date()
            with patch.object(sc, "HOLIDAYS", frozenset({d})):
                self.assertFalse(sc.is_trading_day(d))

        def test_intraday_jobs_gated_by_clock(self):
            for clock, calls in [("10:59", 0), ("11:15", 1), ("15:00:20", 1), ("15:31", 0)]:
                with patch.object(sc, "now_npt", return_value=ts("2026-11-27 " + clock)), \
                     patch.object(sc, "run_cycle") as run:
                    sc.job_15m()
                    self.assertEqual(run.call_count, calls, clock)

        def test_startup_recovers_even_on_weekend(self):
            with patch.object(sc, "run_cycle") as run:
                sc.job_startup_catchup()
            run.assert_called_once_with(list(sc.TIMEFRAMES), force=True)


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
        for case in (Maths, Cleaning, Schedule, Processing, Postgres))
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
    mode.add_argument("--run", action="store_true", help="start the long-running scheduler")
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
    p.add_argument("--force", action="store_true", help="--once: ignore the trading-day check")
    p.add_argument("--recompute", action="store_true", help="--once: recalculate all symbols")
    p.add_argument("--log-level", default=os.getenv("LOG_LEVEL", "INFO"))
    args = p.parse_args(argv)

    logging.basicConfig(level=args.log_level.upper(),
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    for handler in logging.getLogger().handlers:
        handler.setFormatter(RedactingFormatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))

    if args.test:
        return 0 if run_tests() else 1
    if args.print_sql:
        print(SQL_REFERENCE)
        return 0
    if args.self_test:
        return 0 if run_self_test() else 1
    if args.run:
        return run_scheduler()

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
