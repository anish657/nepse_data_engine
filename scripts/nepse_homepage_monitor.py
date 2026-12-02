#!/usr/bin/env python3
"""NEPSE Homepage Market Monitor (homepage only).

Reads market indicators from https://www.nepalstock.com.np/ and UPSERTs one
current-state row into PostgreSQL table market_index_current. No floorsheet
page, floorsheet records, SQLite database, or historical snapshots are used.

Project requirement: common/db.py must expose SessionLocal and
close_database_connection, as used by the existing project scraper.
"""
from __future__ import annotations

import argparse
import json
import logging
import re
import signal
import sys
import time
from datetime import datetime, time as dt_time, timedelta
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo
from pathlib import Path

# Match the project import layout used by the existing scraper.
_PROJECT_PARENT = Path(__file__).resolve().parents[1]
if str(_PROJECT_PARENT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_PARENT))

from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.support.ui import WebDriverWait
from sqlalchemy import text

HOME_URL = "https://www.nepalstock.com.np/"
NPT = ZoneInfo("Asia/Kathmandu")
POLL_SECONDS = 30
SESSION_START = dt_time(10, 52)  # begin before the pre-open publication window
SESSION_END = dt_time(15, 5)     # allow final post-close homepage update
PAGE_LOAD_TIMEOUT = 35
WAIT_FOR_INDEX_SECONDS = 25

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s NPT | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("nepse_homepage_monitor")
STOP = False


def now_npt() -> datetime:
    return datetime.now(NPT)


def stop_handler(_signum, _frame):
    global STOP
    STOP = True
    log.warning("Shutdown requested; finishing current operation...")


def parse_number(value: str | None, *, signed: bool = False) -> Decimal | None:
    if not value:
        return None
    pattern = r"[-+]?\s*\d[\d,]*(?:\.\d+)?" if signed else r"\d[\d,]*(?:\.\d+)?"
    match = re.search(pattern, value.replace("\u00a0", " "))
    if not match:
        return None
    try:
        return Decimal(match.group(0).replace(",", "").replace(" ", ""))
    except InvalidOperation:
        return None


def extract_homepage(driver) -> dict:
    """Extract only values from the homepage DOM shown in the supplied screenshots."""
    result = driver.execute_script(r"""
      const getText = (selector) => {
        const node = document.querySelector(selector);
        return node ? (node.textContent || '').replace(/\\u00a0/g, ' ').trim() : null;
      };
      const summary = Array.from(document.querySelectorAll('.index__points--summary span'))
        .map(node => (node.textContent || '').replace(/\\u00a0/g, ' ').trim())
        .filter(Boolean);
      return {
        index_value: getText('.index__points--point'),
        point_change: getText('.index__points--change'),
        percent_change: getText('.index__points--changepercent'),
        market_datetime: getText('.index__market--date'),
        market_status: getText('.index__market--status'),
        summary,
        source_url: location.href,
        page_title: document.title
      };
    """)
    if not isinstance(result, dict):
        raise RuntimeError("Homepage did not return the expected DOM data")

    summary = result.get("summary") or []
    turnover_text = next((s for s in summary if "turnover" in s.lower()), None)
    shares_text = next((s for s in summary if "traded shares" in s.lower()), None)

    result["index_value_num"] = parse_number(result.get("index_value"))
    result["point_change_num"] = parse_number(result.get("point_change"), signed=True)
    result["percent_change_num"] = parse_number(result.get("percent_change"), signed=True)
    result["total_turnover_num"] = parse_number(turnover_text)
    result["total_traded_shares_num"] = parse_number(shares_text)

    market_dt = result.get("market_datetime") or ""
    if "|" in market_dt:
        result["market_date"], result["displayed_time"] = [x.strip() for x in market_dt.split("|", 1)]
    else:
        result["market_date"] = None
        result["displayed_time"] = market_dt or None

    if result["index_value_num"] is None:
        raise RuntimeError(f"NEPSE index value not found on homepage. Raw DOM values: {result!r}")
    return result


class PostgresWriter:
    """Write the homepage's latest state to the project's configured PostgreSQL DB."""

    UPSERT_SQL = text("""
        INSERT INTO market_index_current (
            id, captured_at, market_date, displayed_time, market_status,
            index_value, point_change, percent_change, total_turnover,
            total_traded_shares, raw_index_value, raw_point_change,
            raw_percent_change, raw_summary, source_url, updated_at
        ) VALUES (
            1, :captured_at, :market_date, :displayed_time, :market_status,
            :index_value, :point_change, :percent_change, :total_turnover,
            :total_traded_shares, :raw_index_value, :raw_point_change,
            :raw_percent_change, CAST(:raw_summary AS JSONB), :source_url,
            CURRENT_TIMESTAMP
        )
        ON CONFLICT (id) DO UPDATE SET
            captured_at = EXCLUDED.captured_at,
            market_date = EXCLUDED.market_date,
            displayed_time = EXCLUDED.displayed_time,
            market_status = EXCLUDED.market_status,
            index_value = EXCLUDED.index_value,
            point_change = EXCLUDED.point_change,
            percent_change = EXCLUDED.percent_change,
            total_turnover = EXCLUDED.total_turnover,
            total_traded_shares = EXCLUDED.total_traded_shares,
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
            session.commit()
        log.info("PostgreSQL ready; table market_index_current ensured")

    def upsert(self, data: dict, captured_at: datetime) -> None:
        params = {
            "captured_at": captured_at,
            "market_date": data.get("market_date"),
            "displayed_time": data.get("displayed_time"),
            "market_status": data.get("market_status"),
            "index_value": data["index_value_num"],
            "point_change": data.get("point_change_num"),
            "percent_change": data.get("percent_change_num"),
            "total_turnover": data.get("total_turnover_num"),
            "total_traded_shares": int(data["total_traded_shares_num"])
                if data.get("total_traded_shares_num") is not None else None,
            "raw_index_value": data.get("index_value"),
            "raw_point_change": data.get("point_change"),
            "raw_percent_change": data.get("percent_change"),
            "raw_summary": json.dumps(data.get("summary", []), ensure_ascii=False),
            "source_url": data.get("source_url", HOME_URL),
        }
        with self.session_factory() as session:
            session.execute(self.UPSERT_SQL, params)
            session.commit()

    def close(self):
        try:
            self.close_database_connection()
        except Exception:
            log.exception("Error while closing PostgreSQL connection pool")


def make_driver(headless: bool = True):
    options = Options()
    if headless:
        options.add_argument("--headless=new")
    options.add_argument("--window-size=1440,1000")
    options.add_argument("--disable-gpu")
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--lang=en-US")
    driver = webdriver.Chrome(options=options)
    driver.set_page_load_timeout(PAGE_LOAD_TIMEOUT)
    return driver


def capture_once(driver, writer: PostgresWriter) -> bool:
    captured_at = now_npt()
    try:
        # Refresh the same homepage tab on each polling cycle.
        if driver.current_url.rstrip("/") != HOME_URL.rstrip("/"):
            driver.get(HOME_URL)
        else:
            driver.refresh()
        WebDriverWait(driver, WAIT_FOR_INDEX_SECONDS, poll_frequency=0.25).until(
            lambda d: d.execute_script(
                "return !!document.querySelector('.index__points--point')"
            )
        )
        data = extract_homepage(driver)
        writer.upsert(data, captured_at)
        log.info(
            "DATABASE UPDATED | index=%s | change=%s | change_pct=%s | turnover=%s | "
            "shares=%s | status=%s | market_time=%s",
            data.get("index_value"), data.get("point_change"),
            data.get("percent_change"), data.get("total_turnover_num"),
            data.get("total_traded_shares_num"), data.get("market_status"),
            data.get("market_datetime"),
        )
        return True
    except Exception:
        log.exception("Homepage capture/database update failed; previous DB row is preserved")
        return False


def next_session_start(now: datetime) -> datetime:
    start = now.replace(hour=SESSION_START.hour, minute=SESSION_START.minute,
                        second=0, microsecond=0)
    if now.timetz().replace(tzinfo=None) >= SESSION_END:
        start += timedelta(days=1)
    elif now < start:
        pass
    else:
        # Already inside today's configured collection window.
        return now
    return start


def sleep_until(target: datetime):
    while not STOP:
        remaining = (target - now_npt()).total_seconds()
        if remaining <= 0:
            return
        time.sleep(min(remaining, 5))


def run(args) -> int:
    signal.signal(signal.SIGINT, stop_handler)
    signal.signal(signal.SIGTERM, stop_handler)

    writer = PostgresWriter()
    driver = None
    try:
        driver = make_driver(headless=not args.show_browser)
        driver.get(HOME_URL)
        log.info("Opened homepage only: %s", HOME_URL)

        if args.once:
            return 0 if capture_once(driver, writer) else 1

        while not STOP:
            now = now_npt()
            start = next_session_start(now)
            if now < start:
                log.info("Waiting until collection starts at %s NPT", start.strftime("%Y-%m-%d %H:%M:%S"))
                sleep_until(start)
                if STOP:
                    break

            # Poll once per minute, aligned to the next wall-clock minute.
            while not STOP:
                now = now_npt()
                if now.timetz().replace(tzinfo=None) > SESSION_END:
                    break
                capture_once(driver, writer)
                # Align the next poll to the next minute boundary, rather than
                # sleeping 60 seconds after page load (which causes drift).
                now = now_npt()
                next_tick = now.replace(second=0, microsecond=0) + timedelta(minutes=1)
                sleep_until(next_tick)

            if STOP:
                break
            # The daily window has ended. The outer loop waits for tomorrow.
            tomorrow = (now_npt() + timedelta(days=1)).replace(
                hour=SESSION_START.hour, minute=SESSION_START.minute, second=0, microsecond=0
            )
            log.info("Today's homepage monitoring window finished; next start: %s", tomorrow)
            sleep_until(tomorrow)
        return 0
    finally:
        if driver is not None:
            try:
                driver.quit()
            except Exception:
                log.exception("Chrome cleanup failed")
        writer.close()
        log.info("Homepage monitor stopped")


def parse_args():
    parser = argparse.ArgumentParser(description="Scrape NEPSE homepage market indicators only and update PostgreSQL")
    parser.add_argument("--once", action="store_true", help="capture homepage once immediately and exit")
    parser.add_argument("--show-browser", action="store_true", help="show Chrome instead of running headless")
    return parser.parse_args()


if __name__ == "__main__":
    try:
        sys.exit(run(parse_args()))
    except Exception as exc:
        log.exception("Fatal homepage monitor error: %s", exc)
        sys.exit(2)
