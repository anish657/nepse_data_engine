"""SQLite + PostgreSQL restart-safety tests. Real SQLite files and a real PostgreSQL; the NEPSE site and the clock are
simulated (no Chrome, no network).

    TEST_DATABASE_URL=postgresql://user:pass@127.0.0.1:5432/floortest pytest tests/floorsheet/test_backup_recovery.py

The database named there is WIPED (its market tables are dropped). Use a throw-away one, never production.
"""
import os
import sqlite3
import subprocess
import sys
import tempfile
import textwrap
import unittest
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from unittest import mock

URL = os.environ.get("TEST_DATABASE_URL")
if not URL:
    raise unittest.SkipTest("TEST_DATABASE_URL is not set")
os.environ["DATABASE_URL"] = URL            # never the DATABASE_URL of .env

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(ROOT / "scripts")]

import floorsheet_backup as fb              # noqa: E402
import floorsheet_scrapper as fs            # noqa: E402
from sqlalchemy import create_engine, text  # noqa: E402
from sqlalchemy.orm import sessionmaker     # noqa: E402

from common.db import engine as pg          # noqa: E402

DAY = date(2026, 12, 9)
NPT = fs.NPT

SNAPSHOT_DDL = """CREATE TABLE market_snapshot (stock_symbol varchar(20) PRIMARY KEY, latest_price numeric,
    open_price numeric, pct_change numeric, total_quantity bigint, total_transactions int, total_amount numeric,
    previous_close numeric, trade_date date, last_trade_at timestamptz)"""


def T(h, m, s=0, day=DAY):
    return datetime(day.year, day.month, day.day, h, m, s, tzinfo=NPT)


def reset_pg():
    with pg.begin() as c:
        c.execute(text("DROP TABLE IF EXISTS floorsheet_trades, floorsheet_meta, market_snapshot, symbol_daily_prices"))
        c.execute(text("DROP FUNCTION IF EXISTS reject_contract() CASCADE"))
        c.execute(text(SNAPSHOT_DDL))


def q(sql, **kw):
    with pg.connect() as c:
        return [tuple(r) for r in c.execute(text(sql), kw)]


class Clock:
    def __init__(self, now):
        self.now = now

    def sleep(self, seconds):
        self.now += timedelta(seconds=max(seconds, 0.001))


class Site:
    """Floorsheet: newest contract first; a trade is visible from `appear`."""

    def __init__(self, clock):
        self.clock, self.trades = clock, []

    def add(self, seq, symbol, qty, rate, appear, day=DAY):
        self.trades.append(dict(contract_no=f"{day:%Y%m%d}04{seq:06d}", symbol=symbol, quantity=str(qty),
                                rate=str(rate), amount=str(Decimal(qty) * Decimal(str(rate))), buyer="1", seller="2",
                                appear=appear))

    def visible(self):
        rows = sorted((t for t in self.trades if t["appear"] <= self.clock.now), key=lambda t: t["contract_no"],
                      reverse=True)
        return [dict(sn=str(len(rows) - i), **{k: v for k, v in t.items() if k != "appear"}) for i, t in enumerate(rows)]


class Pager:
    warm = False

    def __init__(self, site, size=500):
        self.site, self.size, self.snap, self.page, self.pages_read = site, size, [], 0, 0

    def refresh(self):
        self.snap, self.page = self.site.visible(), 0

    load = refresh

    def invalidate(self):
        pass

    def set_page_size(self):
        pass

    def asof(self):
        return self.site.clock.now.replace(microsecond=0)

    def has_rows(self):
        return bool(self.snap)

    def read_page(self):
        self.pages_read += 1
        return self.snap[self.page * self.size:(self.page + 1) * self.size]

    def next_page(self):
        if (self.page + 1) * self.size >= len(self.snap):
            return False
        self.page += 1
        return True


class Browser:
    driver = None

    def get(self):
        return None

    def restart(self):
        pass

    def close(self):
        pass


class TestEngine(fs.Engine):
    def __init__(self, path, site, sink_factory):
        super().__init__(None, None, store_factory=lambda: fs.LocalStore(path), sink_factory=sink_factory)
        self.browser, self.fake_pager = Browser(), Pager(site)

    def get_pager(self):
        return self.fake_pager


def break_pg(sink):
    """A real connection failure: point the sink at a port nobody listens on."""
    dead = sessionmaker(bind=create_engine("postgresql+psycopg2://x:x@127.0.0.1:1/x",
                                           connect_args={"connect_timeout": 2}))
    sink._session = sink.backup._session = dead


def mend_pg(sink):
    from common.db import SessionLocal
    sink._session = sink.backup._session = SessionLocal


class Base(unittest.TestCase):
    def setUp(self):
        reset_pg()
        self.clock = Clock(T(10, 0))
        for name, value in (("npt_now", lambda: self.clock.now), ("interruptible_sleep", self.clock.sleep)):
            patcher = mock.patch.object(fs, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = Path(tmp.name) / "local.db"
        self.site = Site(self.clock)

    def engine(self):
        e = TestEngine(self.db, self.site, fs.PgSink)
        self.addCleanup(e.release_resources)
        return e

    def seed(self, n=25, start=1, when=None):
        for i in range(start, start + n):
            self.site.add(i, f"SYM{i % 3}", 10 + i, 100 + i % 7, when or T(10, 45))

    def lose_disk(self):
        for f in self.db.parent.rglob("*"):
            if f.is_file():
                f.unlink()

    def local(self, sql="SELECT COUNT(*) FROM trades"):
        con = sqlite3.connect(self.db)
        try:
            return con.execute(sql).fetchall()
        finally:
            con.close()

    def pg_count(self):
        return q("SELECT COUNT(*) FROM floorsheet_trades")[0][0]

    def summaries(self):
        return (q("SELECT stock_symbol, latest_price, open_price, total_quantity, total_transactions, total_amount "
                  "FROM market_snapshot ORDER BY 1"),
                q("SELECT stock_symbol, trade_date, first_price, latest_price, trade_count, closing_price, is_final "
                  "FROM symbol_daily_prices ORDER BY 1, 2"))

    def scrape_at(self, engine, when):
        self.clock.now = when
        return engine.scrape_and_sync()


class StorageTests(Base):
    def test_insert_and_duplicate(self):
        self.seed()
        e = self.engine()
        self.assertEqual(self.scrape_at(e, T(10, 53)), 25)
        self.assertEqual(self.scrape_at(e, T(10, 54)), 0)
        self.assertEqual((self.local()[0][0], self.pg_count()), (25, 25))

    def test_successful_sync_keeps_every_field(self):
        self.seed()
        e = self.engine()
        self.scrape_at(e, T(10, 53))
        cols = "contract_no, ord, sn, symbol, buyer, seller, qty, rate_c, amount_c, session_type"
        self.assertEqual(self.local(f"SELECT {cols} FROM trades ORDER BY contract_no"),
                         q(f"SELECT {cols} FROM floorsheet_trades ORDER BY contract_no"))
        self.assertEqual(self.local("SELECT COUNT(*) FROM trades WHERE pg_synced = 0")[0][0], 0)

    def test_connection_failure_then_pending_recovery(self):
        self.seed()
        e = self.engine()
        e.recover_from_backup(DAY)
        break_pg(e.sink)
        with self.assertLogs("floorsheet", "ERROR") as logs:
            self.assertEqual(self.scrape_at(e, T(10, 53)), 25)       # scraping goes on
        self.assertIn("PostgreSQL trade backup FAILED", "\n".join(logs.output))
        self.assertEqual(self.local("SELECT SUM(pg_synced), COUNT(*) FROM trades"), [(0, 25)])
        self.assertTrue(e._backup_pending)
        mend_pg(e.sink)
        self.assertTrue(e.backup_trades())
        self.assertEqual(self.pg_count(), 25)

    def test_purge_never_drops_unbacked_trades(self):
        self.seed(5)
        e = self.engine()
        break_pg(e.sink)
        self.scrape_at(e, T(10, 53))
        e._purge(DAY + timedelta(days=10))
        self.assertEqual(self.local()[0][0], 5)
        mend_pg(e.sink)
        e.backup_trades()
        e._purge(DAY + timedelta(days=10))
        self.assertEqual((self.local()[0][0], self.pg_count()), (0, 5))


class CrashTests(Base):
    def test_batch_failure_marks_only_committed_batches(self):
        self.seed()
        e = self.engine()
        e.recover_from_backup(DAY)
        bad = f"{DAY:%Y%m%d}04000015"
        with pg.begin() as c:
            c.execute(text(f"""CREATE FUNCTION reject_contract() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN IF NEW.contract_no = '{bad}' THEN RAISE EXCEPTION 'boom'; END IF; RETURN NEW; END $$"""))
            c.execute(text("CREATE TRIGGER t BEFORE INSERT ON floorsheet_trades FOR EACH ROW "
                           "EXECUTE FUNCTION reject_contract()"))
        with mock.patch.object(fb, "BATCH_ROWS", 10):
            self.scrape_at(e, T(10, 53))
            self.assertEqual(self.pg_count(), 10)                     # batch 2 rolled back as a whole
            self.assertEqual(self.local("SELECT SUM(pg_synced) FROM trades")[0][0], 10)
            with pg.begin() as c:
                c.execute(text("DROP TRIGGER t ON floorsheet_trades"))
            self.assertTrue(e.backup_trades())
        self.assertEqual(self.pg_count(), 25)

    def test_process_killed_between_commit_and_mark(self):
        self.seed()
        e = self.engine()
        break_pg(e.sink)
        self.scrape_at(e, T(10, 53))
        e.sink.backup = None
        e.release_resources()
        child = textwrap.dedent(f"""
            import os, sys
            sys.path[:0] = [{str(ROOT)!r}, {str(ROOT / 'scripts')!r}]
            import floorsheet_backup as fb, floorsheet_scrapper as fs
            fb.BATCH_ROWS = 10
            sink = fs.PgSink(); sink.backup.ensure()
            save, calls = sink.backup.save_trades, []
            def die_after_second_commit(rows):
                save(rows); calls.append(1)
                if len(calls) == 2: os._exit(9)
            sink.backup.save_trades = die_after_second_commit
            fb.push_trades(fs.LocalStore({str(self.db)!r}), sink.backup)
        """)
        self.assertEqual(subprocess.run([sys.executable, "-c", child]).returncode, 9)
        self.assertEqual(self.pg_count(), 20)
        self.assertEqual(self.local("SELECT SUM(pg_synced) FROM trades")[0][0], 10)
        e2 = self.engine()
        self.assertTrue(e2.backup_trades())
        self.assertEqual((self.pg_count(), self.local()[0][0]), (25, 25))


class RecoveryTests(Base):
    def first_run(self, until=T(11, 10)):
        self.seed(20)
        e = self.engine()
        self.scrape_at(e, T(10, 53))
        self.seed(10, start=21, when=T(11, 5))
        self.scrape_at(e, until)
        e.release_resources()
        return e

    SESSIONS = "SELECT session_type, COUNT(*) FROM trades GROUP BY 1 ORDER BY 1"

    def test_restart_with_sqlite_present_reloads_nothing(self):
        self.first_run()
        e = self.engine()
        with mock.patch.object(fb.PgBackup, "page", side_effect=AssertionError("must not page")):
            self.assertTrue(e.recover_from_backup(DAY))
        self.assertIsNone(e._full_walk_day)
        self.assertEqual(self.local()[0][0], 30)

    def test_missing_sqlite_is_rebuilt_with_sessions_and_markers(self):
        self.first_run()
        before = self.local(self.SESSIONS), self.local("SELECT * FROM trades ORDER BY contract_no")
        summaries = self.summaries()
        self.lose_disk()
        e = self.engine()
        with mock.patch.object(fb, "RESTORE_ROWS", 7):                # several pages
            self.assertTrue(e.recover_from_backup(DAY))
        self.assertEqual(self.local()[0][0], 30)
        self.assertEqual(self.local(self.SESSIONS), before[0])
        cols = "contract_no, ord, sn, symbol, buyer, seller, qty, rate_c, amount_c, seen_at, seen_since, session_type"
        self.assertEqual(self.local(f"SELECT {cols} FROM trades ORDER BY contract_no"),
                         [(r[1], r[2], r[3], r[4], r[5], r[6], r[7], r[8], r[9], r[10], r[11], r[14])
                          for r in before[1]])
        self.assertEqual(self.local("SELECT value FROM meta WHERE key LIKE 'preopen_published:%'"), [("1",)])
        e.sync_daily()                                                # aggregates recomputed from restored rows
        self.assertEqual(self.summaries(), summaries)

    def test_corrupted_sqlite_is_quarantined_and_rebuilt(self):
        self.first_run()
        self.lose_disk()
        self.db.write_bytes(b"this is not a database" * 500)
        e = self.engine()
        self.assertTrue(e.recover_from_backup(DAY))
        self.assertEqual(self.local()[0][0], 30)
        self.assertTrue(list(self.db.parent.glob("local.db.corrupt_*")))

    def test_repeated_recovery_is_idempotent(self):
        self.first_run()
        self.lose_disk()
        for _ in range(3):
            e = self.engine()
            self.assertTrue(e.recover_from_backup(DAY))
            e.release_resources()
        self.assertEqual((self.local()[0][0], self.pg_count()), (30, 30))

    def test_interrupted_recovery_finishes_next_time(self):
        self.first_run()
        self.lose_disk()
        e = self.engine()
        real, calls = fb.PgBackup.page, []

        def flaky(backup, *a):
            calls.append(1)
            if len(calls) == 3:
                raise ConnectionError("lost")
            return real(backup, *a)

        with mock.patch.object(fb, "RESTORE_ROWS", 7), mock.patch.object(fb.PgBackup, "page", flaky):
            self.assertFalse(e.recover_from_backup(DAY))
        self.assertEqual(self.local()[0][0], 14)
        self.assertTrue(e.recover_from_backup(DAY))
        self.assertEqual(self.local()[0][0], 30)

    def test_backup_lost_rows_are_sent_again(self):
        self.first_run()
        with pg.begin() as c:
            c.execute(text("DELETE FROM floorsheet_trades WHERE ord % 2 = 0"))
        e = self.engine()
        e.recover_from_backup(DAY)
        e.backup_trades()
        self.assertEqual(self.pg_count(), 30)

    def test_pg_down_at_restart_keeps_original_classification(self):
        self.first_run()
        summaries = self.summaries()
        self.lose_disk()
        e = self.engine()
        break_pg(e.sink)
        with self.assertLogs("floorsheet", "ERROR") as logs:
            self.scrape_at(e, T(11, 20))                              # full walk of an empty store
        self.assertIn("RECOVERY INCOMPLETE", "\n".join(logs.output))
        self.assertEqual(self.local()[0][0], 30)
        mend_pg(e.sink)
        self.scrape_at(e, T(11, 21))
        self.assertEqual(self.local(self.SESSIONS), [("CONTINUOUS", 10), ("PRE_OPEN", 20)])
        self.assertEqual(self.pg_count(), 30)
        self.assertEqual(self.summaries()[0], summaries[0])

    def test_partial_cache_never_shrinks_published_totals(self):
        self.first_run()
        summaries = self.summaries()
        self.lose_disk()
        e = self.engine()
        e._recovered = True                                           # simulate: trades could not be restored
        e.store.insert_trades(DAY, T(11, 30), [fs.TradeRow(f"{DAY:%Y%m%d}04000031", 31, int(f"{DAY:%Y%m%d}04000031"),
                                                           "SYM1", "1", "2", 1, 100, 100)])
        with self.assertLogs("floorsheet", "WARNING"):
            e.sync_daily()
        self.assertEqual(self.summaries(), summaries)


class SessionTests(Base):
    """The real daily cycle (run_session) on the simulated clock."""

    def day(self):
        self.seed(20)                                                 # pre-open
        for i in range(21, 61):                                       # continuous, spread over the session
            self.site.add(i, f"SYM{i % 3}", 10, 100 + i % 9, T(11, 1) + timedelta(minutes=(i - 21) * 6))

    def test_full_day_then_restart_after_close(self):
        self.day()
        e = self.engine()
        e.run_session()
        self.assertEqual(self.local("SELECT session_type, COUNT(*) FROM trades GROUP BY 1 ORDER BY 1"),
                         [("CONTINUOUS", 40), ("PRE_OPEN", 20)])
        self.assertEqual(self.pg_count(), 60)
        self.assertEqual(q("SELECT bool_and(is_final), SUM(trade_count) FROM symbol_daily_prices"), [(True, 60)])
        self.assertEqual(q("SELECT value FROM floorsheet_meta WHERE key = :k", k=f"cycle_done:{DAY}"), [("1",)])
        summaries = self.summaries()
        e.release_resources()
        self.lose_disk()
        e2 = self.engine()
        e2.run_session()
        self.assertEqual(e2.fake_pager.pages_read, 0)                 # cycle_done restored: nothing re-scraped
        self.assertEqual(self.local()[0][0], 60)
        self.assertEqual(self.summaries(), summaries)

    def test_disk_lost_mid_session(self):
        self.day()
        e = self.engine()
        self.scrape_at(e, T(10, 53))
        self.scrape_at(e, T(12, 0))
        e.release_resources()
        self.lose_disk()
        self.clock.now = T(13, 0)
        e2 = self.engine()
        e2.run_session()
        self.assertEqual(self.local("SELECT session_type, COUNT(*) FROM trades GROUP BY 1 ORDER BY 1"),
                         [("CONTINUOUS", 40), ("PRE_OPEN", 20)])
        self.assertEqual(self.pg_count(), 60)
        self.assertEqual(q("SELECT bool_and(is_final), SUM(trade_count) FROM symbol_daily_prices"), [(True, 60)])

    def test_failing_reconciliation_walk_does_not_block_new_trades(self):
        self.seed(10)
        e = self.engine()
        self.scrape_at(e, T(10, 53))
        e._full_walk_day = DAY
        self.seed(5, start=11, when=T(11, 5))
        real = fs.collect_new_rows

        def full_walks_fail(pager, seen_for, expected, *a, **kw):
            if not seen_for(expected):
                raise fs.ProviderError("unstable pages")
            return real(pager, seen_for, expected, *a, **kw)

        with mock.patch.object(fs, "collect_new_rows", full_walks_fail):
            self.scrape_at(e, T(11, 10))
            self.scrape_at(e, T(11, 11))
        self.assertEqual(self.local()[0][0], 15)

    def test_next_day_restart_leaves_unfinished_day_provisional(self):
        self.day()
        e = self.engine()
        self.scrape_at(e, T(10, 53))
        self.scrape_at(e, T(12, 0))
        e.release_resources()
        self.lose_disk()
        nxt = DAY + timedelta(days=1)
        self.clock.now = T(10, 51, day=nxt)
        e2 = self.engine()
        with self.assertLogs("floorsheet", "WARNING") as logs:
            e2.recover_from_backup(nxt)
            e2.settle_old_days()
        self.assertIn(f"COMPLETENESS UNKNOWN {DAY}", "\n".join(logs.output))
        self.assertEqual(q("SELECT bool_or(is_final) FROM symbol_daily_prices"), [(False,)])

    def test_failed_backup_leaves_cycle_open_and_is_retried(self):
        self.day()
        e = self.engine()
        e.sink.backup.ensure = mock.Mock(side_effect=ConnectionError("down"))
        sink = e.sink
        e.run_session()
        self.assertTrue(e._backup_pending)
        self.assertEqual(self.local("SELECT COUNT(*) FROM meta WHERE key LIKE 'cycle_done:%'"), [(0,)])
        e.release_resources()
        self.assertIsNot(e.sink, sink)                                # fresh sink: PostgreSQL is back
        e._retry_backup_until(self.clock.now + timedelta(hours=1))
        self.assertFalse(e._backup_pending)
        self.assertEqual(self.pg_count(), 60)

    def test_non_trading_day(self):
        prev = DAY - timedelta(days=1)                                # the page still lists the last session
        self.site.add(1, "SYM1", 10, 100, T(14, 0, day=prev), day=prev)
        e = self.engine()
        e.run_session()
        self.assertEqual(self.pg_count(), 0)
        self.assertEqual(self.local("SELECT value FROM meta WHERE key LIKE 'cycle_done:%'"), [("no_trading",)])


if __name__ == "__main__":
    unittest.main()
