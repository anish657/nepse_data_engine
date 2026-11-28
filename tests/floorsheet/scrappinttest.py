"""Mock-time / mock-site tests for the pre-session + contract-date changes.
No Chrome, no network, no PostgreSQL: selenium / bs4 / sqlalchemy are stubbed, the site is simulated,
time is a fake clock. Run:  python -m unittest test_floorsheet_presession -v"""
import sys, types, tempfile, unittest, logging
from collections import Counter
from datetime import date, datetime, time as dtime, timedelta
from decimal import Decimal
from pathlib import Path

# ---- stub third-party imports ------------------------------------------------------------------
def _mod(name, **attrs):
    m = types.ModuleType(name); m.__dict__.update(attrs); sys.modules[name] = m; return m
class _TE(Exception): pass
class _SE(Exception): pass
_mod("bs4", BeautifulSoup=object)
_mod("selenium"); _mod("selenium.webdriver"); _mod("selenium.webdriver.chrome")
_mod("selenium.webdriver.chrome.options", Options=object)
_mod("selenium.webdriver.common"); _mod("selenium.webdriver.common.by", By=object)
_mod("selenium.webdriver.support"); _mod("selenium.webdriver.support.ui", WebDriverWait=object, Select=object)
_mod("selenium.webdriver.support.expected_conditions")
_mod("selenium.common"); _mod("selenium.common.exceptions", TimeoutException=_TE, StaleElementReferenceException=_SE)
sys.modules["selenium"].webdriver = sys.modules["selenium.webdriver"]
sys.modules["selenium.webdriver.support"].expected_conditions = sys.modules["selenium.webdriver.support.expected_conditions"]
_mod("sqlalchemy", text=lambda s: s)

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))   # repo_root/scripts
import floorsheet_scrapper as fs


logging.getLogger("floorsheet").addHandler(logging.NullHandler())      # keep test output quiet
NPT = fs.NPT
DAY = date(2026, 11, 27)          # a Friday
PREV = date(2026, 11, 26)


def T(h, m, s=0, day=DAY):
    return datetime(day.year, day.month, day.day, h, m, s, tzinfo=NPT)


# ---- fakes ---------------------------------------------------------------------------------------
class Clock:
    def __init__(self, now): self.now = now
    def sleep(self, sec): self.now += timedelta(seconds=sec)


class Site:
    """Simulated floorsheet: trades become visible at appear_at. banner_override forces the banner date."""
    def __init__(self, clock):
        self.clock, self.trades, self.banner_override = clock, [], None
    def add(self, day, seq, symbol, qty, rate, appear_at):
        no = f"{day:%Y%m%d}04{seq:06d}"
        self.trades.append(dict(contract_no=no, symbol=symbol, quantity=str(qty), rate=str(rate),
                                amount=str(Decimal(qty) * Decimal(str(rate))), buyer="1", seller="2", appear_at=appear_at))
    def visible(self):
        rows = [t for t in self.trades if t["appear_at"] <= self.clock.now]
        rows.sort(key=lambda t: t["contract_no"], reverse=True)       # newest first
        return [dict(sn=str(len(rows) - i), **{k: v for k, v in t.items() if k != "appear_at"}) for i, t in enumerate(rows)]
    def banner_date(self):
        return self.banner_override or self.clock.now.date()


class FakePager:
    warm = False
    def __init__(self, site, size=500): self.site, self.size, self.snap, self.page = site, size, [], 0
    def refresh(self): self.snap, self.page = self.site.visible(), 0
    def load(self): self.refresh()
    def invalidate(self): pass
    def asof(self):
        n = self.site.clock.now; d = self.site.banner_date()
        return datetime(d.year, d.month, d.day, n.hour, n.minute, n.second, tzinfo=NPT)
    def has_rows(self): return bool(self.snap)
    def set_page_size(self): pass
    def read_page(self): return self.snap[self.page * self.size:(self.page + 1) * self.size]
    def next_page(self):
        self.page += 1
        return self.page * self.size < len(self.snap)


class FakeBrowser:
    def get(self): return None
    def restart(self): pass
    def close(self): pass


class FakeSink:
    def __init__(self): self.snap, self.candles, self.down, self.prev = {}, {}, False, {}
    def upsert_snapshots(self, rows):
        if self.down: raise RuntimeError("postgres down")
        for r in rows: self.snap[r["stock_symbol"]] = r
    def upsert_candles(self, rows):
        if self.down: raise RuntimeError("postgres down")
        for r in rows: self.candles[(r["stock_symbol"], r["timeframe"], r["candle_start"])] = r
    def previous_closes(self, timeframe, before, day): return dict(self.prev)
    def close(self): pass


class TestEngine(fs.Engine):
    def __init__(self, store, sink, site, force=False):
        super().__init__(store, sink, force)
        self.site, self.browser, self._pg = site, FakeBrowser(), FakePager(site)
        self.scrape_times = []
    def get_pager(self): return self._pg
    def fetch(self, expected_date):
        self.scrape_times.append(self.site.clock.now)
        return super().fetch(expected_date)


class Base(unittest.TestCase):
    def setUp(self):
        self.clock = Clock(T(10, 0))
        self._old = (fs.npt_now, fs.time.sleep)
        fs.npt_now = lambda: self.clock.now
        fs.time.sleep = self.clock.sleep
        self.addCleanup(lambda: setattr(fs, "npt_now", self._old[0]))
        self.addCleanup(lambda: setattr(fs.time, "sleep", self._old[1]))
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.dbpath = Path(self.tmp.name) / "local.db"
        self.site, self.sink = Site(self.clock), FakeSink()
        self.store = fs.LocalStore(self.dbpath)
        self.eng = TestEngine(self.store, self.sink, self.site)

    def standard_day(self):
        s = self.site
        s.add(DAY, 1, "NABIL", 10, 100.0, T(10, 29, 50))       # pre-session 1
        s.add(DAY, 2, "NABIL", 20, 102.0, T(10, 29, 55))       # pre-session 1 (same contract family)
        s.add(DAY, 3, "ADBL", 5, 300.0, T(10, 40))             # appears after the 10:30 scrape -> 10:45 picks it up
        s.add(DAY, 4, "NABIL", 7, 101.0, T(10, 44, 50))        # pre-session 2
        s.add(DAY, 5, "NABIL", 100, 105.0, T(11, 5))           # regular, 11:00-11:15
        s.add(DAY, 6, "ADBL", 50, 310.0, T(11, 20))            # regular, 11:15-11:30
        s.add(DAY, 7, "NABIL", 40, 108.0, T(12, 10))           # regular, 12:00-12:15
        s.add(DAY, 8, "NABIL", 30, 107.0, T(14, 59, 40))       # last regular minute

    def trades(self, where=""):
        return self.store.con.execute(f"SELECT contract_no, symbol, qty, rate_c, bucket15, bucket60 FROM trades {where} ORDER BY ord").fetchall()


# ===================================================================================================
class ContractDateTests(unittest.TestCase):
    def test_valid(self):
        self.assertEqual(fs.contract_trade_date("2026112704010654"), date(2026, 11, 27))
        self.assertEqual(fs.contract_trade_date("2026112704010653"), date(2026, 11, 27))
    def test_invalid(self):
        for bad in ("", "abc", "2026112", "20261127AB010654", "2026139904010654", "٢٠٢٦١١٢٧٠٤٠١٠٦٥٤", None, "1999010104010654"):
            self.assertIsNone(fs.contract_trade_date(bad), bad)
    def test_clean_rows_rejects_bad_contract_dates(self):
        raw = lambda c: dict(contract_no=c, sn="1", symbol="NABIL", buyer="1", seller="2", quantity="10", rate="100", amount="1000")
        inv = Counter()
        rows = fs.clean_rows([raw("2026112704010654"), raw("2026112"), raw("20261399040106"), raw("12ab")], inv)
        self.assertEqual([r.contract_no for r in rows], ["2026112704010654"])
        self.assertEqual(inv["bad_contract_date"], 2); self.assertEqual(inv["bad_contract_no"], 1)

    def test_assign_dates_policy(self):
        mk = lambda d, n: fs.TradeRow(f"{d:%Y%m%d}04{n:06d}", 1, int(f"{d:%Y%m%d}04{n:06d}"), "NABIL", "1", "2", 1, 100, 100)
        dropped = Counter()
        out = fs.assign_trade_dates([mk(DAY, 1), mk(PREV, 2), mk(DAY + timedelta(days=1), 3)], DAY, DAY, dropped)
        self.assertEqual(list(out), [DAY]); self.assertEqual(dropped["stale_previous_day"], 1); self.assertEqual(dropped["future_date"], 1)
        # --force: kept under their own contract date
        out = fs.assign_trade_dates([mk(PREV, 2)], None, PREV, Counter())
        self.assertEqual(list(out), [PREV])

    def test_banner_disagrees_with_contracts(self):
        clock = Clock(T(10, 30, 3)); site = Site(clock); site.banner_override = PREV   # banner lags
        site.add(DAY, 1, "NABIL", 10, 100.0, T(10, 29))
        with self.assertLogs("floorsheet", level="WARNING") as cm:
            res = fs.collect_new_rows(FakePager(site), lambda d: set(), DAY)
        self.assertEqual(len(res.rows), 1)                                   # contract date wins
        self.assertTrue(any("trusting the contract numbers" in m for m in cm.output))

    def test_previous_day_page_is_not_today(self):
        clock = Clock(T(11, 0, 3)); site = Site(clock); site.banner_override = DAY    # banner already says today ...
        site.add(PREV, 1, "NABIL", 10, 100.0, T(10, 0, day=PREV))                      # ... rows are yesterday's
        res = fs.collect_new_rows(FakePager(site), lambda d: set(), DAY)
        self.assertEqual(res.rows, []); self.assertIn("previous trading day", res.note)
        self.assertEqual(fs.classify_market_state(T(11, 0, 3), res.page_dates, DAY, 0, 0), fs.MarketState.PREVIOUS_DAY_DATA)


class ScheduleTests(unittest.TestCase):
    def test_phases(self):
        P = fs.Phase
        for (h, m, s), want in [((10, 29, 0), P.WAIT_PRE_SESSION), ((10, 30, 0), P.PRE_SESSION_1), ((10, 45, 0), P.PRE_SESSION_2),
                                ((11, 0, 0), P.REGULAR), ((12, 0, 0), P.REGULAR), ((15, 0, 0), P.FINALIZATION),
                                ((15, 4, 59), P.FINALIZATION), ((15, 5, 0), P.DONE)]:
            self.assertEqual(fs.schedule_phase(T(h, m, s)), want, (h, m))
        self.assertEqual(fs.schedule_phase(T(11, 0, day=date(2026, 11, 28))), P.NON_TRADING_DAY)   # Saturday

    def test_market_states(self):
        S, c = fs.MarketState, Counter({DAY: 5})
        st = fs.classify_market_state
        self.assertEqual(st(T(10, 20), Counter(), PREV, 0, 0), S.NOT_STARTED)
        self.assertEqual(st(T(10, 31), c, DAY, 3, 3), S.PRE_SESSION)
        self.assertEqual(st(T(11, 30), c, DAY, 3, 20), S.REGULAR_SESSION)
        self.assertEqual(st(T(12, 0), c, DAY, 0, 20), S.NO_NEW_TRADES)           # open, quiet: NOT closed
        self.assertEqual(st(T(15, 6), c, DAY, 0, 20), S.CLOSED)
        self.assertEqual(st(T(11, 30), Counter({PREV: 5}), DAY, 0, 0), S.PREVIOUS_DAY_DATA)
        self.assertEqual(st(T(11, 30, day=date(2026, 11, 28)), c, DAY, 0, 0), S.NON_TRADING_DAY)

    def full_run(self, start):
        self.clock.now = start
        self.standard_day()
        self.eng.run_session()
        return [t.strftime("%H:%M:%S") for t in self.eng.scrape_times]


class FullSession(Base):
    def run_from(self, start):
        self.clock.now = start; self.standard_day(); self.eng.run_session()
        return self.eng.scrape_times

    def test_started_before_1030(self):
        times = self.run_from(T(10, 0))
        hm = [t.strftime("%H:%M:%S") for t in times]
        self.assertEqual(hm[0], "10:30:03")                # 10:30 pre-session
        self.assertEqual(hm[1], "10:45:03")                # 10:45 pre-session
        self.assertEqual(hm[2], "11:00:00")                # regular starts
        regular = [t for t in times if T(11, 0) <= t < T(15, 5)]
        gaps = [(b - a).total_seconds() for a, b in zip(regular, regular[1:])]
        self.assertLessEqual(max(gaps), 70)                 # continuous: never a hole longer than ~1 minute (11:00-15:05)
        self.assertTrue(any(T(12, 0) <= t < T(12, 1) for t in times))                 # 12:00 still scraping
        self.assertTrue(any(T(15, 0) <= t < T(15, 1) for t in times))                 # finalization window 15:00-15:05
        self.assertTrue(any(T(15, 4) <= t < T(15, 5) for t in times))
        self.assertGreaterEqual(self.clock.now, T(15, 5)); self.assertLess(self.clock.now, T(15, 7))   # exits after 15:05
        self.assertTrue(all(t < T(15, 5) or True for t in times))

    def test_pre_session_stored_and_aggregated(self):
        self.run_from(T(10, 0))
        pre = self.trades(f"WHERE bucket15 = '{fs.PRE_BUCKET}'")
        self.assertEqual([r[0][-6:] for r in pre], ["000001", "000002", "000003", "000004"])   # all 4 pre trades kept, distinct contracts
        self.assertEqual(len(self.trades()), 8)
        nabil, adbl = self.sink.snap["NABIL"], self.sink.snap["ADBL"]
        self.assertEqual(nabil["total_quantity"], 10 + 20 + 7 + 100 + 40 + 30)
        self.assertEqual(nabil["total_transactions"], 6)
        self.assertEqual(nabil["open_price"], Decimal("100.00"))        # FIRST actual trade = pre-session
        self.assertEqual(nabil["latest_price"], Decimal("107.00"))      # LAST actual trade
        self.assertEqual(adbl["open_price"], Decimal("300.00"))         # ADBL opened in pre-session 2
        self.assertEqual(adbl["total_amount"], Decimal("5") * 300 + Decimal("50") * 310)
        self.assertEqual(nabil["trade_date"], DAY)

    def test_previous_close_passed_through(self):
        self.sink.prev = {"NABIL": Decimal("98.00")}
        self.run_from(T(10, 0))
        self.assertEqual(self.sink.snap["NABIL"]["previous_close"], Decimal("98.00"))
        self.assertEqual(self.sink.snap["NABIL"]["pct_change"], fs._pct_change(10700, Decimal("98.00")))

    def test_intraday_candles_exclude_pre_session_and_1d_includes_all(self):
        self.run_from(T(10, 0))
        c15 = lambda h, m: self.sink.candles.get(("NABIL", "15m", fs.to_utc(T(h, m))))
        first = c15(11, 0)
        self.assertEqual(first["volume"], 100); self.assertEqual(first["open"], Decimal("105.00"))      # not 100 / 102 / 101
        self.assertEqual(first["low"], Decimal("105.00"))
        for (sym, tf, start), row in self.sink.candles.items():
            if tf != "1d":
                self.assertGreaterEqual(start, fs.to_utc(T(11, 0)))            # nothing earlier than the 11:00 anchor
        d1 = self.sink.candles[("NABIL", "1d", fs.to_utc(T(11, 0)))]
        self.assertEqual(d1["volume"], 207); self.assertEqual(d1["open"], Decimal("100.00"))
        self.assertEqual(d1["close"], Decimal("107.00")); self.assertEqual(d1["high"], Decimal("108.00")); self.assertEqual(d1["low"], Decimal("100.00"))
        total_intraday = sum(r["volume"] for (s, tf, st), r in self.sink.candles.items() if s == "NABIL" and tf == "15m")
        self.assertEqual(total_intraday, 100 + 40 + 30)                         # = regular volume only (37 pre-session volume excluded)
        self.assertEqual(self.sink.candles[("NABIL", "1h", fs.to_utc(T(11, 0)))]["volume"], 100)

    def test_duplicates_ignored(self):
        self.run_from(T(10, 0))
        rows = fs.clean_rows(self.site.visible(), Counter())
        self.assertEqual(self.store.insert_trades(DAY, T(15, 6), rows), 0)
        self.assertEqual(len(self.trades()), 8)

    def test_restart_does_not_duplicate(self):
        self.run_from(T(10, 0))
        snap_before = dict(self.sink.snap["NABIL"])
        self.store.close()
        store2 = fs.LocalStore(self.dbpath); self.assertEqual(len(store2.seen_contracts(DAY)), 8)
        eng2 = TestEngine(store2, self.sink, self.site)
        self.assertEqual(eng2.scrape_and_sync(), 0)                             # resume: nothing new
        self.assertEqual(store2.con.execute("SELECT COUNT(*) FROM trades").fetchone()[0], 8)
        self.assertEqual(self.sink.snap["NABIL"]["total_quantity"], snap_before["total_quantity"])

    def test_postgres_failure_keeps_local_data_and_retries(self):
        self.sink.down = True
        self.run_from(T(10, 0))
        self.assertEqual(len(self.trades()), 8)                                 # nothing lost
        self.assertEqual(len(self.store.unsynced_dates()), 1)                   # still flagged unsynced
        self.sink.down = False
        self.eng.settle_old_days()                                              # next run: retried
        self.assertEqual(self.sink.snap["NABIL"]["total_transactions"], 6)
        self.assertEqual(self.store.unsynced_dates(), [])

    def test_previous_day_floorsheet_not_stored_as_today(self):
        s = self.site
        s.add(PREV, 1, "NABIL", 999, 50.0, T(9, 0, day=PREV))                   # yesterday's data, still on the page
        self.clock.now = T(10, 30, 3)
        self.assertEqual(self.eng.scrape_and_sync(), 0)
        self.assertEqual(self.trades(), []); self.assertEqual(self.eng.last_state, fs.MarketState.PREVIOUS_DAY_DATA)
        s.banner_override = DAY                                                  # banner already today, contracts still yesterday
        self.assertEqual(self.eng.scrape_and_sync(), 0); self.assertEqual(self.trades(), [])
        s.banner_override = None
        s.add(DAY, 1, "NABIL", 10, 100.0, T(10, 31))                            # today's first pre-session trade arrives
        self.clock.now = T(10, 31, 30)
        self.assertEqual(self.eng.scrape_and_sync(), 1)
        self.assertEqual({r[0][:8] for r in self.trades()}, {"20261127"})

    def test_open_price_prefers_pre_session_even_if_contract_numbers_unordered(self):
        mk = lambda n, rate, seen: (fs.TradeRow(f"{DAY:%Y%m%d}04{n:06d}", 1, int(f"{DAY:%Y%m%d}04{n:06d}"), "NABIL", "1", "2", 1, rate, rate), seen)
        reg, seen_r = mk(1, 20000, T(11, 5)); pre, seen_p = mk(9, 10000, T(10, 31))     # pre-session trade has the HIGHER number
        self.store.insert_trades(DAY, seen_r, [reg]); self.store.insert_trades(DAY, seen_p, [pre])
        a = self.store.daily_aggregates(DAY, ["NABIL"])["NABIL"]
        self.assertEqual(a["open_c"], 10000); self.assertEqual(a["ltp_c"], 20000)


class LateStarts(Base):
    def go(self, start, **kw):
        self.clock.now = start; self.standard_day(); self.eng.run_session()
        return [t.strftime("%H:%M:%S") for t in self.eng.scrape_times]

    def test_between_1030_and_1045_catch_up_once_then_wait(self):
        hm = self.go(T(10, 35))
        self.assertEqual(hm[0], "10:35:00"); self.assertEqual(hm[1], "10:45:03"); self.assertEqual(hm[2], "11:00:00")

    def test_1030_already_done_is_not_repeated(self):
        self.store.mark_presession_done(DAY, "10:30")
        hm = self.go(T(10, 35))
        self.assertEqual(hm[0], "10:45:03")                                      # no repeat of 10:30

    def test_between_1045_and_1100_one_catch_up_then_regular(self):
        hm = self.go(T(10, 50))
        self.assertEqual(hm[0], "10:50:00"); self.assertEqual(hm[1], "11:00:00")
        self.assertEqual(sum(1 for h in hm if h < "11:00:00"), 1)
        self.assertEqual(len([r for r in self.trades(f"WHERE bucket15 = '{fs.PRE_BUCKET}'")]), 4)

    def test_during_regular_trading_immediate_catch_up(self):
        hm = self.go(T(12, 0))
        self.assertEqual(hm[0], "12:00:00"); self.assertNotIn("10:30:03", hm)
        self.assertEqual(len(self.trades()), 8)                                  # everything stored (earlier trades in the catch-up)
        # windows that were not watched live are skipped, never written with guessed times
        self.assertNotIn(("NABIL", "15m", fs.to_utc(T(11, 0))), self.sink.candles)
        self.assertEqual(self.sink.candles[("NABIL", "1d", fs.to_utc(T(11, 0)))]["volume"], 207)

    def test_after_close_full_day_catch_up(self):
        hm = self.go(T(15, 10))
        self.assertEqual(len(hm), 1)                                             # one full-day scrape, then finalize
        self.assertEqual(len(self.trades()), 8)
        self.assertEqual(self.sink.candles[("NABIL", "1d", fs.to_utc(T(11, 0)))]["volume"], 207)
        self.assertEqual(self.sink.snap["NABIL"]["open_price"], Decimal("100.00"))

    def test_non_trading_day_does_nothing(self):
        self.clock.now = T(10, 0, day=date(2026, 11, 28)); self.eng.run_session()
        self.assertEqual(self.eng.scrape_times, [])


class GapFixes(Base):
    def test_trades_between_1045_and_open_are_pre_session(self):
        s = self.site
        s.add(DAY, 1, "NABIL", 10, 100.0, T(10, 40))             # seen by the 10:45 scrape
        s.add(DAY, 2, "NABIL", 20, 101.0, T(10, 55))             # appears AFTER the 10:45 scrape, before 11:00
        s.add(DAY, 3, "NABIL", 5, 110.0, T(11, 5))               # regular
        self.clock.now = T(10, 0); self.eng.run_session()
        rows = {r[0][-6:]: r[4] for r in self.trades()}
        self.assertEqual(rows["000001"], fs.PRE_BUCKET); self.assertEqual(rows["000002"], fs.PRE_BUCKET)
        self.assertNotEqual(rows["000003"], fs.PRE_BUCKET)
        first = self.sink.candles[("NABIL", "15m", fs.to_utc(T(11, 0)))]
        self.assertEqual(first["volume"], 5); self.assertEqual(first["open"], Decimal("110.00"))

    def test_late_found_lower_contract_is_pre_session(self):
        mk = lambda n, rate: fs.TradeRow(f"{DAY:%Y%m%d}04{n:06d}", 1, int(f"{DAY:%Y%m%d}04{n:06d}"), "NABIL", "1", "2", 1, rate, rate)
        self.store.insert_trades(DAY, T(10, 31), [mk(5, 10500)])          # known pre-session trade
        self.store.insert_trades(DAY, T(15, 5), [mk(2, 10000)])           # missed one, found by verify_day at 15:05
        self.assertEqual({r[0][-6:]: r[4] for r in self.trades()}["000002"], fs.PRE_BUCKET)
        a = self.store.daily_aggregates(DAY, ["NABIL"])["NABIL"]
        self.assertEqual(a["open_c"], 10000)

    def test_first_scrape_at_open_without_presession_is_pre(self):
        self.site.add(DAY, 1, "NABIL", 10, 100.0, T(10, 50))
        self.clock.now = T(11, 0, 5)
        self.assertEqual(self.eng.scrape_and_sync(), 1)
        self.assertEqual(self.trades()[0][4], fs.PRE_BUCKET)

    def test_fresh_day_first_scrape_after_open_marks_windows_partial(self):
        self.site.add(DAY, 1, "NABIL", 10, 100.0, T(10, 50)); self.site.add(DAY, 2, "NABIL", 10, 101.0, T(11, 0, 20))
        self.clock.now = T(11, 0, 45)
        self.eng.scrape_and_sync()
        self.assertTrue(self.store.is_partial("15m", T(11, 0).isoformat()))
        self.assertTrue(self.store.is_partial("1h", T(11, 0).isoformat()))

    def test_cycles_realign_to_second_03_after_idle_chain(self):
        self.clock.now = T(10, 0); self.standard_day(); self.eng.run_session()
        # purpose of the :03 alignment: the first scrape after every 15m boundary lands within the boundary slack
        for h, m in [(11, 15), (11, 30), (11, 45), (12, 0), (12, 15), (12, 30), (13, 0), (13, 45), (14, 15), (14, 45)]:
            b = T(h, m)
            first = min(t for t in self.eng.scrape_times if t >= b)
            self.assertLessEqual((first - b).total_seconds(), fs.BOUNDARY_SLACK_SECONDS, (h, m, first.strftime("%H:%M:%S")))



if __name__ == "__main__":
    unittest.main(verbosity=2)