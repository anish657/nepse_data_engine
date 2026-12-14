"""IPO collector tests. Pure-logic tests always run; database tests need a throw-away PostgreSQL:

    TEST_DATABASE_URL=postgresql://user:pass@127.0.0.1:5432/testdb pytest tests/ipo -q

The website and the AI are always faked - nothing here touches ShareSansar, an AI API or a real database.
"""
import json
import os
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
TEST_DB = os.environ.get("TEST_DATABASE_URL")
os.environ["DATABASE_URL"] = TEST_DB or "postgresql://nobody:nopass@127.0.0.1:1/none"   # env beats the project's .env
os.environ["FREELLM_API_KEY"] = "test-key"

import requests  # noqa: E402
from sqlalchemy import text  # noqa: E402

import scripts.sharesansar_ipo_news_collector as ipo  # noqa: E402

needs_db = pytest.mark.skipif(not TEST_DB, reason="set TEST_DATABASE_URL to run the PostgreSQL tests")
TODAY = date(2026, 12, 13)


def bs_text(d: date) -> str:
    """'18th Mangsir, 2083'-style text for an AD date (uses the same library as the collector)."""
    b = ipo.nepali_datetime.date.from_datetime_date(d)
    months = {v: k for k, v in reversed(list(ipo.BS_MONTHS.items()))}
    return f"{b.day}th {months[b.month].title()}, {b.year}"


# --------------------------------------------------------------------------- pure logic
@pytest.mark.parametrize("headline,expected", [
    ("IPO for General Public: Himalayan Hydro To Issue 1,200,000 Units IPO Shares from Today", True),
    ("IPO for General Public: Himalayan Hydro Opens Today", True),
    ("IPO for General Public: Himalayan Hydro IPO Issue Starts Today", True),
    ("IPO for General Public: Himalayan Hydro IPO Issue Begins Today", True),
    ("IPO Closing Today: Himalayan Hydro IPO for General Public", False),
    ("IPO for General Public: Himalayan Hydro IPO Last Day Today", False),
    ("IPO Allotment of Himalayan Hydro for General Public from Today", False),
    ("IPO Result of Himalayan Hydro for General Public Today", False),
    ("IPO for General Public: Himalayan Hydro Issue Closing Date Extended, opens from Today", False),
    ("Rights Share for General Public: Himalayan Hydro Opens Today", False),
    ("FPO for General Public: Himalayan Hydro Opens Today", False),
    ("IPO for Foreign Employment Returnees: Himalayan Hydro Opens Today", False),
    ("Himalayan Hydro AGM notice from today", False),
])
def test_headline_filter(headline, expected):
    assert ipo.headline_matches(headline) is expected


def test_headline_company_and_units():
    h = "IPO for General Public: Himalayan Hydro Limited To Issue 1,200,000 Units IPO Shares from Today"
    assert ipo.company_from_headline(h) == "Himalayan Hydro Limited"
    assert ipo.units_from_headline(h) == 1200000


def test_bs_to_ad_known_anchor():
    # 1 Baisakh 2082 BS = 14 April 2025 AD
    assert ipo._bs_to_ad(2082, 1, 1) == date(2025, 4, 14)
    d = ipo.find_dates("The issue opens on 1st Baisakh, 2082.")[0]
    assert d.calendar == "BS" and d.ad_date == date(2025, 4, 14)


def test_bs_round_trip_today():
    d = ipo.find_dates(f"opens from today ({bs_text(TODAY)})")[0]
    assert d.ad_date == TODAY


def test_ad_formats_and_invalid_dates():
    assert ipo.find_dates("opens on 13 December 2026")[0].ad_date == TODAY
    assert ipo.find_dates("opens on December 13, 2026")[0].ad_date == TODAY
    assert ipo.find_dates("opens on 45th Mangsir, 2083")[0].ad_date is None     # impossible BS day


def _verify(body, today=TODAY, page_date_text="Sun, Dec 13, 2026 7:35 AM"):
    from bs4 import BeautifulSoup
    c = ipo.IpoAlertCollector.__new__(ipo.IpoAlertCollector)
    c.today = today
    soup = BeautifulSoup(f"<html><body><p>{page_date_text}</p></body></html>", "html.parser")
    return c.verify({}, soup, body)


def test_verify_accepts_matching_bs_opening_date():
    ok, _, info = _verify(f"The issue will open from today ({bs_text(TODAY)}) and close on {bs_text(TODAY + timedelta(days=4))}.")
    assert ok and info["opening"] == bs_text(TODAY)
    assert info["closing"].ad_date == TODAY + timedelta(days=4)


def test_verify_rejects_other_opening_date_and_other_publish_day():
    ok, why, _ = _verify(f"The issue will open from today ({bs_text(TODAY + timedelta(days=3))}).")
    assert not ok and "today is" in why
    ok, why, _ = _verify(f"opens from today ({bs_text(TODAY)})", page_date_text="Sat, Dec 12, 2026 7:35 AM")
    assert not ok and "not today" in why


def test_opening_phrase_beats_first_date_when_no_today_anchor():
    body = (f"Book closure was on {bs_text(TODAY - timedelta(days=30))}. "
            f"The issue opens on {bs_text(TODAY)} and closes on {bs_text(TODAY + timedelta(days=4))}.")
    ok, _, info = _verify(body)
    assert ok and info["opening"] == bs_text(TODAY)


def test_strict_date_mode(monkeypatch):
    assert _verify("The issue opens from today.")[0] is True          # default: lenient
    monkeypatch.setattr(ipo, "STRICT_DATE", True)
    assert _verify("The issue opens from today.")[0] is False
    assert _verify(f"opens from today ({bs_text(TODAY)})")[0] is True


def test_public_interface_matches_scheduler_call():
    import inspect
    params = inspect.signature(ipo.run_collection).parameters
    for name in ("delay", "ai_limit", "skip_ai", "dry_run", "run_date"):
        assert name in params
    assert hasattr(ipo.IpoAlertCollector, "enrich_pending")


def test_overlapping_run_is_refused():
    assert ipo._RUN_LOCK.acquire(blocking=False)
    try:
        assert ipo.run_collection(dry_run=True, skip_ai=True) == 0
    finally:
        ipo._RUN_LOCK.release()


# --------------------------------------------------------------------------- fake website
CLOSE = "IPO Closing Today: Siddhartha Hydro Power for General Public"
OPEN_OK = "IPO for General Public: Siddhartha Hydro Power To Issue 1,200,000 Units IPO Shares from Today"
OPEN_WRONG_DAY = "IPO for General Public: Mountain Cement To Issue 500,000 Units IPO Shares from Today"
OPEN_OLD = "IPO for General Public: Old Bank To Issue 300,000 Units IPO Shares from Today"


def _page(html):
    class R:
        content = html.encode()
        text = html
        def raise_for_status(self): pass
        def close(self): pass
    return R()


def build_site(today=TODAY):
    d = f"{today.strftime('%A')}, {today.strftime('%B')} {today.day}, {today.year}"
    old = today - timedelta(days=1)
    od = f"{old.strftime('%A')}, {old.strftime('%B')} {old.day}, {old.year}"

    def card(title, slug, dd):
        return (f"<div class='card'><h4><a href='/newsdetail/{slug}'>{title}</a></h4><span>{dd}</span></div>")

    listing = "<html><body>" + card(OPEN_OK, "ok", d) + card(CLOSE, "close", d) + \
        card(OPEN_WRONG_DAY, "wrong", d) + card(OPEN_OLD, "old", od) + "</body></html>"

    def article(opening_ad, stamp):
        return (f"<html><body><article><p>{stamp}</p>"
                f"<p>The issue will open from today ({bs_text(opening_ad)}) and close on {bs_text(opening_ad + timedelta(days=4))}. "
                f"Issue price Rs. 100 per unit for general public applicants.</p></article></body></html>")

    stamp = f"{today.strftime('%a')}, {today.strftime('%b')} {today.day}, {today.year} 7:35 AM"
    pages = {
        ipo.CATEGORY_URL: listing,
        "https://www.sharesansar.com/newsdetail/ok": article(today, stamp),
        "https://www.sharesansar.com/newsdetail/wrong": article(today + timedelta(days=5), stamp),
        **{f"https://www.sharesansar.com/newsdetail/p{i}": article(today, stamp) for i in range(5)},
    }

    class FakeSession:
        calls: list = []
        def __init__(self): self.headers = {}
        def get(self, url, timeout=None):
            FakeSession.calls.append(url)
            if url not in pages:
                raise requests.ConnectionError(f"no fake page for {url}")
            return _page(pages[url])
    return FakeSession


@pytest.fixture
def site(monkeypatch):
    fake = build_site()
    fake.calls = []
    monkeypatch.setattr(ipo.requests, "Session", fake)
    monkeypatch.setattr(ipo.time, "sleep", lambda *_: None)
    return fake


AI_GOOD = {"company_name": "Siddhartha Hydro Power Limited", "company_symbol": "SHPL", "issue_type": "IPO",
           "total_issue_units": 1200000, "price_per_unit": 100, "opening_date": "x", "closing_date": "y",
           "issue_purpose": "To fund a 20 MW hydropower project."}


def test_dry_run_collects_only_the_valid_alert(site, monkeypatch, capsys):
    monkeypatch.setattr(ipo.IpoAlertCollector, "call_llm", lambda self, m: json.dumps(AI_GOOD))
    n = ipo.run_collection(dry_run=True, run_date=TODAY, ai_limit=5)
    out = capsys.readouterr().out
    assert n == 1
    assert "Siddhartha Hydro Power" in out and "Mountain Cement" not in out and "Old Bank" not in out
    assert "article_text" not in out
    assert not any(u.endswith("/close") or u.endswith("/old") for u in site.calls), "non-matching articles must not be downloaded"


def test_ai_failure_still_yields_alert_in_dry_run(site, monkeypatch, capsys):
    def boom(self, m): raise RuntimeError("LLM down")
    monkeypatch.setattr(ipo.IpoAlertCollector, "call_llm", boom)
    assert ipo.run_collection(dry_run=True, run_date=TODAY) == 1
    out = json.loads(capsys.readouterr().out)
    assert out["ai_status"] == "pending" and out["company_name"] == "Siddhartha Hydro Power"
    assert out["total_issue_units"] == "1200000" and out["ai_error"].startswith("attempt=1")


def test_skip_ai_and_zero_limit_make_no_ai_calls(site, monkeypatch):
    calls = []
    monkeypatch.setattr(ipo.IpoAlertCollector, "call_llm", lambda self, m: calls.append(1) or "{}")
    ipo.run_collection(dry_run=True, run_date=TODAY, skip_ai=True)
    ipo.run_collection(dry_run=True, run_date=TODAY, ai_limit=0)
    assert calls == []


# --------------------------------------------------------------------------- PostgreSQL
@pytest.fixture
def db(site):
    ipo.engine.dispose()
    with ipo.engine.begin() as c:
        c.exec_driver_sql("DROP TABLE IF EXISTS ipo_alerts")
    yield ipo.engine
    with ipo.engine.begin() as c:
        c.exec_driver_sql("DROP TABLE IF EXISTS ipo_alerts")


def rows(db):
    with db.connect() as c:
        return c.execute(text("SELECT * FROM ipo_alerts ORDER BY id")).mappings().all()


@needs_db
def test_store_ai_ok_no_article_content_and_three_day_expiry(db, monkeypatch):
    monkeypatch.setattr(ipo.IpoAlertCollector, "call_llm", lambda self, m: json.dumps(AI_GOOD))
    assert ipo.run_collection(run_date=TODAY, ai_limit=3) == 1
    (r,) = rows(db)
    assert r["ai_status"] == "processed" and r["company_symbol"] == "SHPL" and float(r["price_per_unit"]) == 100
    assert r["total_issue_units"] == 1200000 and r["published_date"] == TODAY
    assert r["article_text"] is None and r["thumbnail_url"] is None and r["ai_error"] is None
    assert timedelta(days=2, hours=23) < r["expires_at"] - r["created_at"] < timedelta(days=3, hours=1)


@needs_db
def test_duplicate_prevention_and_no_redownload(db, site, monkeypatch):
    monkeypatch.setattr(ipo.IpoAlertCollector, "call_llm", lambda self, m: json.dumps(AI_GOOD))
    assert ipo.run_collection(run_date=TODAY) == 1
    site.calls.clear()
    assert ipo.run_collection(run_date=TODAY) == 0
    assert len(rows(db)) == 1
    assert not any(u.endswith("/ok") for u in site.calls), "stored article must not be downloaded again"
    # same headline + day under a different URL is blocked by the headline/day unique index
    c = ipo.IpoAlertCollector(today=TODAY, skip_ai=True)
    dup = c.build_row(OPEN_OK, "https://www.sharesansar.com/newsdetail/other-url", {}, {})
    dup.update(ai_status="pending", ai_model=None, ai_error=None)
    assert c.insert_alert(dup) is False


@needs_db
def test_ai_failure_stored_pending_then_retried_and_completed(db, monkeypatch):
    def boom(self, m): raise RuntimeError("LLM down")
    monkeypatch.setattr(ipo.IpoAlertCollector, "call_llm", boom)
    assert ipo.run_collection(run_date=TODAY) == 1
    (r,) = rows(db)
    assert r["ai_status"] == "pending" and r["company_name"] == "Siddhartha Hydro Power"
    assert r["total_issue_units"] == 1200000 and r["company_symbol"] is None
    assert r["ai_error"].startswith("attempt=1")

    monkeypatch.setattr(ipo.IpoAlertCollector, "call_llm", lambda self, m: json.dumps(AI_GOOD))
    assert ipo.run_collection(run_date=TODAY) == 0            # nothing new, but the pending row is enriched
    (r,) = rows(db)
    assert r["ai_status"] == "processed" and r["company_symbol"] == "SHPL" and r["ai_error"] is None
    assert r["company_name"] == "Siddhartha Hydro Power", "regex value kept; AI never overwrites it"
    assert r["telegram_sent"] is False and r["article_text"] is None


@needs_db
def test_pending_gives_up_after_max_attempts_and_respects_ai_limit(db, monkeypatch):
    calls = []
    def boom(self, m): calls.append(1); raise RuntimeError("LLM down")
    monkeypatch.setattr(ipo.IpoAlertCollector, "call_llm", boom)
    monkeypatch.setattr(ipo, "LLM_RETRIES", 1)
    monkeypatch.setattr(ipo, "AI_MAX_ATTEMPTS", 3)
    ipo.run_collection(run_date=TODAY)                          # attempt 1 (new article)
    ipo.run_collection(run_date=TODAY)                          # attempt 2
    assert rows(db)[0]["ai_status"] == "pending"
    ipo.run_collection(run_date=TODAY)                          # attempt 3 -> gives up
    assert rows(db)[0]["ai_status"] == "error"
    n = len(calls)
    ipo.run_collection(run_date=TODAY)                          # no further AI calls for an exhausted row
    assert len(calls) == n == 3
    ipo.run_collection(run_date=TODAY, ai_limit=0)
    assert len(calls) == 3


@needs_db
def test_ai_limit_caps_calls_per_execution(db, monkeypatch):
    monkeypatch.setattr(ipo, "LLM_RETRIES", 1)
    with ipo.engine.begin() as c:
        c.exec_driver_sql(ipo.SCHEMA.split(";")[0])
    calls = []
    monkeypatch.setattr(ipo.IpoAlertCollector, "call_llm", lambda self, m: calls.append(1) or json.dumps(AI_GOOD))
    col = ipo.IpoAlertCollector(today=TODAY, ai_limit=2, delay=0)
    for i in range(5):
        r = col.build_row(f"IPO for General Public: Co{i} To Issue 1,000 Units IPO Shares from Today",
                          f"https://www.sharesansar.com/newsdetail/p{i}", {}, {})
        r.update(ai_status="pending", ai_model=None, ai_error=None)
        assert col.insert_alert(r)
    assert col.enrich_pending() == 2
    assert len(calls) == 2 and col.ai_budget == 0
    statuses = sorted(x["ai_status"] for x in rows(db))
    assert statuses == ["pending"] * 3 + ["processed"] * 2
    assert col.enrich_pending() == 0 and len(calls) == 2          # budget spent: no more calls this execution


@needs_db
def test_old_rows_expire_and_legacy_article_text_is_scrubbed(db, monkeypatch):
    monkeypatch.setattr(ipo.IpoAlertCollector, "call_llm", lambda self, m: json.dumps(AI_GOOD))
    ipo.run_collection(run_date=TODAY)
    with db.begin() as c:
        c.execute(text("UPDATE ipo_alerts SET article_text='LONG TEXT', thumbnail_url='http://x/y.jpg'"))
        c.execute(text("""INSERT INTO ipo_alerts (article_url, headline, published_date, expires_at)
                          VALUES ('http://old', 'old one', CURRENT_DATE - 5, NOW() - interval '1 day')"""))
    ipo.run_collection(run_date=TODAY)
    got = rows(db)
    assert [r["article_url"].endswith("/ok") for r in got] == [True], "expired row deleted"
    assert got[0]["article_text"] is None and got[0]["thumbnail_url"] is None
