"""
IPO alert collector for a Telegram bot (ShareSansar -> PostgreSQL).

Keeps ONLY articles that are all of:
  1. headline like "IPO for General Public: <Company> To Issue N Units IPO Shares from Today"
     (IPO + "General Public" + "from/opens today"; closing/allotment/result news is ignored)
  2. published today (Nepal time)
  3. the issue (opening) date written inside the article equals today's date
     (Nepali BS dates such as "18th Mangsir, 2083" are converted to AD and compared)

Stores ONLY what the Telegram alert shows: headline, article link, company
name + symbol, issue type, opening/closing date, price per unit, total units,
purpose. No article text, HTML, thumbnail, prompt, AI response, face value,
extended date or date-check data is stored.

Each qualifying article is stored once (unique URL) and deleted after 3 days.
Safe to run every 30 minutes: already-stored articles are skipped before any
download or AI call.

Hybrid extraction (the collector never depends on the AI being available):
  1. Regex/headline fields (company, units, opening/closing text) are extracted
     deterministically and the alert is STORED IMMEDIATELY.
  2. The AI fills the hard fields (symbol, issue price, purpose). It runs in
     memory on the article text, at most `ai_limit` calls per execution (new
     articles first, then pending ones).
  3. If the AI is off, over budget, fails, or returns nothing useful, the row is
     stored with ai_status = 'pending'. Later runs re-download the article (no
     text is kept), retry it, and give up after IPO_AI_MAX_ATTEMPTS (ai_status
     = 'error'); the alert itself stays usable either way.

.env (project root), same as before:
    DATABASE_URL=...
    FREELLM_API_KEY=...
    FREELLM_BASE_URL=https://freellmapi-tsk8.onrender.com/v1
    FREELLM_MODEL=auto

Install:
    pip install requests beautifulsoup4 sqlalchemy pydantic-settings "psycopg[binary]" nepali-datetime

Run:
    python scripts/ipo_alert_collector.py
    python scripts/ipo_alert_collector.py --dry-run
    python scripts/ipo_alert_collector.py --date 2026-12-04 --dry-run   # test with a past day
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import resource
import sys
import threading
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import NamedTuple, Optional
from urllib.parse import urljoin, urlparse

# Make `import common...` work wherever this script is placed inside the project.
for _parent in Path(__file__).resolve().parents:
    if (_parent / "common").is_dir():
        if str(_parent) not in sys.path:
            sys.path.insert(0, str(_parent))
        break

import requests
from bs4 import BeautifulSoup, Tag
from sqlalchemy import text

from common.config import settings
from common.db import check_database_connection, close_database_connection, engine

try:
    import nepali_datetime  # pip install nepali-datetime
except ImportError:  # BS dates cannot be verified without it
    nepali_datetime = None

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------

BASE_URL = "https://www.sharesansar.com"
CATEGORY_URL = f"{BASE_URL}/category/ipo-fpo-news"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/120.0.0.0 Safari/537.36"
)
NPT = timezone(timedelta(hours=5, minutes=45))  # Nepal Standard Time
KEEP_DAYS = 3
MAX_PAGE_BYTES = 3_000_000        # refuse unexpectedly large pages instead of loading them
AI_MAX_ATTEMPTS = max(1, int(os.environ.get("IPO_AI_MAX_ATTEMPTS", "5")))
AI_BODY_CHARS = 12000             # article characters sent to the AI (in memory only)
# IPO_STRICT_DATE=1: reject an article whose opening date cannot be found or verified (default keeps the
# lenient behaviour: published-today + "from today" headline is enough when the text has no date).
STRICT_DATE = os.environ.get("IPO_STRICT_DATE", "0").strip().lower() in ("1", "true", "yes", "on")
_RUN_LOCK = threading.Lock()      # one collection pass at a time inside this process

LLM_API_KEY = settings.FREELLM_API_KEY.strip()
LLM_BASE_URL = settings.FREELLM_BASE_URL.strip().rstrip("/")
LLM_MODEL = settings.FREELLM_MODEL.strip() or "auto"
LLM_TIMEOUT = settings.LLM_TIMEOUT
LLM_RETRIES = max(1, settings.LLM_RETRIES)

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("ipo-alert")

SCHEMA = """
CREATE TABLE IF NOT EXISTS ipo_alerts (
    id                     BIGSERIAL PRIMARY KEY,
    article_url            TEXT NOT NULL UNIQUE,
    headline               TEXT NOT NULL,
    published_date         DATE NOT NULL,
    issue_date_ad          DATE,
    date_check             TEXT,
    thumbnail_url          TEXT,

    company_name           TEXT,
    company_symbol         TEXT,
    issue_type             TEXT,
    total_issue_units      BIGINT,
    price_per_unit         NUMERIC(14,2),
    face_value             NUMERIC(14,2),
    opening_date_original  TEXT,
    closing_date_original  TEXT,
    extended_closing_date  TEXT,
    issue_purpose          TEXT,

    article_text           TEXT,
    ai_status              TEXT DEFAULT 'pending',
    ai_error               TEXT,
    ai_model               TEXT,
    ai_processed_at        TIMESTAMPTZ,

    telegram_sent          BOOLEAN DEFAULT FALSE,
    telegram_sent_at       TIMESTAMPTZ,

    created_at             TIMESTAMPTZ DEFAULT NOW(),
    expires_at             TIMESTAMPTZ NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_ipo_alerts_headline_day
    ON ipo_alerts (lower(headline), published_date);

CREATE INDEX IF NOT EXISTS idx_ipo_alerts_expires
    ON ipo_alerts (expires_at);

CREATE INDEX IF NOT EXISTS idx_ipo_alerts_unsent
    ON ipo_alerts (telegram_sent);

CREATE INDEX IF NOT EXISTS idx_ipo_alerts_pending
    ON ipo_alerts (created_at DESC) WHERE ai_status = 'pending'
"""

SYSTEM_PROMPT = """
You extract details from a ShareSansar news article about a Nepal IPO that is
opening for the GENERAL PUBLIC. Return ONE valid JSON object only (no Markdown,
no commentary) with exactly these keys:

{
  "company_name": null,
  "company_symbol": null,
  "issue_type": null,
  "total_issue_units": null,
  "price_per_unit": null,
  "opening_date": null,
  "closing_date": null,
  "issue_purpose": null
}

Rules:
- Never invent or infer facts. Use null when the article does not state it.
- total_issue_units = the number of units being offered to the GENERAL PUBLIC in
  this opening (the figure the headline/lead announces). Digits only.
- price_per_unit = the issue/offer price per unit, only if explicitly stated as
  the issue or offer price. Do NOT use the face/par value; if only face value is
  given, price_per_unit is null.
- opening_date, closing_date: copy the date text exactly as written in the
  article (e.g. "18th Mangsir, 2083"). Do not convert.
- issue_purpose: one short sentence (max ~200 characters) on what the money
  will be used for.
- issue_type: e.g. "IPO".
- Do NOT extract anything else (issue manager, eligible applicants, platform,
  total issue amount, application limits, face value, extended dates).
"""

# --------------------------------------------------------------------------
# Headline filter
# --------------------------------------------------------------------------

_RE_IPO = re.compile(r"\bIPO\b", re.I)
_RE_GENERAL = re.compile(r"general\s+public", re.I)
_RE_OPENS_TODAY = re.compile(
    r"\b(?:from|opens?|opening|open|starts?|starting|begins?|beginning)\s+today\b", re.I)
_RE_EXCLUDE = re.compile(
    r"\b(?:clos\w*|last\s+day|oversubscri\w*|allot\w*|result\w*|extend\w*|"
    r"right\s+share\w*|fpo|rights?)\b",
    re.I,
)


def headline_matches(headline: str) -> bool:
    return bool(
        _RE_IPO.search(headline)
        and _RE_GENERAL.search(headline)
        and _RE_OPENS_TODAY.search(headline)
        and not _RE_EXCLUDE.search(headline)
    )


def units_from_headline(headline: str) -> Optional[int]:
    m = re.search(r"([\d,]{4,})\s+units?", headline, re.I)
    return safe_integer(m.group(1)) if m else None


def company_from_headline(headline: str) -> Optional[str]:
    m = re.search(
        r"general\s+public\s*[:\-\u2013]\s*(.+?)\s+(?:to\s+issue|issues?|to\s+open|opens?|opening|announces)\b",
        headline, re.I,
    )
    return clean_text(m.group(1)) if m else None


# --------------------------------------------------------------------------
# Date handling (Nepali BS + English AD)
# --------------------------------------------------------------------------

BS_MONTHS = {
    "baisakh": 1, "baishakh": 1, "vaishakh": 1, "boisakh": 1,
    "jestha": 2, "jeth": 2, "jyestha": 2,
    "ashadh": 3, "asar": 3, "ashad": 3, "asadh": 3,
    "shrawan": 4, "srawan": 4, "saun": 4, "shrawn": 4,
    "bhadra": 5, "bhadau": 5,
    "ashwin": 6, "asoj": 6, "ashoj": 6, "aswin": 6,
    "kartik": 7, "kattik": 7, "kartick": 7,
    "mangsir": 8, "mangshir": 8, "marg": 8, "mangsar": 8,
    "poush": 9, "push": 9, "pous": 9,
    "magh": 10, "maagh": 10,
    "falgun": 11, "phalgun": 11, "fagun": 11,
    "chaitra": 12, "chait": 12,
}
AD_MONTHS = {
    m: i for i, m in enumerate(
        ["january", "february", "march", "april", "may", "june", "july",
         "august", "september", "october", "november", "december"], start=1)
}

_BS_RE = re.compile(
    r"\b(\d{1,2})(?:st|nd|rd|th)?\s+("
    + "|".join(sorted(BS_MONTHS, key=len, reverse=True))
    + r")\b,?\s*(20\d{2})\b",
    re.I,
)
_AD_DMY_RE = re.compile(
    r"\b(\d{1,2})(?:st|nd|rd|th)?\s+(" + "|".join(AD_MONTHS) + r")\b,?\s*(20\d{2})\b", re.I)
_AD_MDY_RE = re.compile(
    r"\b(" + "|".join(AD_MONTHS) + r")\s+(\d{1,2})(?:st|nd|rd|th)?,?\s*(20\d{2})\b", re.I)


class FoundDate(NamedTuple):
    start: int
    end: int
    original: str
    calendar: str            # "BS" or "AD"
    ad_date: Optional[date]  # None if it could not be converted/verified


def _bs_to_ad(year: int, month: int, day: int) -> Optional[date]:
    if nepali_datetime is None:
        return None
    try:
        return nepali_datetime.date(year, month, day).to_datetime_date()
    except (ValueError, OverflowError):
        return None


def find_dates(body: str) -> list[FoundDate]:
    found: list[FoundDate] = []
    for m in _BS_RE.finditer(body):
        found.append(FoundDate(
            m.start(), m.end(), m.group(0), "BS",
            _bs_to_ad(int(m.group(3)), BS_MONTHS[m.group(2).lower()], int(m.group(1)))))
    for m in _AD_DMY_RE.finditer(body):
        try:
            d = date(int(m.group(3)), AD_MONTHS[m.group(2).lower()], int(m.group(1)))
        except ValueError:
            d = None
        found.append(FoundDate(m.start(), m.end(), m.group(0), "AD", d))
    for m in _AD_MDY_RE.finditer(body):
        try:
            d = date(int(m.group(3)), AD_MONTHS[m.group(1).lower()], int(m.group(2)))
        except ValueError:
            d = None
        found.append(FoundDate(m.start(), m.end(), m.group(0), "AD", d))
    return sorted(found, key=lambda f: f.start)


def date_after(body: str, pattern: str, dates: list[FoundDate],
               window: int = 80) -> Optional[FoundDate]:
    """First date appearing within `window` characters after a regex match."""
    for m in re.finditer(pattern, body, re.I):
        for d in dates:
            if m.end() <= d.start <= m.end() + window:
                return d
    return None


def find_issue_date(body: str, dates: list[FoundDate]) -> Optional[FoundDate]:
    """The opening date: the date right after 'today', else the first date."""
    anchored = date_after(body, r"\btoday\b", dates, window=60)
    if anchored:
        return anchored
    # No "today" anchor: a date right after an explicit opening phrase beats "the first date in the text".
    opened = date_after(body, r"\b(?:open(?:s|ing)?|start(?:s|ing)?|begin(?:s|ning)?)\s+(?:date\s+)?(?:on|from|:)", dates, window=40)
    if opened:
        return opened
    return dates[0] if dates else None


def parse_listing_date(value: Optional[str], url: str) -> Optional[date]:
    if value:
        for fmt in ("%A, %B %d, %Y", "%a, %b %d, %Y", "%Y-%m-%d"):
            try:
                return datetime.strptime(value.strip(), fmt).date()
            except ValueError:
                pass
    m = re.search(r"(\d{4}-\d{2}-\d{2})/?$", urlparse(url).path)
    if m:
        try:
            return date.fromisoformat(m.group(1))
        except ValueError:
            return None
    return None


def page_published_date(soup: BeautifulSoup) -> Optional[date]:
    """Reads e.g. 'Fri, Dec 4, 2026 7:35 AM' from the article page."""
    page_text = soup.get_text(" ", strip=True)
    m = re.search(
        r"\b(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun),\s+([A-Z][a-z]{2})\s+(\d{1,2}),\s+(20\d{2})", page_text)
    if not m:
        return None
    try:
        return datetime.strptime(f"{m.group(1)} {m.group(2)} {m.group(3)}", "%b %d %Y").date()
    except ValueError:
        return None


# --------------------------------------------------------------------------
# Small helpers
# --------------------------------------------------------------------------


def clean_text(value: str) -> str:
    return re.sub(r"\s+", " ", value or "").strip()


def safe_integer(value):
    if value is None or value == "" or isinstance(value, bool):
        return None
    digits = re.sub(r"[^0-9]", "", str(value).replace(",", "").split(".")[0])
    return int(digits) if digits else None


def safe_decimal(value):
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        cleaned = re.sub(r"[^0-9.]", "", str(value).replace(",", ""))
        return Decimal(cleaned) if cleaned else None
    except InvalidOperation:
        return None


def as_text(value) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, str):
        return value.strip() or None
    return json.dumps(value, ensure_ascii=False)


def parse_json_response(content: str) -> dict:
    content = (content or "").strip()
    content = re.sub(r"<think>.*?</think>", "", content, flags=re.S | re.I).strip()
    content = re.sub(r"^```(?:json)?\s*|\s*```$", "", content, flags=re.I)
    try:
        data = json.loads(content)
    except json.JSONDecodeError:
        match = re.search(r"\{.*\}", content, flags=re.S)
        if not match:
            raise ValueError("AI response did not contain a JSON object")
        data = json.loads(match.group(0))
    if not isinstance(data, dict):
        raise ValueError("AI response JSON must be an object")
    return data


# --------------------------------------------------------------------------
# Collector
# --------------------------------------------------------------------------


class IpoAlertCollector:
    def __init__(self, today: date, delay: float = 1.5, dry_run: bool = False,
                 skip_ai: bool = False, ai_limit: int = 20):
        self.today = today
        self.delay = max(0.75, delay)
        self.dry_run = dry_run
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": USER_AGENT,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
            "Referer": CATEGORY_URL,
        })
        self.model = LLM_MODEL
        self.use_ai = bool(LLM_API_KEY) and not skip_ai and ai_limit > 0
        self.ai_budget = max(0, int(ai_limit)) if self.use_ai else 0   # AI calls left in this execution
        self.fresh_urls: set[str] = set()      # stored by THIS run: never retried by the same run
        if not self.use_ai:
            log.warning("AI extraction is OFF; alerts are stored with headline/regex fields only (ai_status=pending).")
        if not dry_run:
            self.ensure_schema()

    # ---- database ---------------------------------------------------------

    def ensure_schema(self) -> None:
        statements = [s.strip() for s in SCHEMA.split(";") if s.strip()]
        with engine.begin() as conn:
            for statement in statements:
                conn.exec_driver_sql(statement)

    def purge_expired(self) -> None:
        with engine.begin() as conn:
            result = conn.execute(text("DELETE FROM ipo_alerts WHERE expires_at < NOW()"))
            # Rows written by older versions may still carry article text / thumbnails: drop them now.
            scrubbed = conn.execute(text(
                "UPDATE ipo_alerts SET article_text = NULL, thumbnail_url = NULL "
                "WHERE article_text IS NOT NULL OR thumbnail_url IS NOT NULL"))
        if result.rowcount:
            log.info("Deleted %s expired alert(s) (older than %s days).", result.rowcount, KEEP_DAYS)
        if scrubbed.rowcount:
            log.info("Cleared stored article text/thumbnail from %s legacy alert(s).", scrubbed.rowcount)

    def url_exists(self, url: str) -> bool:
        with engine.connect() as conn:
            return conn.execute(
                text("SELECT 1 FROM ipo_alerts WHERE article_url = :u"), {"u": url}
            ).first() is not None

    def insert_alert(self, row: dict) -> bool:
        """Returns True if a new row was inserted, False if it already existed."""
        with engine.begin() as conn:
            result = conn.execute(text("""
                INSERT INTO ipo_alerts
                    (article_url, headline, published_date,
                     company_name, company_symbol, issue_type,
                     total_issue_units, price_per_unit,
                     opening_date_original, closing_date_original, issue_purpose,
                     ai_status, ai_error, ai_model, ai_processed_at, expires_at)
                VALUES
                    (:article_url, :headline, :published_date,
                     :company_name, :company_symbol, :issue_type,
                     :total_issue_units, :price_per_unit,
                     :opening_original, :closing_original, :issue_purpose,
                     CAST(:ai_status AS text), :ai_error, :ai_model,
                     CASE WHEN CAST(:ai_status AS text) = 'processed' THEN NOW() END,
                     NOW() + make_interval(days => :keep_days))
                ON CONFLICT DO NOTHING
                RETURNING id
            """), {**row, "keep_days": KEEP_DAYS})
            return result.first() is not None

    # ---- scraping ---------------------------------------------------------

    def get(self, url: str) -> BeautifulSoup:
        response = self.session.get(url, timeout=40)
        try:
            response.raise_for_status()
            if len(response.content) > MAX_PAGE_BYTES:
                raise requests.RequestException(f"page larger than {MAX_PAGE_BYTES} bytes: {url}")
            html = response.text
        finally:
            response.close()
        time.sleep(self.delay)
        return BeautifulSoup(html, "html.parser")

    @staticmethod
    def _find_card(link: Tag) -> Tag:
        best = link.parent if isinstance(link.parent, Tag) else link
        for parent in link.parents:
            if not isinstance(parent, Tag) or parent.name in {"body", "html", "[document]"}:
                break
            hrefs = {a.get("href") for a in parent.select("a[href*='/newsdetail/']")
                     if a.find_parent("h4") is not None}
            if len(hrefs) > 1:
                break
            best = parent
        return best

    def parse_listing(self, soup: BeautifulSoup) -> list[dict]:
        links = soup.select("h4 a[href*='/newsdetail/']")
        if not links:
            links = [a for a in soup.select("a[href*='/newsdetail/']")
                     if not a.find_parent(["nav", "header", "footer", "aside"])]
        date_re = re.compile(
            r"(?:Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday),\s+"
            r"[A-Z][a-z]+\s+\d{1,2},\s+\d{4}")

        records, seen = [], set()
        for link in links:
            href = (link.get("href") or "").strip()
            if not href:
                continue
            article_url = urljoin(BASE_URL, href)
            parsed = urlparse(article_url)
            if parsed.netloc not in {"www.sharesansar.com", "sharesansar.com"}:
                continue
            if "/newsdetail/" not in parsed.path or article_url in seen:
                continue
            title = clean_text(link.get("title") or link.get_text(" ", strip=True))
            if not title:
                continue
            seen.add(article_url)

            card = self._find_card(link)
            m = date_re.search(clean_text(card.get_text(" ", strip=True)))
            records.append({
                "title": title,
                "article_url": article_url,
                "published_date": parse_listing_date(m.group(0) if m else None, article_url),
            })
        return records

    @staticmethod
    def extract_article_text(soup: BeautifulSoup) -> str:
        selectors = [
            ".news-detail", ".news-details", ".news-content", ".news-description",
            ".article-content", ".article-body", ".detail-content", ".content-area",
            "article", "main",
        ]
        candidates: list[Tag] = []
        for selector in selectors:
            candidates.extend(soup.select(selector))
        if not candidates:
            for p in soup.find_all("p"):
                parent = p.parent
                for _ in range(4):
                    if not isinstance(parent, Tag) or parent.name in {"body", "html"}:
                        break
                    candidates.append(parent)
                    parent = parent.parent

        best_text, best_len = "", 0
        for node in candidates:
            if node.name in {"nav", "header", "footer", "aside", "script", "style"}:
                continue
            paragraphs: list[str] = []
            for el in node.find_all(["p", "h2", "h3", "li"], recursive=True):
                if el.find_parent(["nav", "header", "footer", "aside"]):
                    continue
                t = clean_text(el.get_text(" ", strip=True))
                if len(t) >= 25 and t not in paragraphs:
                    paragraphs.append(t)
            joined = "\n\n".join(paragraphs)
            if len(joined) > best_len:
                best_text, best_len = joined, len(joined)

        if not best_text:
            paragraphs = []
            for p in soup.find_all("p"):
                if p.find_parent(["nav", "header", "footer", "aside"]):
                    continue
                t = clean_text(p.get_text(" ", strip=True))
                if len(t) >= 25 and t not in paragraphs:
                    paragraphs.append(t)
            best_text = "\n\n".join(paragraphs)

        # Drop sidebar blocks that sometimes sit inside the same container.
        best_text = re.split(r"\n\s*(?:Company Profile|Recent News|Recent Interviews)\b",
                             best_text)[0]
        return best_text.strip()

    # ---- verification -----------------------------------------------------

    def verify(self, record: dict, soup: BeautifulSoup, body: str):
        """Returns (ok, reason, info). Rejects only on a proven date mismatch."""
        page_date = page_published_date(soup)
        if page_date is not None and page_date != self.today:
            return False, f"article page says it was published {page_date}, not today", {}

        dates = find_dates(body)
        issue = find_issue_date(body, dates)
        info = {"opening": issue.original if issue else None}

        if issue is None and STRICT_DATE:
            return False, "no opening date found in the article (IPO_STRICT_DATE=1)", {}
        if issue is None:
            return True, "no issue date in text; relying on published-today + 'from today'", info

        if issue.ad_date is None:
            if issue.calendar == "BS" and nepali_datetime is None and STRICT_DATE:
                return False, "BS date not verifiable (library missing, IPO_STRICT_DATE=1)", {}
            if issue.calendar == "BS" and nepali_datetime is None:
                log.warning("nepali-datetime not installed; cannot verify BS date %r. "
                            "Run: pip install nepali-datetime", issue.original)
                return True, "BS date not verifiable (library missing)", info
            return False, f"issue date {issue.original!r} is not a valid calendar date", {}

        if issue.ad_date != self.today:
            return False, (f"issue date {issue.original!r} = {issue.ad_date}, "
                           f"today is {self.today}"), {}

        # closing date (text only, fallback if the AI leaves it empty)
        info["closing"] = (date_after(body, r"clos(?:e|es|ing)\s+on", dates) or
                           date_after(body, r"scheduled\s+to\s+close", dates))
        return True, "issue date matches today", info

    # ---- main steps -------------------------------------------------------

    @staticmethod
    def attempts_in(ai_error: Optional[str]) -> int:
        m = re.search(r"attempt=(\d+)", ai_error or "")
        return int(m.group(1)) if m else 0

    @staticmethod
    def ai_is_useful(ai: dict) -> bool:
        """AI output counts as complete when it filled at least one of the fields only the AI can supply."""
        return bool(ai) and any(ai.get(k) not in (None, "", []) for k in
                                ("company_symbol", "price_per_unit", "issue_purpose"))

    def try_ai(self, headline: str, url: str, body: str) -> tuple[dict, Optional[str]]:
        """One budgeted AI call. Returns (details, problem). Never raises."""
        if self.ai_budget <= 0:
            return {}, None                        # not attempted: budget used up, stays pending
        self.ai_budget -= 1
        try:
            ai = self.extract_details(headline, url, body)
        except Exception as exc:
            return {}, f"{type(exc).__name__}: {exc}"
        if not self.ai_is_useful(ai):
            return {}, "AI returned no symbol, price or purpose"
        return ai, None

    def collect(self) -> int:
        log.info("Today (Nepal) = %s", self.today)
        soup = self.get(CATEGORY_URL)  # page 1 holds everything published today
        records = self.parse_listing(soup)
        soup.decompose()
        del soup
        if not records:
            log.warning("No articles parsed from listing page.")
            return 0
        log.info("Listing page: %s articles", len(records))

        inserted = 0
        for rec in records:
            title = rec["title"]
            if not headline_matches(title):
                continue
            if rec["published_date"] != self.today:
                log.info("Skip (not published today: %s): %s", rec["published_date"], title)
                continue
            if not self.dry_run and self.url_exists(rec["article_url"]):
                log.info("Skip (already stored): %s", title)
                continue

            try:
                article_soup = self.get(rec["article_url"])
            except requests.RequestException as exc:
                log.warning("Article request failed %s: %s", rec["article_url"], exc)
                continue

            body = self.extract_article_text(article_soup)
            ok, reason, info = self.verify(rec, article_soup, body)
            if not ok:
                log.info("Rejected: %s | %s", title, reason)
                article_soup.decompose()
                continue
            log.info("MATCH: %s | %s", title, reason)

            # Regex fields are already known; the AI only adds what regex cannot (best effort, budgeted).
            ai, problem = self.try_ai(title, rec["article_url"], body)
            if problem:
                log.warning("AI extraction failed, alert stored as pending: %s | %s", title, problem)
            # Release the article now: nothing below needs the HTML or the text.
            article_soup.decompose()
            del article_soup, body

            row = self.build_row(title, rec["article_url"], info, ai)
            row["ai_status"] = "processed" if ai else "pending"
            row["ai_model"] = self.model if ai else None
            row["ai_error"] = None if ai or problem is None else f"attempt=1; {problem}"[:300]
            if self.dry_run:
                print(json.dumps({k: str(v) for k, v in row.items()}, indent=2, ensure_ascii=False))
                inserted += 1
            elif self.insert_alert(row):
                inserted += 1
                self.fresh_urls.add(rec["article_url"])
                log.info("Stored alert (%s): %s", row["ai_status"], title)
            else:
                log.info("Already stored (duplicate): %s", title)
        return inserted

    def build_row(self, title: str, url: str, info: dict, ai: dict) -> dict:
        closing = info.get("closing")
        return {
            "article_url": url,
            "headline": title,
            "published_date": self.today,
            "company_name": as_text(ai.get("company_name")) or company_from_headline(title),
            "company_symbol": as_text(ai.get("company_symbol")),
            "issue_type": as_text(ai.get("issue_type")),
            "total_issue_units": units_from_headline(title) or safe_integer(ai.get("total_issue_units")),
            "price_per_unit": safe_decimal(ai.get("price_per_unit")),
            "opening_original": as_text(ai.get("opening_date")) or info.get("opening"),
            "closing_original": as_text(ai.get("closing_date")) or (closing.original if closing else None),
            "issue_purpose": as_text(ai.get("issue_purpose")),
        }

    # ---- AI enrichment of pending alerts ---------------------------------

    def enrich_pending(self, limit: Optional[int] = None) -> int:
        """Retry alerts stored as 'pending'. The article is downloaded again (its text is never stored),
        processed in memory and released. Spends at most `limit` (and the remaining budget) AI calls.
        Returns the number of alerts completed."""
        if self.dry_run:
            return 0
        if not self.use_ai:
            log.info("AI enrichment skipped (AI off or no API key).")
            return 0
        allowed = self.ai_budget if limit is None else min(int(limit), self.ai_budget)
        if allowed <= 0:
            return 0
        with engine.connect() as conn:
            rows = conn.execute(text("""
                SELECT id, headline, article_url, ai_error
                FROM ipo_alerts
                WHERE ai_status = 'pending' AND expires_at > NOW()
                ORDER BY created_at DESC
                LIMIT :n
            """), {"n": allowed + len(self.fresh_urls)}).all()
        rows = [r for r in rows if r[2] not in self.fresh_urls][:allowed]
        if rows:
            log.info("Pending alerts to enrich: %s (AI budget %s)", len(rows), allowed)

        done = 0
        for alert_id, headline, url, ai_error in rows:
            attempts = self.attempts_in(ai_error) + 1
            ai: dict = {}
            problem: Optional[str] = None
            try:
                article_soup = self.get(url)
                body = self.extract_article_text(article_soup)
                article_soup.decompose()
                del article_soup
                ai, problem = self.try_ai(headline, url, body)
                del body
            except requests.RequestException as exc:
                self.ai_budget -= 1            # a failed attempt costs budget so a bad site cannot loop
                problem = f"{type(exc).__name__}: {exc}"
            if ai:
                self._save_enrichment(alert_id, ai)
                done += 1
                log.info("AI details saved: %s", headline)
            else:
                exhausted = attempts >= AI_MAX_ATTEMPTS
                note = f"attempt={attempts}; {problem or 'AI budget used'}"[:300]
                self._mark_attempt(alert_id, note, "error" if exhausted else "pending")
                log.warning("AI enrichment %s for %s (%s/%s): %s", "gave up" if exhausted else "will retry",
                            headline, attempts, AI_MAX_ATTEMPTS, problem)
            if self.ai_budget <= 0:
                break
        return done

    def _save_enrichment(self, alert_id: int, ai: dict) -> None:
        with engine.begin() as conn:
            conn.execute(text("""
                UPDATE ipo_alerts SET
                    company_name = COALESCE(company_name, :company_name),
                    company_symbol = COALESCE(:company_symbol, company_symbol),
                    issue_type = COALESCE(:issue_type, issue_type),
                    total_issue_units = COALESCE(total_issue_units, :units),
                    price_per_unit = COALESCE(:price, price_per_unit),
                    opening_date_original = COALESCE(opening_date_original, :opening),
                    closing_date_original = COALESCE(closing_date_original, :closing),
                    issue_purpose = COALESCE(:purpose, issue_purpose),
                    ai_model = :model, ai_processed_at = NOW(),
                    ai_status = 'processed', ai_error = NULL
                WHERE id = :id
            """), {
                "company_name": as_text(ai.get("company_name")),
                "company_symbol": as_text(ai.get("company_symbol")),
                "issue_type": as_text(ai.get("issue_type")),
                "units": safe_integer(ai.get("total_issue_units")),
                "price": safe_decimal(ai.get("price_per_unit")),
                "opening": as_text(ai.get("opening_date")),
                "closing": as_text(ai.get("closing_date")),
                "purpose": as_text(ai.get("issue_purpose")),
                "model": self.model, "id": alert_id,
            })

    def _mark_attempt(self, alert_id: int, note: str, status: str) -> None:
        with engine.begin() as conn:
            conn.execute(text("UPDATE ipo_alerts SET ai_status = :s, ai_error = :e WHERE id = :id"),
                         {"s": status, "e": note, "id": alert_id})

    # ---- AI call (best effort) --------------------------------------------

    def call_llm(self, messages: list[dict]) -> str:
        last_exc: Optional[Exception] = None
        for attempt in range(1, LLM_RETRIES + 1):
            try:
                response = requests.post(
                    f"{LLM_BASE_URL}/chat/completions",
                    headers={"Authorization": f"Bearer {LLM_API_KEY}",
                             "Content-Type": "application/json"},
                    json={"model": self.model, "temperature": 0.1, "messages": messages},
                    timeout=LLM_TIMEOUT,
                )
                if 400 <= response.status_code < 500 and response.status_code != 429:
                    raise RuntimeError(f"LLM API error {response.status_code}: {response.text[:300]}")
                if response.status_code >= 500 or response.status_code == 429:
                    raise requests.HTTPError(f"{response.status_code}: {response.text[:200]}")
                content = response.json()["choices"][0]["message"]["content"]
                if not content or not content.strip():
                    raise ValueError("LLM returned empty content")
                return content
            except RuntimeError:
                raise
            except (requests.RequestException, KeyError, IndexError, ValueError) as exc:
                last_exc = exc
                if attempt < LLM_RETRIES:
                    wait = min(2 ** attempt * 2, 30)
                    log.warning("LLM attempt %s/%s failed (%s); retrying in %ss",
                                attempt, LLM_RETRIES, exc, wait)
                    time.sleep(wait)
        raise RuntimeError(f"LLM failed after {LLM_RETRIES} attempts: {last_exc}")

    def extract_details(self, headline: str, url: str, body: str) -> dict:
        """One LLM call on the in-memory article text. Raises on failure."""
        user_content = (f"Headline: {headline}\nSource URL: {url}\n\n"
                        f"Article text:\n{body[:AI_BODY_CHARS]}")
        return parse_json_response(self.call_llm([
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": user_content},
        ]))


def run_collection(
    *, delay: float = 1.5, ai_limit: int = 20, skip_ai: bool = False,
    dry_run: bool = False, run_date: date | None = None,
) -> int:
    """Run one collection pass; shared by the CLI and the Render scheduler (public signature unchanged).

    ai_limit  max AI calls in this execution (new alerts first, then pending ones); 0 disables the AI.
    skip_ai   never call the AI (alerts are stored pending and enriched by a later run).
    dry_run   print matches, no database writes, no pending enrichment.
    Overlapping calls in one process are refused: the second returns 0 immediately.
    """
    if not _RUN_LOCK.acquire(blocking=False):
        log.warning("IPO collection already running in this process; skipping this call.")
        return 0
    try:
        today = run_date or datetime.now(NPT).date()
        if nepali_datetime is None:
            log.warning("nepali-datetime is not installed; BS issue dates can't be verified. pip install nepali-datetime")
        if not dry_run and not check_database_connection():
            raise RuntimeError("Cannot connect to the database. Check DATABASE_URL.")
        try:
            collector = IpoAlertCollector(today=today, delay=delay, dry_run=dry_run,
                                          skip_ai=skip_ai, ai_limit=ai_limit)
            if not dry_run:
                collector.purge_expired()
            rss_before = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            new_count = collector.collect()
            log.info("New alerts this run: %s", new_count)
            if not dry_run and collector.use_ai:
                collector.enrich_pending()
            log.info("IPO run memory: peak RSS of this process %.0f MB (was %.0f MB before the run)",
                     resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, rss_before / 1024)
            return new_count
        finally:
            if not dry_run:
                close_database_connection()
    finally:
        _RUN_LOCK.release()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="IPO alert collector (general-public openings, today only)")
    parser.add_argument("--delay", type=float, default=1.5)
    parser.add_argument("--ai-limit", type=int, default=20, help="max AI calls per execution (0 = no AI)")
    parser.add_argument("--skip-ai", action="store_true", help="Do not call the LLM")
    parser.add_argument("--dry-run", action="store_true", help="Print matches; no database writes (AI still runs if a key is set)")
    parser.add_argument("--date", default=None, help="Pretend today is YYYY-MM-DD (for testing with a past day)")
    args = parser.parse_args(argv)
    run_collection(
        delay=args.delay, ai_limit=args.ai_limit, skip_ai=args.skip_ai,
        dry_run=args.dry_run,
        run_date=date.fromisoformat(args.date) if args.date else None,
    )


if __name__ == "__main__":
    main()
