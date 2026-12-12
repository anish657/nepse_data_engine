"""
IPO alert collector for a Telegram bot (ShareSansar -> PostgreSQL).

Keeps ONLY articles that are all of:
  1. headline like "IPO for General Public: <Company> To Issue N Units IPO Shares from Today"
     (IPO + "General Public" + "from/opens today"; closing/allotment/result news is ignored)
  2. published today (Nepal time)
  3. the issue (opening) date written inside the article equals today's date
     (Nepali BS dates such as "18th Mangsir, 2083" are converted to AD and compared)

Each qualifying article is stored once (unique URL) and deleted after 3 days.
Safe to run 8 times a day (every 3 hours): already-stored articles are skipped
before any download or AI call.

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
import re
import sys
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
    ON ipo_alerts (telegram_sent)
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
  "face_value": null,
  "opening_date": null,
  "closing_date": null,
  "extended_closing_date": null,
  "issue_purpose": null
}

Rules:
- Never invent or infer facts. Use null when the article does not state it.
- total_issue_units = the number of units being offered to the GENERAL PUBLIC in
  this opening (the figure the headline/lead announces). Digits only.
- price_per_unit = the issue/offer price per unit, only if explicitly stated as
  the issue or offer price. face_value = the face/par value per unit. Do not
  confuse the two; if only face value is given, price_per_unit is null.
- opening_date, closing_date, extended_closing_date: copy the date text exactly
  as written in the article (e.g. "18th Mangsir, 2083"). Do not convert.
- issue_type: e.g. "IPO".
- Do NOT extract issue manager, eligible applicants, application platform,
  total issue amount, or minimum/maximum application units.
"""

# --------------------------------------------------------------------------
# Headline filter
# --------------------------------------------------------------------------

_RE_IPO = re.compile(r"\bIPO\b", re.I)
_RE_GENERAL = re.compile(r"general\s+public", re.I)
_RE_OPENS_TODAY = re.compile(r"\b(?:from|opens?|opening|open)\s+today\b", re.I)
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
    def __init__(self, today: date, delay: float = 1.5, dry_run: bool = False):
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
        if result.rowcount:
            log.info("Deleted %s expired alert(s) (older than %s days).", result.rowcount, KEEP_DAYS)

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
                    (article_url, headline, published_date, issue_date_ad, date_check,
                     thumbnail_url, company_name, total_issue_units,
                     opening_date_original, closing_date_original, extended_closing_date,
                     article_text, expires_at)
                VALUES
                    (:article_url, :headline, :published_date, :issue_date_ad, :date_check,
                     :thumbnail_url, :company_name, :total_issue_units,
                     :opening_original, :closing_original, :extended_closing,
                     :article_text, NOW() + make_interval(days => :keep_days))
                ON CONFLICT DO NOTHING
                RETURNING id
            """), {**row, "keep_days": KEEP_DAYS})
            return result.first() is not None

    # ---- scraping ---------------------------------------------------------

    def get(self, url: str) -> BeautifulSoup:
        response = self.session.get(url, timeout=40)
        response.raise_for_status()
        time.sleep(self.delay)
        return BeautifulSoup(response.text, "html.parser")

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
            image = card.select_one("img")
            src = (image.get("src") or image.get("data-src")) if image else None
            records.append({
                "title": title,
                "article_url": article_url,
                "published_date": parse_listing_date(m.group(0) if m else None, article_url),
                "thumbnail_url": urljoin(BASE_URL, src) if src else None,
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
        info = {"opening": issue.original if issue else None, "issue_date_ad": None}

        if issue is None:
            info["date_check"] = "published_today_no_date_in_text"
            return True, "no issue date in text; relying on published-today + 'from today'", info

        if issue.ad_date is None:
            if issue.calendar == "BS" and nepali_datetime is None:
                info["date_check"] = "bs_unverified_install_nepali_datetime"
                log.warning("nepali-datetime not installed; cannot verify BS date %r. "
                            "Run: pip install nepali-datetime", issue.original)
                return True, "BS date not verifiable (library missing)", info
            return False, f"issue date {issue.original!r} is not a valid calendar date", {}

        info["issue_date_ad"] = issue.ad_date
        if issue.ad_date != self.today:
            return False, (f"issue date {issue.original!r} = {issue.ad_date}, "
                           f"today is {self.today}"), {}

        info["date_check"] = f"{issue.calendar.lower()}_match"
        # closing / extended dates (text only, for the alert message)
        info["closing"] = (date_after(body, r"clos(?:e|es|ing)\s+on", dates) or
                           date_after(body, r"scheduled\s+to\s+close", dates))
        info["extended"] = date_after(body, r"extend\w*[^.]{0,60}?\b(?:to|until|till)\b", dates)
        return True, "issue date matches today", info

    # ---- main steps -------------------------------------------------------

    def collect(self) -> int:
        log.info("Today (Nepal) = %s", self.today)
        soup = self.get(CATEGORY_URL)  # page 1 holds everything published today
        records = self.parse_listing(soup)
        if not records:
            log.warning("No articles parsed from listing page.")
            Path("debug_listing.html").write_text(str(soup), encoding="utf-8")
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
                continue
            log.info("MATCH: %s | %s", title, reason)

            closing = info.get("closing")
            extended = info.get("extended")
            row = {
                "article_url": rec["article_url"],
                "headline": title,
                "published_date": self.today,
                "issue_date_ad": info.get("issue_date_ad"),
                "date_check": info.get("date_check"),
                "thumbnail_url": rec.get("thumbnail_url"),
                "company_name": company_from_headline(title),
                "total_issue_units": units_from_headline(title),
                "opening_original": info.get("opening"),
                "closing_original": closing.original if closing else None,
                "extended_closing": extended.original if extended else None,
                "article_text": body,
            }
            if self.dry_run:
                print(json.dumps({k: str(v) for k, v in row.items() if k != "article_text"},
                                 indent=2, ensure_ascii=False))
                inserted += 1
            elif self.insert_alert(row):
                inserted += 1
                log.info("Stored alert: %s", title)
            else:
                log.info("Already stored (duplicate): %s", title)
        return inserted

    # ---- AI enrichment (best effort) -------------------------------------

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

    def enrich_pending(self, limit: int = 20) -> None:
        if not LLM_API_KEY:
            log.warning("FREELLM_API_KEY not set; skipping AI enrichment.")
            return
        with engine.connect() as conn:
            rows = conn.execute(text("""
                SELECT id, headline, article_url, article_text
                FROM ipo_alerts
                WHERE ai_status IN ('pending', 'error')
                  AND article_text IS NOT NULL AND article_text <> ''
                  AND expires_at > NOW()
                ORDER BY created_at DESC
                LIMIT :limit
            """), {"limit": limit}).all()
        log.info("Alerts waiting for AI details: %s", len(rows))

        for alert_id, headline, url, body in rows:
            try:
                user_content = (f"Headline: {headline}\nSource URL: {url}\n\n"
                                f"Article text:\n{body[:12000]}")
                data = parse_json_response(self.call_llm([
                    {"role": "system", "content": SYSTEM_PROMPT},
                    {"role": "user", "content": user_content},
                ]))
                with engine.begin() as conn:
                    conn.execute(text("""
                        UPDATE ipo_alerts SET
                            company_name = COALESCE(company_name, :company_name),
                            company_symbol = :company_symbol,
                            issue_type = :issue_type,
                            total_issue_units = COALESCE(total_issue_units, :units),
                            price_per_unit = :price,
                            face_value = :face_value,
                            opening_date_original = COALESCE(opening_date_original, :opening),
                            closing_date_original = COALESCE(closing_date_original, :closing),
                            extended_closing_date = COALESCE(extended_closing_date, :extended),
                            issue_purpose = :purpose,
                            ai_model = :model,
                            ai_processed_at = NOW(),
                            ai_status = 'processed',
                            ai_error = NULL
                        WHERE id = :id
                    """), {
                        "company_name": as_text(data.get("company_name")),
                        "company_symbol": as_text(data.get("company_symbol")),
                        "issue_type": as_text(data.get("issue_type")),
                        "units": safe_integer(data.get("total_issue_units")),
                        "price": safe_decimal(data.get("price_per_unit")),
                        "face_value": safe_decimal(data.get("face_value")),
                        "opening": as_text(data.get("opening_date")),
                        "closing": as_text(data.get("closing_date")),
                        "extended": as_text(data.get("extended_closing_date")),
                        "purpose": as_text(data.get("issue_purpose")),
                        "model": self.model,
                        "id": alert_id,
                    })
                log.info("AI details saved: %s", headline)
                time.sleep(0.5)
            except Exception as exc:
                log.exception("AI enrichment failed for %s: %s", url, exc)
                try:
                    with engine.begin() as conn:
                        conn.execute(text(
                            "UPDATE ipo_alerts SET ai_status='error', ai_error=:e WHERE id=:id"),
                            {"e": str(exc)[:2000], "id": alert_id})
                except Exception:
                    log.exception("Could not record AI error for id=%s", alert_id)


def run_collection(
    *, delay: float = 1.5, ai_limit: int = 20, skip_ai: bool = False,
    dry_run: bool = False, run_date: date | None = None,
) -> int:
    """Run one collection pass; shared by CLI and the Render web scheduler."""
    today = run_date or datetime.now(NPT).date()
    if nepali_datetime is None:
        log.warning("nepali-datetime is not installed; BS issue dates can't be verified. pip install nepali-datetime")
    if not dry_run and not check_database_connection():
        raise RuntimeError("Cannot connect to the database. Check DATABASE_URL.")
    try:
        collector = IpoAlertCollector(today=today, delay=delay, dry_run=dry_run)
        if not dry_run:
            collector.purge_expired()
        new_count = collector.collect()
        log.info("New alerts this run: %s", new_count)
        if not dry_run and not skip_ai:
            collector.enrich_pending(limit=ai_limit)
        return new_count
    finally:
        if not dry_run:
            close_database_connection()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="IPO alert collector (general-public openings, today only)")
    parser.add_argument("--delay", type=float, default=1.5)
    parser.add_argument("--ai-limit", type=int, default=20)
    parser.add_argument("--skip-ai", action="store_true", help="Do not call the LLM")
    parser.add_argument("--dry-run", action="store_true", help="Print matches; no database writes, no AI")
    parser.add_argument("--date", default=None, help="Pretend today is YYYY-MM-DD (for testing with a past day)")
    args = parser.parse_args(argv)
    run_collection(
        delay=args.delay, ai_limit=args.ai_limit, skip_ai=args.skip_ai,
        dry_run=args.dry_run,
        run_date=date.fromisoformat(args.date) if args.date else None,
    )

if __name__ == "__main__":
    main()