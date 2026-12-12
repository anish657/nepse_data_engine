"""Durable PostgreSQL copy of the individual floorsheet trades, and recovery of the local SQLite store from it.

SQLite (LocalStore) stays the working database. This module only:
  * pushes trades with trades.pg_synced = 0 to PostgreSQL in batches, marking them ONLY after the commit;
  * mirrors the small set of recovery markers of the `meta` table (after the trades they describe);
  * after a restart, merges back the trades PostgreSQL has and SQLite does not.

Every step is idempotent: a crash anywhere means the step is simply repeated.
PostgreSQL does not hold browser or pagination state beyond the `resume_ckpt:<date>` marker.
"""
from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from datetime import date
from zoneinfo import ZoneInfo

from sqlalchemy import text

log = logging.getLogger("floorsheet")

NPT = ZoneInfo("Asia/Kathmandu")
BATCH_ROWS = 1000       # trades per PostgreSQL transaction
RESTORE_ROWS = 2000     # trades per recovery page (bounded memory)

# Keep identical to db/migrations/001_floorsheet_backup.sql
DDL = (
    """CREATE TABLE IF NOT EXISTS floorsheet_trades (
        trade_date    date         NOT NULL,
        contract_no   varchar(18)  NOT NULL,
        ord           bigint       NOT NULL,
        sn            integer      NOT NULL DEFAULT 0,
        symbol        varchar(20)  NOT NULL,
        buyer         varchar(10)  NOT NULL,
        seller        varchar(10)  NOT NULL,
        qty           bigint       NOT NULL,
        rate_c        bigint       NOT NULL,
        amount_c      bigint       NOT NULL,
        seen_at       timestamptz  NOT NULL,
        seen_since    timestamptz,
        session_type  varchar(16),
        backed_up_at  timestamptz  NOT NULL DEFAULT now(),
        PRIMARY KEY (trade_date, contract_no)
    )""",
    """CREATE TABLE IF NOT EXISTS floorsheet_meta (
        key         text         PRIMARY KEY,
        value       text         NOT NULL,
        trade_date  date,
        updated_at  timestamptz  NOT NULL DEFAULT now()
    )""",
)

TRADE_COLUMNS = ("trade_date", "contract_no", "ord", "sn", "symbol", "buyer", "seller", "qty", "rate_c", "amount_c",
                 "seen_at", "seen_since", "session_type")

# First write wins for the trade itself. A later copy may only ADD information: an unknown session becomes a proven
# one, a missing SN / observation start is filled, an earlier first-seen time is kept.
_TRADE_TAIL = """
    ON CONFLICT (trade_date, contract_no) DO UPDATE SET
        sn           = CASE WHEN floorsheet_trades.sn = 0 THEN EXCLUDED.sn ELSE floorsheet_trades.sn END,
        seen_at      = LEAST(floorsheet_trades.seen_at, EXCLUDED.seen_at),
        seen_since   = COALESCE(floorsheet_trades.seen_since, EXCLUDED.seen_since),
        session_type = CASE WHEN COALESCE(floorsheet_trades.session_type, 'UNCLASSIFIED') = 'UNCLASSIFIED'
                             AND EXCLUDED.session_type IN ('PRE_OPEN', 'CONTINUOUS')
                            THEN EXCLUDED.session_type ELSE floorsheet_trades.session_type END
    WHERE (floorsheet_trades.sn = 0 AND EXCLUDED.sn <> 0)
       OR EXCLUDED.seen_at < floorsheet_trades.seen_at
       OR (floorsheet_trades.seen_since IS NULL AND EXCLUDED.seen_since IS NOT NULL)
       OR (COALESCE(floorsheet_trades.session_type, 'UNCLASSIFIED') = 'UNCLASSIFIED'
           AND EXCLUDED.session_type IN ('PRE_OPEN', 'CONTINUOUS'))
"""

_META_TAIL = """
    ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = CURRENT_TIMESTAMP
"""

_META_PREFIXES = ("preopen_published:", "confirmed:", "final:", "cycle_done:", "resume_ckpt:")

# Merge of a PostgreSQL row into SQLite. PostgreSQL saw the trade first in the normal restart case, so its
# classification wins unless it is unknown.
_MERGE = """
    INSERT INTO trades (trade_date, contract_no, ord, sn, symbol, buyer, seller, qty, rate_c, amount_c,
                        seen_at, seen_since, session_type, bucket15, bucket60, daily_synced, pg_synced)
    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,'','',?,1)
    ON CONFLICT (trade_date, contract_no) DO UPDATE SET
        session_type = CASE WHEN excluded.session_type IN ('PRE_OPEN', 'CONTINUOUS')
                             AND (COALESCE(trades.session_type, 'UNCLASSIFIED') = 'UNCLASSIFIED'
                                  OR excluded.seen_at <= trades.seen_at)
                            THEN excluded.session_type ELSE trades.session_type END,
        seen_since   = CASE WHEN excluded.seen_at <= trades.seen_at
                            THEN COALESCE(excluded.seen_since, trades.seen_since) ELSE trades.seen_since END,
        seen_at      = MIN(trades.seen_at, excluded.seen_at),
        pg_synced    = CASE WHEN excluded.session_type IN ('PRE_OPEN', 'CONTINUOUS')
                              OR COALESCE(trades.session_type, 'UNCLASSIFIED') = 'UNCLASSIFIED' AND
                                 COALESCE(excluded.session_type, 'UNCLASSIFIED') = 'UNCLASSIFIED'
                              OR trades.session_type IS excluded.session_type
                            THEN 1 ELSE 0 END
"""


class PgBackup:
    """The PostgreSQL side. `bulk_upsert` is PgSink._bulk_upsert: one call = one committed transaction."""

    def __init__(self, session_factory, bulk_upsert):
        self._session = session_factory
        self._bulk = bulk_upsert
        self._ready = False

    def ensure(self) -> None:
        """Create the two tables when missing. Raises while PostgreSQL is unavailable (retried by the caller)."""
        if self._ready:
            return
        try:
            with self._session() as db:
                for statement in DDL:
                    db.execute(text(statement))
                db.commit()
        except Exception:
            with self._session() as db:      # no DDL right: the migration must already have been applied
                db.execute(text("SELECT 1 FROM floorsheet_trades LIMIT 1"))
                db.execute(text("SELECT 1 FROM floorsheet_meta LIMIT 1"))
        self._ready = True

    def save_trades(self, rows: list[dict]) -> None:
        self._bulk("floorsheet_trades", TRADE_COLUMNS, _TRADE_TAIL, rows)

    def save_meta(self, rows: list[dict]) -> None:
        self._bulk("floorsheet_meta", ("key", "value", "trade_date"), _META_TAIL, rows)

    def counts(self, since: date) -> dict[str, int]:
        with self._session() as db:
            result = db.execute(text("SELECT trade_date, COUNT(*) FROM floorsheet_trades "
                                     "WHERE trade_date >= :since GROUP BY trade_date"), {"since": since})
            return {d.isoformat(): n for d, n in result}

    def page(self, day: str, after: str, limit: int) -> list[tuple]:
        """Trades of one day after contract `after` (keyset pagination), in TRADE_COLUMNS order."""
        with self._session() as db:
            return [tuple(r) for r in db.execute(text(
                f"SELECT {', '.join(TRADE_COLUMNS)} FROM floorsheet_trades "
                "WHERE trade_date = :day AND contract_no > :after ORDER BY contract_no LIMIT :limit"),
                {"day": date.fromisoformat(day), "after": after, "limit": limit})]

    def load_meta(self, since: date) -> dict[str, str]:
        with self._session() as db:
            return {k: v for k, v in db.execute(text(
                "SELECT key, value FROM floorsheet_meta WHERE trade_date IS NULL OR trade_date >= :since"),
                {"since": since})}

    def recorded_trade_counts(self, day: date) -> dict[str, int]:
        """trade_count already published per symbol: a partly rebuilt cache must never publish fewer."""
        with self._session() as db:
            return {s: n for s, n in db.execute(text(
                "SELECT stock_symbol, trade_count FROM symbol_daily_prices WHERE trade_date = :day"), {"day": day})}


# --------------------------------------------------------------------------- #
# SQLite <-> PostgreSQL
# --------------------------------------------------------------------------- #
def pending_count(store) -> int:
    return store.con.execute("SELECT COUNT(*) FROM trades WHERE pg_synced = 0").fetchone()[0]


def push_trades(store, backup: PgBackup, budget_seconds: float | None = None) -> int:
    """Send pending trades, oldest contract first (so what PostgreSQL holds has no hole below its newest trade).
    Returns how many are still pending (> 0 only when the time budget ran out). Raises on a PostgreSQL error."""
    deadline = None if budget_seconds is None else time.monotonic() + budget_seconds
    sent = 0
    while True:
        batch = store.con.execute(
            f"SELECT {', '.join(TRADE_COLUMNS)} FROM trades WHERE pg_synced = 0 ORDER BY trade_date, ord LIMIT ?",
            (BATCH_ROWS,)).fetchall()
        if not batch:
            break
        backup.save_trades([dict(zip(TRADE_COLUMNS, row)) for row in batch])     # commits, or raises
        with store.con:                                     # only now is this batch durably synchronized
            store.con.executemany("UPDATE trades SET pg_synced = 1 WHERE trade_date = ? AND contract_no = ?",
                                  [(row[0], row[1]) for row in batch])
        sent += len(batch)
        if deadline is not None and time.monotonic() >= deadline:
            break
    if sent:
        log.info("PostgreSQL trade backup: %d trade(s) committed", sent)
    return pending_count(store)


def push_meta(store, backup: PgBackup, sent: dict[str, str]) -> None:
    """Mirror the recovery markers that changed. Call only when no trade is pending."""
    where = " OR ".join(["key = 'last_ok_at'", *(f"key LIKE '{p}%'" for p in _META_PREFIXES)])
    changed = []
    for key, value in store.con.execute(f"SELECT key, value FROM meta WHERE {where}").fetchall():
        if sent.get(key) != value:
            day = key.partition(":")[2]
            changed.append({"key": key, "value": value, "trade_date": day or None})
    if changed:
        backup.save_meta(changed)
        sent.update({r["key"]: r["value"] for r in changed})


@dataclass
class RestoreResult:
    restored: dict[str, int] = field(default_factory=dict)     # trade_date -> trades that were missing locally
    incomplete: list[str] = field(default_factory=list)        # restored days with no "cycle finished" marker


def _local_iso(value):
    return None if value is None else value.astimezone(NPT).isoformat()


def restore(store, backup: PgBackup, since: date) -> RestoreResult:
    """Merge into SQLite what PostgreSQL holds and SQLite does not, for dates >= since. Raises on a PostgreSQL error;
    pages already merged stay (the next call finishes the job)."""
    result = RestoreResult()
    remote = backup.counts(since)
    meta = backup.load_meta(since)
    local = {d: (n, synced) for d, n, synced in store.con.execute(
        "SELECT trade_date, COUNT(*), SUM(pg_synced) FROM trades WHERE trade_date >= ? GROUP BY trade_date",
        (since.isoformat(),))}

    # PostgreSQL holds FEWER rows than SQLite believes it sent (other database, manual delete): send them again.
    for day, (_, synced) in local.items():
        if remote.get(day, 0) < synced:
            log.warning("PostgreSQL has %d trade(s) for %s but %d were marked as backed up: re-sending that day",
                        remote.get(day, 0), day, synced)
            with store.con:
                store.con.execute("UPDATE trades SET pg_synced = 0 WHERE trade_date = ?", (day,))
            local[day] = (local[day][0], 0)

    for day in sorted(remote):
        before, synced = local.get(day, (0, 0))
        if remote[day] == synced:
            continue                                            # nothing PostgreSQL has is missing here
        # A finished cycle means the daily rows were already published; otherwise recompute them.
        published = 1 if f"cycle_done:{day}" in meta else 0
        after = ""
        while True:
            rows = backup.page(day, after, RESTORE_ROWS)
            if not rows:
                break
            values = []
            for r in rows:
                v = dict(zip(TRADE_COLUMNS, r))
                v["trade_date"] = day
                v["seen_at"], v["seen_since"] = _local_iso(v["seen_at"]), _local_iso(v["seen_since"])
                values.append((*(v[c] for c in TRADE_COLUMNS), published))
            with store.con:
                store.con.executemany(_MERGE, values)
            after = rows[-1][1]
        added = store.con.execute("SELECT COUNT(*) FROM trades WHERE trade_date = ?", (day,)).fetchone()[0] - before
        if added:
            result.restored[day] = added

    _restore_meta(store, meta)
    result.incomplete = [d for d in result.restored if f"cycle_done:{d}" not in meta]
    return result


def _restore_meta(store, meta: dict[str, str]) -> None:
    """Add the markers SQLite lost; never override a local one. `confirmed:<date>` is restored only for a finished
    cycle: a mid-session verdict says nothing about the trades after the restart, so it must be verified again."""
    with store.con:
        for key, value in meta.items():
            if key == "last_ok_at":
                store.con.execute("INSERT INTO meta VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = "
                                  "MAX(meta.value, excluded.value)", (key, value))
                continue
            if key.startswith("confirmed:") and f"cycle_done:{key.partition(':')[2]}" not in meta:
                continue
            if key.startswith(_META_PREFIXES):
                store.con.execute("INSERT OR IGNORE INTO meta VALUES (?, ?)", (key, value))
