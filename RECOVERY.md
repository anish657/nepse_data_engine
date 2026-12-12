# Floorsheet restart safety (Render Free)

## Architecture
SQLite (`LocalStore`) is still the working database. PostgreSQL holds a durable copy.

1. A scrape inserts trades into SQLite (`pg_synced = 0`).
2. Pending trades go to `floorsheet_trades` in batches of 1000, lowest contract number first, one transaction each,
   `INSERT ... ON CONFLICT (trade_date, contract_no)`. Only after the commit is the batch set to `pg_synced = 1`.
3. Recovery markers (`preopen_published`, `final`, `cycle_done`, `confirmed`, `resume_ckpt`, `last_ok_at`) are
   copied to `floorsheet_meta`, only when no trade is pending.
4. `market_snapshot` / `symbol_daily_prices` are updated by the same aggregation code as before.

Retries: every scrape cycle; every 5 minutes between sessions while something is pending; at process start if a local
database survived; and once more (10 s budget) on shutdown.

## Recovery order
1. Open SQLite (existing quick_check, quarantine, salvage and snapshot restore), add `pg_synced` if missing.
2. For the last 3 days (the local retention), compare row counts per day. Only days where PostgreSQL has trades that
   SQLite lacks are read, 2000 rows at a time. Markers SQLite lost are restored.
3. Restored rows of an unfinished day are re-aggregated. If today was restored, the whole floorsheet is read once
   (after 3 failed attempts it returns to incremental scraping; the close-of-day check still runs).
4. If PostgreSQL cannot be read, `RECOVERY INCOMPLETE` is logged, scraping continues, recovery is retried every cycle.
5. A past day that never finished logs `COMPLETENESS UNKNOWN`; its mid-session `confirmed` marker is not restored.

Safety guard: a symbol with fewer local trades than `symbol_daily_prices.trade_count` is not overwritten.

## Environment variables (Render)
| Variable | Value |
|---|---|
| `DATABASE_URL` | your PostgreSQL URL (required, secret) |
| `PGCONNECT_TIMEOUT` | `10` (new; in render.yaml, the scraper also defaults to it) |
| `TZ` | `Asia/Kathmandu` |
| `PYTHONUNBUFFERED` | `1` |
| `FLOORSHEET_ARGS` | `--mode persistent` |
| `MONITOR_ARGS` | `--browser chrome` |
| `FREELLM_API_KEY`, `FREELLM_BASE_URL`, `FREELLM_MODEL` | unchanged |

## Deployment
1. Check the database is not a Render **Free** Postgres (it expires 30 days after creation and has no backups).
2. Optional: `psql "$DATABASE_URL" -f db/migrations/001_floorsheet_backup.sql` (the engine also creates the tables).
   Run it first if the database user cannot create tables. On Supabase, review Row Level Security for new tables.
3. Deploy outside 10:30-15:05 NPT. The deploy replaces the old container, so trades that exist only in its SQLite
   are not carried over.
4. In the logs look for `PostgreSQL trade backup: N trade(s) committed` and `EVENT=BACKUP_RESTORE_COMPLETED`.
5. Check: `SELECT trade_date, count(*) FROM floorsheet_trades GROUP BY 1 ORDER BY 1 DESC;`
6. After a later manual restart, the count must not drop and no duplicates can exist (primary key).

## Changed files
| File | Why |
|---|---|
| `scripts/floorsheet_backup.py` (new) | PostgreSQL tables, batch push, restore |
| `scripts/floorsheet_scrapper.py` | `pg_synced` column, purge protection, backup/recovery calls, retry, reconciliation walk, partial-total guard, cycle is done only when trades are backed up |
| `db/migrations/001_floorsheet_backup.sql` (new) | additive, repeatable migration |
| `tests/floorsheet/test_backup_recovery.py` (new) | restart / recovery tests |
| `render.yaml`, `.env.example` | `PGCONNECT_TIMEOUT` |
| `Dockerfile` | `exec uvicorn`, so SIGTERM reaches the app for the last backup |

## Test results
* New tests: 20 passed (real SQLite and PostgreSQL 16; simulated NEPSE site and clock).
* Synthetic 100,000 trades: push 3.2 s, full restore 3.4 s, no-loss check 0.03 s, 18.7 MB in PostgreSQL.
* Old `tests/floorsheet/scrappinttest.py`: 6 passed, 22 failed, identically before and after. It was already out of
  date with the code (for example it still expects candle tables).

Run: `TEST_DATABASE_URL=postgresql://... pytest tests/floorsheet/test_backup_recovery.py` (WIPES that database).

## Known limitations
* Trades in SQLite but not yet committed to PostgreSQL are lost if the instance disappears (normally seconds, longer
  during a database outage). Today's can be re-read while the floorsheet still lists them; past days' cannot.
* Only the last 3 days are restored into SQLite. Older trades stay in PostgreSQL.
* `scan_log`, browser and page state are not backed up. `seen_at` is when a trade was first seen, not executed.
* Nothing prunes `floorsheet_trades`. At 100,000 trades a day it grows roughly 400 MB a month (from the synthetic
  figure); watch your storage quota.
* A process that is spun down cannot scrape or retry. Uptime pings reduce spin-down; they do not preserve files.
* Not tested against the live NEPSE site, Chrome, or an actual Render deployment.
