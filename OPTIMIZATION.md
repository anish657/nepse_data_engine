# Render Free optimization notes

## What changed and why
| Area | Change | Why |
|---|---|---|
| IPO collector | `run_collection(delay, ai_limit, skip_ai, dry_run, run_date)` restored; `enrich_pending()` added; regex-first, AI optional and budgeted; pending alerts retried (article re-downloaded, nothing stored); process-wide run lock | `render_app.py` passed `ai_limit`, which the working-tree collector rejected (TypeError every run) |
| IPO storage | no article text/HTML/thumbnail/prompt/response; legacy values scrubbed; 3-day retention kept; `debug_listing.html` dump removed | storage |
| DB pools | defaults 1 / 0 / 15 / 900 (env overrides still work) | 3 processes x 1 connection |
| Chromium | shared `common/chrome_flags.py` switches (kill switch `NEPSE_CHROME_LEAN=0`); monitor no longer buffers the Chrome network log; images blocked in monitor | RSS, chromedriver memory growth |
| Monitor | `--browser-mode per-cycle` (Render default) closes Chromium after each minute's capture | page is reloaded every cycle anyway; avoids an idle browser next to the floorsheet one |
| Diagnostics | monitor keeps 10 small JSON bundles (HTML/PNG only with `NEPSE_DIAG_FULL=1`); floorsheet debug dumps off unless `NEPSE_DEBUG_ARTIFACTS=1`, max 10 files | disk |
| Supervisor | `SUPERVISOR_RESTART_WORKERS=1`: a crashed worker restarts alone with backoff 10s..300s | before, a dead monitor stayed dead while floorsheet ran |
| render_app | leftover browser/worker sweep (Render only), shutdown wait = grace+8s, single-thread IPO scheduler, in-process overlap lock, survives a failed first start, 7-day cleanup of `ipo_collection_runs`, memory log every 10 min + `/status` | orphans, overlap, visibility |
| Dependencies | `requirements.txt` = production only; `requirements-dev.txt`, `requirements-analytics.txt` | removed pandas, numpy, scipy, networkx, openpyxl, matplotlib, jinja2, reportlab, pypdf, nbconvert, ipykernel, snowflake, webdriver-manager, tenacity, httpx, lxml, psycopg v3, uvicorn[standard] (none imported by production paths) |

## Not done, deliberately
* **Browser sharing**: the monitor and floorsheet are separate processes on different sites; floorsheet keeps a warm paginated page. Sharing one Chromium would couple them. Per-cycle mode is the safe alternative.
* Floorsheet walk/validator and candle logic untouched. Full-day walks (late start, post-close verification) still hold all rows in memory; that is the largest remaining peak.
* The `engines/` package is empty stubs and was left alone. `signal_calculator` is not part of the Render service.

## Deploy
1. Push; Render rebuilds from `Dockerfile`. Env vars come from `render.yaml`; set `DATABASE_URL`, `FREELLM_API_KEY` in the dashboard.
2. Optional: run `db/migrations/002_ipo_alerts_lean.sql` (the collector does the same cleanup itself).
3. Watch logs for `memory total=...` lines and `/status`.
4. Roll back levers: `MONITOR_BROWSER_MODE=persistent`, `NEPSE_CHROME_LEAN=0`.

## Tests
`TEST_DATABASE_URL=postgresql://... pytest tests/ipo tests/render tests/supervisor tests/browser tests/floorsheet/test_backup_recovery.py` (use a throw-away DB).
