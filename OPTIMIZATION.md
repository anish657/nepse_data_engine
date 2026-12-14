# Running on GitHub Actions (Render removed)

## Workflows
| File | When (Nepal time) | What |
|---|---|---|
| `floorsheet.yml` | 10:45, Sun-Fri | `scripts/main.py`: floorsheet scraper + homepage monitor (market overview every minute) on ONE runner |
| `ipo.yml` | hourly 07:00-15:00, Sun-Fri | IPO collector, no browser, ~1 billed minute per run |

Secrets: both read the `ENV_FILE` secret (your `.env` content: DATABASE_URL, FREELLM_*). Run them first with "Run workflow".

## Billing math (the important part)
A job is billed for every minute it is alive, including waiting. The market session alone is 10:52-15:05 = ~253 minutes.
* Full session every trading day: ~250 x 22 = ~5,500 min/month. **This does not fit in 3,000.**
* IPO hourly: 9 runs x ~1 min x 26 days = ~235 min/month.
* Left for the market job: ~2,750 min = ~125 min per trading day.

So `floorsheet.yml` is capped by the repo variable `MARKET_MAX_MINUTES` (default **120**): both workers stop gracefully after 120 minutes (about 10:45-12:45), data stays in PostgreSQL. Raise it to 253 to cover the whole session, or `0` for no cap - only if the repo is **public** (standard runners are free and unlimited there) or you have more minutes. Private-repo free plans normally include 2,000 minutes, not 3,000: check Settings > Billing.
Billing is by runner time, not by work, so running only the monitor costs the same as running both. The only levers are the cap, fewer days, or a public repo.

## Notes
* GitHub cron can start 5-30 min late; the engine catches up from the floorsheet and from its PostgreSQL backup.
* Chrome tuning switches are off on GitHub (`NEPSE_CHROME_LEAN=0`); the runner has plenty of RAM.
* `IPO_STRICT_DATE=1` (in ENV_FILE) rejects IPO articles whose opening date cannot be verified.
* Removed with Render: `render.yaml`, `Dockerfile`, `render_app.py`, FastAPI/uvicorn/APScheduler.
