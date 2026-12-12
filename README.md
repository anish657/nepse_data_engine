# NEPSE Data Engine — Render Free deployment

This deployment uses **one Render Free web service**. The existing FastAPI
service supervises the NEPSE processes and runs the ShareSansar IPO collector
through an in-process APScheduler job. No Render Cron Job is defined.

## What runs in the web service

- FastAPI endpoints: `/`, `/healthz`, and `/status`.
- Persistent floorsheet scraper and homepage monitor.
- Technical signal calculator.
- ShareSansar IPO news collector, every 30 minutes from **06:00 to 18:00
  Nepal time (NPT)**.

The IPO collector retains its existing headline and issue-date filters,
PostgreSQL `ipo_alerts` storage, duplicate checks, three-day retention, and AI
enrichment logic. The CLI remains available for local manual runs.

## Deploy

1. Push this project to the Git branch connected to Render.
2. Create or update the Render Blueprint using `render.yaml`.
3. Set `DATABASE_URL` and `FREELLM_API_KEY` on the `nepse-data-engine` web
   service. The same PostgreSQL database used by the other NEPSE processes is
   used for IPO alerts and scheduler run records.
4. Deploy the web service.
5. Open `https://YOUR-SERVICE.onrender.com/status` and check that the API,
   scraper supervisor, signal calculator, and IPO scheduler are running.
6. Check the service logs for `IPO scheduler started` and the collector's run
   messages. IPO records are stored in PostgreSQL table `ipo_alerts`.

## IPO schedule and recovery

- Timezone: `Asia/Kathmandu`.
- Scheduled at minute `00` and `30`, from 06:00 through 18:00 NPT.
- If the web service starts during that window, it checks and runs the current
  half-hour slot if it has not already completed.
- PostgreSQL table `ipo_collection_runs` records slot status, preventing
  duplicate successful runs and allowing failed/stale slots to be retried.
- `/status` reports the scheduler state and most recent in-memory run details.

## UptimeRobot

Create an HTTP(s) monitor for:

`https://YOUR-SERVICE.onrender.com/healthz`

A five-minute monitoring interval can help keep a free web service from
spinning down due to inactivity. UptimeRobot does not run the IPO collector;
the in-process scheduler does that.

## Render Free limitation

Render Free services can restart, sleep, or be unavailable. Therefore, an
in-process schedule is best-effort, not guaranteed delivery. Startup recovery
checks the current half-hour slot when the service wakes during 06:00–18:00
NPT; it does not replay every missed slot. A ping monitor can reduce idle
spin-down risk but cannot guarantee that the service is always available.

## Required environment variables

- `DATABASE_URL` — PostgreSQL connection string.
- `FREELLM_API_KEY` — required for AI enrichment; without it, the collector's
  AI enrichment may fail, while its scraping and database-storage logic remain
  separate steps.
- `FREELLM_BASE_URL` and `FREELLM_MODEL` are declared in `render.yaml`.

## Local collector run

Install `requirements.txt`, configure `.env`, then run:

```bash
python scripts/sharesansar_ipo_news_collector.py --dry-run
python scripts/sharesansar_ipo_news_collector.py
```

The collector CLI supports `--dry-run`, `--date`, `--skip-ai`, `--delay`, and
`--ai-limit`.
