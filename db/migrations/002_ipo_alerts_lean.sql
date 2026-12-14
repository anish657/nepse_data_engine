-- 002: lean IPO alerts. OPTIONAL and idempotent - the collector applies the same cleanup itself on every run.
-- No column is added, removed or renamed (the Telegram bot's queries keep working); article_text and thumbnail_url
-- simply stay NULL from now on. ai_status values: 'processed' | 'pending' (retry later) | 'error' (gave up).
UPDATE ipo_alerts SET article_text = NULL, thumbnail_url = NULL
 WHERE article_text IS NOT NULL OR thumbnail_url IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_ipo_alerts_pending ON ipo_alerts (created_at DESC) WHERE ai_status = 'pending';

-- Run-slot bookkeeping written by render_app.py: keep one week.
DELETE FROM ipo_collection_runs WHERE slot_start < NOW() - INTERVAL '7 days';
