"""Memory-lean Chromium switches shared by the floorsheet scraper and the homepage monitor.

Every switch here only removes background work (sync, extensions, component updates, crash reporter, translate,
extra renderer processes, disk caches) - none of them changes how the NEPSE pages render or what the scrapers read.
Set NEPSE_CHROME_LEAN=0 to fall back to the previous, unmodified switch set without redeploying code.
"""
from __future__ import annotations

import os

LEAN_CHROME_ARGS = (
    "--disable-extensions",
    "--disable-background-networking",
    "--disable-sync",
    "--disable-default-apps",
    "--disable-component-update",
    "--disable-breakpad",                       # no crashpad_handler helper process
    "--metrics-recording-only",
    "--no-first-run",
    "--mute-audio",
    "--disable-features=Translate,MediaRouter,OptimizationHints,BackForwardCache,"
    "IsolateOrigins,site-per-process",          # fewer renderer processes for one SPA tab
    "--renderer-process-limit=1",
    "--disk-cache-size=1",
    "--media-cache-size=1",
    "--blink-settings=imagesEnabled=false",
)


def lean_enabled() -> bool:
    return os.environ.get("NEPSE_CHROME_LEAN", "1").strip().lower() not in ("0", "false", "no", "off")


def apply_lean_args(options) -> None:
    """Add the lean switches to a selenium ChromeOptions object (no-op when NEPSE_CHROME_LEAN=0)."""
    if lean_enabled():
        for arg in LEAN_CHROME_ARGS:
            options.add_argument(arg)
