"""Tiny process / memory helpers built on /proc (Linux only; every function degrades to an empty result elsewhere).

No third-party dependency: used by render_app.py for the periodic memory log, the /status endpoint and the
"no orphaned browsers" sweep.
"""
from __future__ import annotations

import os
import signal
from pathlib import Path

PROC = Path("/proc")

# (role name, substring that must appear in the command line / process name), first match wins
_ROLES = (
    ("supervisor", "scripts/main.py"),
    ("floorsheet_worker", "floorsheet_scrapper.py"),
    ("homepage_monitor", "nepse_homepage_monitor.py"),
    ("chromedriver", "chromedriver"),
    ("chromium", "chrom"),            # chromium / chrome / chrome_crashpad_handler
)
_LEFTOVER_MARKERS = ("chromedriver", "chromium", "chrome", "floorsheet_scrapper.py", "nepse_homepage_monitor.py")


def available() -> bool:
    return PROC.is_dir() and (PROC / "self" / "status").exists()


def _read(path: Path) -> str:
    try:
        return path.read_text(errors="replace")
    except OSError:
        return ""


def _process(pid: int) -> dict | None:
    status = _read(PROC / str(pid) / "status")
    if not status:
        return None
    info = {"pid": pid, "ppid": 0, "rss_kb": 0, "name": ""}
    for line in status.splitlines():
        if line.startswith("Name:"):
            info["name"] = line.split(":", 1)[1].strip()
        elif line.startswith("PPid:"):
            info["ppid"] = int(line.split()[1])
        elif line.startswith("VmRSS:"):
            info["rss_kb"] = int(line.split()[1])
    cmd = _read(PROC / str(pid) / "cmdline").replace("\0", " ").strip()
    info["cmd"] = cmd or info["name"]
    return info


def all_processes() -> dict[int, dict]:
    if not available():
        return {}
    out = {}
    for entry in PROC.iterdir():
        if entry.name.isdigit():
            p = _process(int(entry.name))
            if p:
                out[p["pid"]] = p
    return out


def role_of(proc: dict) -> str:
    hay = f"{proc['cmd']} {proc['name']}".lower()
    for role, marker in _ROLES:
        if marker in hay:
            return role
    return "other"


def memory_report(root_pid: int | None = None) -> dict:
    """RSS (MB) and process count per role for `root_pid` (default: this process) and all its descendants.
    Browser processes that are NOT below the root are counted as 'orphan_browser_processes'."""
    procs = all_processes()
    root = root_pid or os.getpid()
    if root not in procs:
        return {}
    children: dict[int, list[int]] = {}
    for p in procs.values():
        children.setdefault(p["ppid"], []).append(p["pid"])
    tree, stack = set(), [root]
    while stack:
        pid = stack.pop()
        if pid in tree:
            continue
        tree.add(pid)
        stack.extend(children.get(pid, []))

    roles: dict[str, dict] = {}
    for pid in tree:
        p = procs[pid]
        role = "web_app" if pid == root else role_of(p)
        r = roles.setdefault(role, {"processes": 0, "rss_mb": 0.0})
        r["processes"] += 1
        r["rss_mb"] += p["rss_kb"] / 1024
    for r in roles.values():
        r["rss_mb"] = round(r["rss_mb"], 1)
    orphans = [p for pid, p in procs.items()
               if pid not in tree and role_of(p) in ("chromedriver", "chromium")]
    return {
        "roles": roles,
        "child_processes": len(tree) - 1,
        "total_rss_mb": round(sum(procs[pid]["rss_kb"] for pid in tree) / 1024, 1),
        "orphan_browser_processes": len(orphans),
    }


def format_report(rep: dict) -> str:
    if not rep:
        return "memory: /proc not available"
    parts = [f"{role}={v['rss_mb']}MB/{v['processes']}p" for role, v in sorted(rep["roles"].items())]
    return (f"memory total={rep['total_rss_mb']}MB children={rep['child_processes']} "
            f"orphan_browsers={rep['orphan_browser_processes']} | " + " ".join(parts))


def kill_leftovers(skip_pids: set[int] | None = None, sig: int = signal.SIGKILL,
                   markers: tuple[str, ...] = _LEFTOVER_MARKERS) -> list[int]:
    """SIGKILL every browser / driver / scraper-worker process in the container except `skip_pids` and this process.
    Only meant for a container that exists for this application (Render); callers decide when it is safe."""
    skip = set(skip_pids or ()) | {os.getpid()}
    killed = []
    for pid, p in all_processes().items():
        if pid in skip:
            continue
        hay = f"{p['cmd']} {p['name']}".lower()
        if any(m in hay for m in markers):
            try:
                os.kill(pid, sig)
                killed.append(pid)
            except (ProcessLookupError, PermissionError):
                pass
    return killed
