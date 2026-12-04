"""Persistent run history, log retention and cross-run backoff state.

Layout under ``<out-dir>``::

    result.json                            the latest finished run's result
    packages/<run_id>.jobs.jsonl.gz        every run's package (full or incremental)
    packages/index.jsonl                   one line per package with sha256 (append-only)
    raw/<run_id>.jobs.jsonl.gz             source JSON of every shipped job (archive.py)
    baseline/<run_id>.full.jobs.jsonl.gz   full packages; never deleted
    logs/<run_id>.log                      one file per run, opened in append mode
    history/runs.jsonl                     one summary line per run (append-only)
    history/<run_id>.result.json           full result of that run
    history/<run_id>.boards.jsonl.gz       one record per board polled in that run
    history/<run_id>.http_events.jsonl.gz  every abnormal HTTP response (archive.py)
    state/seen.json.gz                     Workday job IDs already emitted (seen.py)
    state/catalog.jsonl.gz                 slim record of every job emitted (seen.py)
    state/backoff.json                     Cloudflare / 429 backoff carried between runs

Only ``result.json`` and ``state/`` are rewritten. Files under ``logs/``,
``history/``, ``packages/`` and ``raw/`` are deleted once older than
``retention_days`` (6 months); ``baseline/`` is never pruned.
"""

from __future__ import annotations

import gzip
import json
import time
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

DEFAULT_RETENTION_DAYS = 183
# The collector runs once a day: the first throttled run lets the next day's run go
# ahead at half speed; from the second in a row, whole days are skipped.
# Cross-run backoff (daily schedule). A throttled-out run only slows the next one
# down (rate_scale_for); from the 3rd throttled run in a row the next daily run is
# skipped (24 h from the end of the run, so exactly one daily slot), never longer.
# From the 2nd in a row the run is flagged for a human (needs_attention).
BACKOFF_SKIP_AFTER = 3
BACKOFF_SKIP_HOURS = 24.0
BACKOFF_ALERT_AFTER = 2
INDEX_FILES = ("runs.jsonl", "index.jsonl")


def _write_text_atomic(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    tmp.replace(path)


def unique_path(path: Path) -> Path:
    """``path`` if free, else ``name-2.ext``, ``name-3.ext`` ... (never overwrite)."""
    if not path.exists():
        return path
    for index in range(2, 1000):
        candidate = path.with_name(f"{path.stem}-{index}{path.suffix}")
        if not candidate.exists():
            return candidate
    return path.with_name(f"{path.stem}-{int(time.time())}{path.suffix}")


def write_run_history(
    history_dir: Path,
    run_id: str,
    summary: dict[str, Any],
    board_records: Iterable[dict[str, Any]],
) -> dict[str, str]:
    history_dir.mkdir(parents=True, exist_ok=True)
    result_path = unique_path(history_dir / f"{run_id}.result.json")
    _write_text_atomic(
        result_path, json.dumps(summary, indent=2, ensure_ascii=False) + "\n"
    )
    boards_path = unique_path(history_dir / f"{run_id}.boards.jsonl.gz")
    with gzip.open(boards_path, "wt", encoding="utf-8") as handle:
        for record in board_records:
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")
    line = {
        key: summary.get(key)
        for key in (
            "run_id",
            "status",
            "mode",
            "started_at",
            "finished_at",
            "duration_seconds",
        )
    }
    boards = summary.get("boards") or {}
    http = summary.get("http") or {}
    line.update(
        {
            "abort_reason": (summary.get("abort") or {}).get("reason"),
            "boards_total": boards.get("total"),
            "boards_new": boards.get("new"),
            "boards_ok": boards.get("ok"),
            "boards_failed": boards.get("failed"),
            "boards_skipped": sum((boards.get("skipped") or {}).values()),
            "package_jobs": (summary.get("jobs") or {}).get("package"),
            "requests": http.get("requests"),
            "http_429": http.get("rate_limited"),
            "cloudflare_challenges": http.get("cloudflare_challenges"),
            "timeouts": http.get("timeouts"),
            "local_ip": (summary.get("network") or {}).get("local_ip"),
            "git_commit": (summary.get("code") or {}).get("git_commit"),
            "needs_attention": summary.get("needs_attention"),
            "error": summary.get("error"),
        }
    )
    line["result_file"] = result_path.name
    line["boards_file"] = boards_path.name
    with (history_dir / "runs.jsonl").open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(line, ensure_ascii=False) + "\n")
    return {"result": str(result_path), "boards": str(boards_path)}


def prune_old_files(
    directories: Iterable[Path],
    *,
    retention_days: int = DEFAULT_RETENTION_DAYS,
    now: float | None = None,
    keep: Iterable[str] = INDEX_FILES,
) -> list[str]:
    """Delete files older than ``retention_days`` (by mtime); trim old index lines."""
    if retention_days <= 0:
        return []
    now = time.time() if now is None else now
    cutoff = now - retention_days * 86400
    keep_names = set(keep)
    removed: list[str] = []
    for directory in directories:
        if not directory.is_dir():
            continue
        for path in sorted(directory.iterdir()):
            if not path.is_file() or path.name in keep_names:
                continue
            try:
                if path.stat().st_mtime < cutoff:
                    path.unlink()
                    removed.append(str(path))
            except OSError:
                continue
        for name in keep_names:
            index = directory / name
            if index.is_file():
                _trim_runs_index(index, cutoff)
    return removed


def _trim_runs_index(path: Path, cutoff: float) -> None:
    kept: list[str] = []
    changed = False
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            started = datetime.fromisoformat(json.loads(line).get("started_at") or "")
            if started.timestamp() < cutoff:
                changed = True
                continue
        except (ValueError, TypeError, AttributeError):
            pass
        kept.append(line)
    if changed:
        _write_text_atomic(path, "".join(f"{line}\n" for line in kept))


# --------------------------------------------------------------------------- backoff


def load_backoff(path: Path) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        return payload if isinstance(payload, dict) else {}
    except (OSError, ValueError):
        return {}


def backoff_active(state: dict[str, Any], now: datetime | None = None) -> bool:
    until = state.get("until")
    if not until:
        return False
    try:
        return (now or datetime.now(UTC)) < datetime.fromisoformat(until)
    except ValueError:
        return False


def update_backoff(
    path: Path,
    state: dict[str, Any],
    *,
    throttled_out: bool,
    abort_reason: str | None,
    detail: str | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Escalate after a run Cloudflare / 429 cut short; reset after one that was not.

    1st throttled run in a row: next run at 1/2 rate. 2nd: 1/4 rate and
    ``needs_attention``. 3rd and later: 1/8 rate, and the next daily run is skipped.
    """
    now = now or datetime.now(UTC)
    if throttled_out:
        aborts = int(state.get("consecutive_aborts", 0)) + 1
        new_state = {
            "consecutive_aborts": aborts,
            "last_reason": abort_reason,
            "last_detail": detail,
            "until": (
                (now + timedelta(hours=BACKOFF_SKIP_HOURS)).isoformat()
                if aborts >= BACKOFF_SKIP_AFTER
                else None
            ),
            "needs_attention": aborts >= BACKOFF_ALERT_AFTER,
            "updated_at": now.isoformat(),
        }
    else:
        new_state = {
            "consecutive_aborts": 0,
            "needs_attention": False,
            "updated_at": now.isoformat(),
        }
    _write_text_atomic(path, json.dumps(new_state, indent=2) + "\n")
    return new_state


def rate_scale_for(state: dict[str, Any]) -> float:
    """Start slower after recent aborts: 1, 1/2, 1/4 ... (floor 1/8)."""
    aborts = int(state.get("consecutive_aborts", 0))
    return max(0.125, 0.5**aborts)
