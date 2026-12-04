"""Workday Collector Entrypoint (run once a day by cron on CSC).

The first run (or ``--full``) fetches every in-scope CS internship/co-op posting and
keeps its package as the baseline. Every later run lists all boards but fetches and
ships only postings whose Workday job ID it has not seen (``seen.py``), plus
SimplifyJobs Workday listings no earlier package covered.

Each run writes, under ``--out-dir`` (layout in ``history.py``):

* ``packages/<run_id>.jobs.jsonl.gz`` listed in ``packages/index.jsonl`` (with sha256),
  and ``result.json``: what downstream ingests.
* ``raw/<run_id>.jobs.jsonl.gz``: the unprocessed Workday JSON of every job shipped.
* ``logs/<run_id>.log``; ``history/``: per-run result, per-board records, every abnormal
  HTTP response (``<run_id>.http_events.jsonl.gz``) and ``runs.jsonl`` (one line per run,
  crashed and skipped runs included).

Write order: package, index line, then the seen store. A crash before the index line
leaves the postings unseen, so the next run ships them again instead of losing them.

All of these are kept for 6 months; ``baseline/`` is kept forever.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import html
import json
import os
import re
import shutil
import subprocess
import sys
import time
import traceback
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import requests

from workday_collector import DEFAULT_BOARDS_PATH
from workday_collector.archive import JsonlArchive
from workday_collector.boards import Board, load_boards, merge_boards
from workday_collector.collector import (
    DEFAULT_MAX_CONCURRENT_PODS,
    PAYLOAD_ERRORS,
    USER_AGENT,
    CollectorConfig,
    HttpClient,
    collect_ats_jobs,
    default_session_factory,
    host_key,
)
from workday_collector.console import configure_log_file, log
from workday_collector.domain.normalized_job import NormalizedJob
from workday_collector.history import (
    DEFAULT_RETENTION_DAYS,
    backoff_active,
    load_backoff,
    prune_old_files,
    rate_scale_for,
    update_backoff,
    write_run_history,
)
from workday_collector.ops import (
    HttpMetrics,
    ResourceSampler,
    human_bytes,
    network_identity,
    resolve_ips,
)
from workday_collector.providers import html_to_markdown
from workday_collector.seen import SeenStore, load_catalog, save_catalog
from workday_collector.simplify import SimplifyListing, fetch_simplify, gap_fill_jobs
from workday_collector.stapply import StapplyUnavailableError, collect_stapply_jobs
from workday_collector.throttle import (
    DEFAULT_MAX_RPS,
    POD_MAX_RPS,
    BoardFetchError,
    GlobalLimiter,
    PodLimiter,
    RunGuard,
)

SCHEMA_VERSION = 2
DEFAULT_OUT_DIR = Path("data/workday")
DEFAULT_DEADLINE_MINUTES = 600
# Boards skipped for 429s above this share make the run count as throttled out.
THROTTLED_OUT_SHARE = 0.25
# Boards failing (non-429 errors) above this share make the run "partial", not "ok".
# A few boards always fail (site renamed, tenant gone); those are in failed_boards.
FAILED_SHARE = 0.10

_WORKDAY_JOB_URL = re.compile(
    r"https?://([a-z0-9-]+)\.(wd\d+)\.myworkdayjobs\.com/(?:[a-z]{2}-[a-z]{2}/)?([^/?#]+)"
    r"(/job/[^?#]+)",
    re.IGNORECASE,
)
_WORKDAY_SITE_JOB_URL = re.compile(
    r"https?://(wd\d+)\.myworkdaysite\.com/(?:[a-z]{2}-[a-z]{2}/)?recruiting/([^/?#]+)/"
    r"([^/?#]+)(/job/[^?#]+)",
    re.IGNORECASE,
)


# --------------------------------------------------------------------------- files


def _write_jobs_jsonl_gz(path: Path, jobs: list[NormalizedJob]) -> dict[str, Any]:
    """Write the package atomically; return its sha256 and size."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with gzip.open(tmp, "wt", encoding="utf-8") as handle:
        for job in jobs:
            handle.write(json.dumps(job.model_dump(mode="json")) + "\n")
    tmp.replace(path)
    return {"sha256": _sha256(path), "bytes": path.stat().st_size}


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def code_version() -> dict[str, Any]:
    """Which collector code ran: git commit (if a checkout) and a hash of the sources."""
    package_dir = Path(__file__).resolve().parent
    digest = hashlib.sha256()
    for source in sorted(package_dir.rglob("*.py")):
        digest.update(source.relative_to(package_dir).as_posix().encode())
        digest.update(source.read_bytes())
    version: dict[str, Any] = {"source_sha256": digest.hexdigest()[:16]}
    try:
        commit = subprocess.run(
            ["git", "-C", str(package_dir), "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            timeout=5,
            check=True,
        ).stdout.strip()
        dirty = subprocess.run(
            ["git", "-C", str(package_dir), "status", "--porcelain", "--", "."],
            capture_output=True,
            text=True,
            timeout=5,
            check=True,
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        version["git_commit"] = None
    else:
        version["git_commit"] = commit or None
        version["git_dirty"] = bool(dirty)
    return version


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(
        json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    tmp.replace(path)


def _append_jsonl(path: Path, record: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, ensure_ascii=False) + "\n")


def _archive_legacy_package(out_dir: Path) -> list[str]:
    """Before the first incremental-era run, move the old full package into baseline/.

    The top-level ``jobs.jsonl.gz`` is moved, not copied: packages now live only in
    ``packages/``, and a stale top-level file would look like a current package.
    """
    moved: list[str] = []
    jobs = out_dir / "jobs.jsonl.gz"
    if not jobs.exists():
        return moved
    stamp = datetime.fromtimestamp(jobs.stat().st_mtime, UTC).strftime(
        "%Y-%m-%d_%H-%M-%S"
    )
    for name, suffix in (
        ("jobs.jsonl.gz", "full.jobs.jsonl.gz"),
        ("result.json", "result.json"),
    ):
        source = out_dir / name
        if source.exists():
            target = out_dir / "baseline" / f"legacy-{stamp}.{suffix}"
            target.parent.mkdir(parents=True, exist_ok=True)
            if not target.exists():
                shutil.copy2(source, target)
                moved.append(str(target.relative_to(out_dir)))
            if name == "jobs.jsonl.gz":
                source.unlink()
    return moved


def _append_boards_to_registry(boards_path: Path, new_boards: list[Board]) -> None:
    """Append newly discovered Workday boards to the end of the JSON registry."""
    if not new_boards:
        return
    payload = json.loads(boards_path.read_text(encoding="utf-8"))
    rows = list(payload.get("boards") or [])
    rows.extend(
        {"provider": board.provider, "token": board.token, "company": board.company}
        for board in new_boards
    )
    payload["boards"] = rows
    tmp = boards_path.with_suffix(boards_path.suffix + ".tmp")
    tmp.write_text(
        json.dumps(payload, indent=1, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    tmp.replace(boards_path)


# --------------------------------------------------------------------------- discovery


def load_workday_boards(
    boards_path: Path, *, stages: dict[str, float]
) -> tuple[list[Board], list[SimplifyListing], dict[str, Any]]:
    """Registry boards plus boards discovered from SimplifyJobs and Stapply."""
    workday_boards = [b for b in load_boards(boards_path) if b.provider == "workday"]
    initial_keys = {b.key for b in workday_boards}
    discovery: dict[str, Any] = {
        "registry_boards": len(workday_boards),
        "registry_sha256": _sha256(boards_path)[:16],
    }
    listings: list[SimplifyListing] = []

    started = time.monotonic()
    try:
        simplify = fetch_simplify()
    except (requests.RequestException, *PAYLOAD_ERRORS) as error:
        message = f"{type(error).__name__}: {error}"[:500]
        log(f"SimplifyJobs discovery skipped: {message}", "WARN")
        discovery["simplify"] = {"ok": False, "error": message}
    else:
        known = len(workday_boards)
        workday_boards = merge_boards(
            workday_boards, [b for b in simplify.boards if b.provider == "workday"]
        )
        listings = [item for item in simplify.listings if item.platform == "workday"]
        discovery["simplify"] = {
            "ok": True,
            "boards_added": len(workday_boards) - known,
            "workday_listings": len(listings),
        }
        log(
            f"SimplifyJobs discovery done in {time.monotonic() - started:.1f}s: "
            f"+{len(workday_boards) - known} Workday boards, {len(listings)} Workday listings"
        )
    stages["discovery_simplify"] = round(time.monotonic() - started, 2)

    started = time.monotonic()
    try:
        stapply = collect_stapply_jobs()
    except StapplyUnavailableError as error:
        message = " ".join(str(error).split())[:500]
        log(f"Stapply discovery skipped: {message[:300]}", "WARN")
        discovery["stapply"] = {"ok": False, "error": message}
    else:
        known = len(workday_boards)
        workday_boards = merge_boards(
            workday_boards, [b for b in stapply.boards if b.provider == "workday"]
        )
        discovery["stapply"] = {"ok": True, "boards_added": len(workday_boards) - known}
        log(
            f"Stapply discovery done in {time.monotonic() - started:.1f}s: "
            f"+{len(workday_boards) - known} Workday boards"
        )
    stages["discovery_stapply"] = round(time.monotonic() - started, 2)

    new_boards = [b for b in workday_boards if b.key not in initial_keys]
    discovery["new_boards"] = [b.token for b in new_boards]
    if new_boards:
        _append_boards_to_registry(boards_path, new_boards)
        log(
            f"Appended {len(new_boards)} newly discovered Workday boards to {boards_path}"
        )
    return workday_boards, listings, discovery


# --------------------------------------------------------------------------- gap fill


def _workday_cxs_detail_url(url: str) -> str | None:
    match = _WORKDAY_JOB_URL.match(url)
    if match:
        tenant, pod, site, path = match[1].lower(), match[2].lower(), match[3], match[4]
        return (
            f"https://{tenant}.{pod}.myworkdayjobs.com/wday/cxs/{tenant}/{site}{path}"
        )
    match = _WORKDAY_SITE_JOB_URL.match(url)
    if match:
        pod, tenant, site, path = match[1].lower(), match[2].lower(), match[3], match[4]
        return f"https://{pod}.myworkdaysite.com/wday/cxs/{tenant}/{site}{path}"
    return None


def fill_simplify_workday_gaps(
    covered_by: list[NormalizedJob],
    listings: list[SimplifyListing],
    *,
    seen: SeenStore,
    full: bool,
    client: HttpClient | None,
    guard: RunGuard | None,
    raw: JsonlArchive | None = None,
) -> tuple[list[NormalizedJob], dict[str, Any]]:
    """SimplifyJobs Workday listings that no package covers yet, with JDs when reachable.

    ``covered_by`` is every job shipped so far (catalog) plus this run's jobs; in an
    incremental run, listings gap-filled by an earlier run are not shipped again.
    """
    started = time.monotonic()
    stats: Counter[str] = Counter(reference=len(listings))
    missed = gap_fill_jobs(listings, covered_by) if listings else []
    by_id = {item.listing_id: item for item in listings}
    stats["not_covered"] = len(missed)
    filled: list[NormalizedJob] = []
    for job in missed:
        listing_id = job.source_job_id or job.source_url
        if not full and seen.simplify_known(listing_id):
            stats["already_shipped"] += 1
            continue
        detail: Any = None
        description = None
        # final: the JD question is settled (got it, Workday says gone/empty, or the
        # URL is not a Workday CXS one). Otherwise the listing ships without a JD now
        # and is tried again next run; downstream keeps the better record.
        final = True
        cxs_url = _workday_cxs_detail_url(job.source_url)
        if cxs_url is None:
            stats["descriptions_no_cxs_url"] += 1
        elif client is None or (guard is not None and guard.aborted):
            stats["descriptions_skipped_aborted"] += 1
            final = False
        else:
            if hasattr(client, "reset_board"):
                client.reset_board()
            try:
                detail = client(cxs_url)
            except BoardFetchError as exc:
                final = False
                stats["descriptions_failed"] += 1
                log(
                    f"SimplifyJobs Workday JD fetch failed for {job.source_url}: {exc}",
                    "WARN",
                )
            else:
                info = (
                    (detail or {}).get("jobPostingInfo")
                    if isinstance(detail, dict)
                    else None
                )
                raw_desc = (info or {}).get("jobDescription")
                if raw_desc:
                    text = html_to_markdown(html.unescape(str(raw_desc)))
                    if text and len(text) >= 40:
                        description = text
        stats["descriptions_fetched" if description else "descriptions_missing"] += 1
        shipped = (
            job.model_copy(update={"description": description}) if description else job
        )
        filled.append(shipped)
        if final:
            seen.simplify_add(listing_id)
        else:
            stats["retry_next_run"] += 1
        if raw is not None:
            listing = by_id.get(job.source_job_id or "")
            raw.write(
                {
                    "source": "simplify",
                    "source_fingerprint": shipped.source_fingerprint,
                    "listing": (
                        {**vars(listing), "location": listing.location.model_dump()}
                        if listing
                        else None
                    ),
                    "detail_url": cxs_url,
                    "detail": detail,
                }
            )
    stats["shipped"] = len(filled)
    result = {**stats, "seconds": round(time.monotonic() - started, 2)}
    log(
        f"SimplifyJobs Workday gap-fill done in {result['seconds']:.1f}s: "
        f"{stats['reference'] - stats['not_covered']}/{stats['reference']} covered, "
        f"{stats['already_shipped']} shipped earlier, +{len(filled)} new "
        f"(jd_ok={stats['descriptions_fetched']}, jd_missing={stats['descriptions_missing']}, "
        f"retry_next_run={stats['retry_next_run']})"
    )
    return filled, result


# --------------------------------------------------------------------------- run


def _pod_network(pods: dict[str, dict[str, Any]], *, resolve: bool) -> dict[str, Any]:
    """Per pod: a sample tenant host, its resolved IPs and the Cloudflare colos seen."""
    remote: dict[str, Any] = {}
    for pod, stats in pods.items():
        http = stats.get("http") or {}
        host = http.get("sample_host")
        if host:
            remote[pod] = {
                "sample_host": host,
                "remote_ips": resolve_ips(host) if resolve else [],
                "cloudflare_colos": http.get("cloudflare_colos") or {},
            }
    return remote


def run_workday_collection(
    *,
    out_dir: Path = DEFAULT_OUT_DIR,
    log_file: Path | None = None,
    session_factory: Any = None,
    sleep: Any = time.sleep,
    max_rps: float = DEFAULT_MAX_RPS,
    max_concurrent_pods: int | None = None,
    pod_max_rps: float = POD_MAX_RPS,
    deadline_minutes: float | None = DEFAULT_DEADLINE_MINUTES,
    retention_days: int = DEFAULT_RETENTION_DAYS,
    ignore_backoff: bool = False,
    force_full: bool = False,
) -> dict[str, Any]:
    """Run one collection; write the package, raw JSON, result, history and logs."""
    out_dir.mkdir(parents=True, exist_ok=True)
    state_dir = out_dir / "state"
    run_id = datetime.now().astimezone().strftime("%Y-%m-%d_%H-%M-%S")
    resolved_log = (
        log_file if log_file is not None else out_dir / "logs" / f"{run_id}.log"
    )
    configure_log_file(resolved_log)  # append mode: an existing log is never truncated

    started_at = datetime.now(UTC)
    started_mono = time.monotonic()
    stages: dict[str, float] = {}
    resources = ResourceSampler()
    identity = network_identity()
    backoff_path = state_dir / "backoff.json"
    seen_path = state_dir / "seen.json.gz"
    catalog_path = state_dir / "catalog.jsonl.gz"
    version = code_version()

    try:
        log(
            f"Workday collection started run_id={run_id} out={out_dir} "
            f"host={identity['hostname']} local_ip={identity['local_ip']} "
            f"pid={identity['pid']} proxy={identity['proxy']} "
            f"git={version.get('git_commit') or '-'}"
            f"{' (dirty)' if version.get('git_dirty') else ''} "
            f"source={version['source_sha256']}"
        )
        removed = prune_old_files(
            [out_dir / name for name in ("logs", "history", "packages", "raw")],
            retention_days=retention_days,
        )
        if removed:
            log(
                f"Retention: removed {len(removed)} files older than {retention_days} days"
            )

        backoff = load_backoff(backoff_path)
        if backoff_active(backoff) and not ignore_backoff:
            log(
                f"Skipping run: backoff active until {backoff.get('until')} after "
                f"{backoff.get('consecutive_aborts')} throttled runs "
                f"({backoff.get('last_reason')}: {backoff.get('last_detail')}). "
                "Use --ignore-backoff to force. NEEDS ATTENTION.",
                "ERROR",
            )
            summary = {
                "schema_version": SCHEMA_VERSION,
                "run_id": run_id,
                "status": "skipped_backoff",
                "needs_attention": bool(backoff.get("needs_attention")),
                "code": version,
                "started_at": started_at.isoformat(),
                "finished_at": datetime.now(UTC).isoformat(),
                "backoff": backoff,
            }
            write_run_history(out_dir / "history", run_id, summary, [])
            return summary
        pod_initial_rps = pod_max_rps * rate_scale_for(backoff)
        if pod_initial_rps < pod_max_rps:
            log(
                f"Recent throttled runs ({backoff.get('consecutive_aborts')}): pods start at "
                f"{pod_initial_rps:.2f} req/s instead of {pod_max_rps:.2f}",
                "WARN",
            )

        seen = SeenStore.load(seen_path)
        full = force_full or not seen.exists
        legacy = [] if seen.exists else _archive_legacy_package(out_dir)
        if legacy:
            log(f"Archived the pre-incremental package to {', '.join(legacy)}")
        catalog = load_catalog(catalog_path)
        log(
            f"Mode: {'FULL (baseline)' if full else 'incremental'}; seen store "
            f"{seen.stats()['postings']} postings on {seen.stats()['boards']} boards, "
            f"catalog {len(catalog)} jobs"
        )

        boards, listings, discovery = load_workday_boards(
            DEFAULT_BOARDS_PATH, stages=stages
        )
        pod_counts = Counter(host_key(board) for board in boards)
        log(
            f"Boards: registry={discovery['registry_boards']}, "
            f"new={len(discovery['new_boards'])}, total={len(boards)} across "
            f"{len(pod_counts)} pods: "
            + ", ".join(f"{pod}={count}" for pod, count in pod_counts.most_common())
        )

        guard = RunGuard(
            sleep=sleep,
            deadline_seconds=deadline_minutes * 60 if deadline_minutes else None,
        )
        limiter = GlobalLimiter(max_rps)
        metrics = HttpMetrics()
        config = CollectorConfig(
            max_rps=max_rps, pod_max_rps=pod_max_rps, pod_initial_rps=pod_initial_rps
        )
        if max_concurrent_pods:
            config.max_concurrent_pods = max_concurrent_pods
        factory = session_factory or default_session_factory
        raw_path = out_dir / "raw" / f"{run_id}.jobs.jsonl.gz"
        events_path = out_dir / "history" / f"{run_id}.http_events.jsonl.gz"
        with JsonlArchive(raw_path) as raw, JsonlArchive(events_path) as events:
            started = time.monotonic()
            collected = collect_ats_jobs(
                boards,
                session_factory=factory,
                sleep=sleep,
                progress=log,
                config=config,
                guard=guard,
                limiter=limiter,
                metrics=metrics,
                resources=resources,
                seen=seen,
                full=full,
                raw=raw,
                events=events,
            )
            stages["collect"] = round(time.monotonic() - started, 2)

            started = time.monotonic()
            gap_client = HttpClient(
                factory(),
                pod="simplify-gap-fill",
                limiter=limiter,
                guard=guard,
                metrics=metrics,
                pod_limiter=PodLimiter(pod_max_rps, initial_rps=pod_initial_rps),
                log=log,
                events=events,
            )
            gap_jobs, gap_stats = fill_simplify_workday_gaps(
                [*catalog, *collected.jobs],
                listings,
                seen=seen,
                full=full,
                client=gap_client,
                guard=guard,
                raw=raw,
            )
            stages["simplify_gap_fill"] = round(time.monotonic() - started, 2)

        stats = collected.stats
        skipped = {
            reason: int(stats.get(f"boards_skipped_{reason}", 0))
            for reason in ("deadline", "rate_limited", "cloudflare")
        }
        throttled_out = collected.aborted == "cloudflare" or (
            bool(boards)
            and (skipped["rate_limited"] + skipped["cloudflare"]) / len(boards)
            >= THROTTLED_OUT_SHARE
        )
        polled = int(stats.get("boards_ok", 0)) + int(stats.get("boards_missing", 0))
        failed_share = int(stats.get("boards_failed", 0)) / len(boards) if boards else 0
        if collected.aborted == "cloudflare":
            status = "aborted"
        elif boards and polled == 0:
            status = "failed"  # not a single board answered
        elif any(skipped.values()) or collected.aborted or failed_share >= FAILED_SHARE:
            status = "partial"
        else:
            status = "ok"
        mode = "full" if full else "incremental"

        # Package, then its index line, then state (see module docstring).
        started = time.monotonic()
        package: dict[str, NormalizedJob] = {
            job.source_fingerprint: job for job in collected.jobs
        }
        for job in gap_jobs:
            package.setdefault(job.source_fingerprint, job)
        package_jobs = sorted(package.values(), key=lambda job: job.source_fingerprint)
        package_rel = f"packages/{run_id}.jobs.jsonl.gz"
        package_file = _write_jobs_jsonl_gz(out_dir / package_rel, package_jobs)
        baseline_rel = None
        if full:
            baseline_rel = f"baseline/{run_id}.full.jobs.jsonl.gz"
            (out_dir / "baseline").mkdir(exist_ok=True)
            shutil.copy2(out_dir / package_rel, out_dir / baseline_rel)
        _append_jsonl(
            out_dir / "packages" / "index.jsonl",
            {
                "run_id": run_id,
                "mode": mode,
                "status": status,
                "started_at": started_at.isoformat(),
                "finished_at": datetime.now(UTC).isoformat(),
                "file": package_rel,
                "jobs": len(package_jobs),
                **package_file,
                "raw_file": raw.stats()["file"],
            },
        )
        forgotten = seen.save(seen_path)
        catalog_size = save_catalog(catalog_path, catalog, package_jobs)
        stages["write_outputs"] = round(time.monotonic() - started, 2)

        finished_at = datetime.now(UTC)
        stages["total"] = round(time.monotonic() - started_mono, 2)
        backoff_after = update_backoff(
            backoff_path,
            backoff,
            throttled_out=throttled_out,
            abort_reason=collected.aborted
            or ("rate_limited" if throttled_out else None),
            detail=collected.abort_detail,
        )
        summary: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION,
            "run_id": run_id,
            "status": status,
            "mode": mode,
            "abort": (
                {"reason": collected.aborted, "detail": collected.abort_detail}
                if collected.aborted
                else None
            ),
            "started_at": started_at.isoformat(),
            "finished_at": finished_at.isoformat(),
            "duration_seconds": stages["total"],
            "stages": stages,
            "code": version,
            "package": {
                "file": package_rel,
                **package_file,
                "baseline_file": baseline_rel,
                "jobs": len(package_jobs),
                "raw": raw.stats(),
            },
            "jobs": {
                "package": len(package_jobs),
                "workday_new": len(collected.jobs),
                "simplify_gap_fill_new": len(gap_jobs),
            },
            "boards": {
                "registry": discovery["registry_boards"],
                "new": len(discovery["new_boards"]),
                "total": len(boards),
                "ok": int(stats.get("boards_ok", 0)),
                "missing": int(stats.get("boards_missing", 0)),
                "failed": int(stats.get("boards_failed", 0)),
                "skipped": skipped,
                "deferred_429": sum(
                    p["boards_deferred"] for p in collected.pod_stats.values()
                ),
            },
            "postings": {
                "listed": int(stats.get("postings_listed", 0)),
                "cs_candidates": int(stats.get("postings_candidates", 0)),
                "known_skipped": int(stats.get("postings_known", 0)),
                "details_fetched": int(stats.get("details_fetched", 0)),
                "details_failed": int(stats.get("details_failed", 0)),
            },
            "http": collected.http,
            "http_events": events.stats(),
            "pacing": {
                **collected.limiter,
                "max_concurrent_pods": config.max_concurrent_pods,
                "deadline_minutes": deadline_minutes,
                "user_agent": USER_AGENT,
            },
            "backoff": backoff_after,
            "needs_attention": bool(backoff_after.get("needs_attention")),
            "network": {
                **identity,
                "remote": _pod_network(
                    collected.pod_stats, resolve=session_factory is None
                ),
            },
            "resources": resources.snapshot(),
            "pods": collected.pod_stats,
            "slowest_boards": collected.slowest_boards,
            "failed_boards": collected.failed_boards,
            "missing_boards": collected.missing_boards,
            "discovery": discovery,
            "simplify_gap_fill": gap_stats,
            "seen_store": {
                **seen.stats(),
                "forgotten": forgotten,
                "catalog_jobs": catalog_size,
            },
            "legacy_archived": legacy,
        }
        history = write_run_history(
            out_dir / "history", run_id, summary, collected.board_records
        )
        summary["history"] = {
            "result": str(Path(history["result"]).relative_to(out_dir)),
            "boards": str(Path(history["boards"]).relative_to(out_dir)),
            "http_events": events.stats()["file"],
            "log": str(resolved_log),
        }
        _write_json(out_dir / "result.json", summary)
        _log_summary(summary)
        return summary
    except Exception as exc:
        # Keep a trace of crashed runs in history/ (result.json is left as it was).
        log(f"Workday collection CRASHED: {type(exc).__name__}: {exc}", "ERROR")
        log(traceback.format_exc().rstrip(), "ERROR")
        crashed = {
            "schema_version": SCHEMA_VERSION,
            "run_id": run_id,
            "status": "crashed",
            "started_at": started_at.isoformat(),
            "finished_at": datetime.now(UTC).isoformat(),
            "duration_seconds": round(time.monotonic() - started_mono, 2),
            "stages": stages,
            "code": version,
            "error": f"{type(exc).__name__}: {exc}"[:2000],
            "traceback": traceback.format_exc()[-8000:],
            "resources": resources.snapshot(),
            "log": str(resolved_log),
        }
        try:
            write_run_history(out_dir / "history", run_id, crashed, [])
        except OSError as history_error:
            log(f"Could not write crash history: {history_error}", "ERROR")
        raise
    finally:
        configure_log_file(None)


def _log_summary(summary: dict[str, Any]) -> None:
    http = summary["http"]
    latency = http.get("latency_seconds") or {}
    res = summary["resources"]
    net = res.get("host_network") or {}
    boards = summary["boards"]
    postings = summary["postings"]
    jobs = summary["jobs"]
    abort = summary["abort"]
    log("=" * 72)
    if summary.get("needs_attention"):
        log(
            f"NEEDS ATTENTION: {summary['backoff']['consecutive_aborts']} throttled runs "
            f"in a row ({summary['backoff'].get('last_reason')}); "
            + (
                f"next run skipped until {summary['backoff']['until']}"
                if summary["backoff"].get("until")
                else "next run starts slower"
            ),
            "ERROR",
        )
    log(
        f"RUN SUMMARY {summary['run_id']} status={summary['status']} mode={summary['mode']}"
        + (f" abort={abort['reason']} ({abort['detail']})" if abort else "")
    )
    log("Stages: " + ", ".join(f"{k}={v:.1f}s" for k, v in summary["stages"].items()))
    log(
        f"Boards: registry={boards['registry']} new={boards['new']} total={boards['total']} "
        f"ok={boards['ok']} missing={boards['missing']} failed={boards['failed']} "
        f"skipped={boards['skipped']} deferred_429={boards['deferred_429']}"
    )
    log(
        f"Postings: listed={postings['listed']} cs_candidates={postings['cs_candidates']} "
        f"known_skipped={postings['known_skipped']} details_fetched={postings['details_fetched']} "
        f"details_failed={postings['details_failed']}"
    )
    log(
        f"Package: {summary['package']['file']} jobs={jobs['package']} "
        f"(workday_new={jobs['workday_new']}, simplify_gap_fill_new={jobs['simplify_gap_fill_new']})"
        + (
            f" baseline={summary['package']['baseline_file']}"
            if summary["package"]["baseline_file"]
            else ""
        )
        + f" raw={summary['package']['raw']['file']} ({summary['package']['raw']['records']} jobs)"
    )
    log(
        f"Package file: sha256={summary['package']['sha256'][:16]} "
        f"size={human_bytes(summary['package']['bytes'])}; abnormal HTTP events="
        f"{summary['http_events']['records']} -> {summary['http_events']['file']}; "
        f"code git={summary['code'].get('git_commit') or '-'} "
        f"source={summary['code']['source_sha256']}"
    )
    log(
        f"HTTP: requests={http['requests']} status={http['status_counts']} "
        f"429={http['rate_limited']} cloudflare={http['cloudflare_challenges']} "
        f"timeouts={http['timeouts']} conn_errors={http['connection_errors']} "
        f"retries={http['retries']} rps_avg={http['rps_avg']}"
    )
    log(
        f"Latency: avg={latency.get('avg')}s p50={latency.get('p50')}s p90={latency.get('p90')}s "
        f"p99={latency.get('p99')}s max={latency.get('max')}s | traffic "
        f"in={human_bytes(http['bytes_in'])} out={human_bytes(http['bytes_out'])}"
    )
    log(
        f"Resources: cpu={res['cpu_seconds']}s (avg {res['cpu_percent_avg']}%), "
        f"peak_rss={human_bytes(res['max_rss_bytes'])}, load={res['load_avg']}, "
        f"host_net rx={human_bytes(net.get('rx_bytes'))} tx={human_bytes(net.get('tx_bytes'))}"
    )
    network = summary["network"]
    log(
        f"Network: host={network['hostname']} local_ip={network['local_ip']} "
        f"proxy={network['proxy']}"
    )
    for pod, info in network.get("remote", {}).items():
        log(
            f"  {pod}: remote_ips={','.join(info['remote_ips'][:4]) or '-'} "
            f"colos={info['cloudflare_colos']}"
        )
    pacing = summary["pacing"]
    log(
        f"Pacing: pod rps start={pacing['pod_initial_rps']} max={pacing['pod_max_rps']} "
        f"halvings={pacing['pod_decreases']} total cap={pacing['max_rps_total']} "
        f"concurrent_pods={pacing['max_concurrent_pods']}; backoff={summary['backoff']}"
    )
    log(f"Seen store: {summary['seen_store']}")
    if summary["pods"]:
        log("Per-pod summary (sorted by duration):")
        for pod, stats in summary["pods"].items():
            h = stats.get("http") or {}
            lat = h.get("latency_seconds") or {}
            log(
                f"  {pod}: {stats['duration_seconds']:.1f}s state={stats.get('state')} "
                f"polled={stats['boards_polled']}/{stats['boards_total']} ok={stats['boards_ok']} "
                f"missing={stats['boards_missing']} failed={stats['boards_failed']} "
                f"skipped={stats['boards_skipped']} new_jobs={stats['jobs_new']} "
                f"known={stats['postings_known']} | req={h.get('requests', 0)} "
                f"status={h.get('status_counts', {})} rps={h.get('rps_avg')} "
                f"pod_rps={stats.get('pacing', {})} max_in_row={stats.get('max_consecutive_throttled')} "
                f"p50={lat.get('p50')}s p95={lat.get('p95')}s timeouts={h.get('timeouts', 0)} "
                f"in={human_bytes(h.get('bytes_in'))}"
            )
    if summary["slowest_boards"]:
        log("Slowest boards (top 10):")
        for item in summary["slowest_boards"][:10]:
            log(
                f"  {item['seconds']:.2f}s | {item['status']} | req={item['requests']} | "
                f"new={item['jobs']} known={item['known']} | {item['board']}"
            )
    failed = summary["failed_boards"]
    if failed:
        log(
            f"Failed boards ({len(failed)} total, showing {min(30, len(failed))}):",
            "WARN",
        )
        for item in failed[:30]:
            log(f"  {item['board']}: {item['error']}", "WARN")
    log(
        f"Workday collection {summary['status']} in {summary['duration_seconds']:.1f}s: "
        f"{jobs['package']} jobs shipped. History: {summary['history']['result']}"
    )
    log("=" * 72)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="python -m workday_collector",
        description="Collect new Workday CS internship postings and save them locally.",
    )
    env = os.environ.get
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=DEFAULT_OUT_DIR,
        help=f"Output directory (default: {DEFAULT_OUT_DIR})",
    )
    parser.add_argument(
        "--log-file",
        type=Path,
        default=None,
        help="Log file (default: <out-dir>/logs/<run_id>.log); appended, never truncated.",
    )
    parser.add_argument(
        "--full",
        action="store_true",
        help="Fetch and ship every in-scope posting (a new baseline), not only new ones.",
    )
    parser.add_argument(
        "--max-rps",
        type=float,
        default=float(env("WORKDAY_MAX_RPS", DEFAULT_MAX_RPS)),
        help=f"Global request ceiling for all pods together (default {DEFAULT_MAX_RPS}).",
    )
    parser.add_argument(
        "--max-concurrent-pods",
        type=int,
        default=None,
        help=f"Pods polled at the same time (default {DEFAULT_MAX_CONCURRENT_PODS}).",
    )
    parser.add_argument(
        "--pod-max-rps",
        type=float,
        default=POD_MAX_RPS,
        help=f"Highest request rate of one pod; it halves on every 429 (default {POD_MAX_RPS}).",
    )
    parser.add_argument(
        "--deadline-minutes",
        type=float,
        default=DEFAULT_DEADLINE_MINUTES,
        help=f"Stop polling after this long; 0 disables (default {DEFAULT_DEADLINE_MINUTES}).",
    )
    parser.add_argument(
        "--retention-days",
        type=int,
        default=DEFAULT_RETENTION_DAYS,
        help=f"Delete logs/history/packages/raw older than this (default {DEFAULT_RETENTION_DAYS}).",
    )
    parser.add_argument(
        "--ignore-backoff",
        action="store_true",
        help="Run even if earlier throttled runs set a backoff window.",
    )
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    summary = run_workday_collection(
        out_dir=args.out_dir,
        log_file=args.log_file,
        max_rps=args.max_rps,
        max_concurrent_pods=args.max_concurrent_pods,
        pod_max_rps=args.pod_max_rps,
        deadline_minutes=args.deadline_minutes or None,
        retention_days=args.retention_days,
        ignore_backoff=args.ignore_backoff,
        force_full=args.full,
    )
    if summary.get("status") in {"aborted", "failed"}:
        sys.exit(2)


if __name__ == "__main__":
    main()
