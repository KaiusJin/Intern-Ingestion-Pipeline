"""Standalone Workday-only local collector entrypoint.

Polls all registered Workday boards in parallel across pods (each pod has its own
sequential worker and 429 cooldown so one throttled pod does not block others)
and saves the collected jobs, structured timing/status summary, and run log locally.
"""

from __future__ import annotations

import argparse
import gzip
import html
import json
import re
import sys
import time
from collections import Counter
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from workday_collector import DEFAULT_BOARDS_PATH
from workday_collector.boards import Board, load_boards, merge_boards
from workday_collector.collector import collect_ats_jobs, host_key
from workday_collector.console import configure_log_file, log
from workday_collector.domain.normalized_job import NormalizedJob
from workday_collector.providers import Scope, html_to_markdown
from workday_collector.simplify import SimplifyListing, fetch_simplify, gap_fill_jobs
from workday_collector.stapply import collect_stapply_jobs

DEFAULT_OUT_DIR = Path("data/workday")

_WORKDAY_JOB_URL = re.compile(
    r"https?://([a-z0-9-]+)\.(wd\d+)\.myworkdayjobs\.com/(?:[a-z]{2}-[a-z]{2}/)?([^/?#]+)"
    r"(/job/[^?#]+)",
    re.I,
)
_WORKDAY_SITE_JOB_URL = re.compile(
    r"https?://(wd\d+)\.myworkdaysite\.com/(?:[a-z]{2}-[a-z]{2}/)?recruiting/([^/?#]+)/"
    r"([^/?#]+)(/job/[^?#]+)",
    re.I,
)


def _write_jobs_jsonl_gz(path: Path, jobs: list[NormalizedJob]) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    with gzip.open(tmp, "wt", encoding="utf-8") as handle:
        for job in jobs:
            handle.write(json.dumps(job.model_dump(mode="json")) + "\n")
    tmp.replace(path)


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    tmp.replace(path)


def _append_boards_to_registry(boards_path: Path, new_boards: list[Board]) -> None:
    """Append newly discovered Workday boards to the end of the JSON registry."""
    if not new_boards:
        return
    payload = json.loads(boards_path.read_text(encoding="utf-8"))
    rows = list(payload.get("boards") or [])
    for board in new_boards:
        rows.append(
            {
                "provider": board.provider,
                "token": board.token,
                "company": board.company,
            }
        )
    payload["boards"] = rows
    tmp = boards_path.with_suffix(boards_path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    tmp.replace(boards_path)


def _workday_cxs_detail_url(url: str) -> str | None:
    match = _WORKDAY_JOB_URL.match(url)
    if match:
        tenant, pod, site, path = match[1].lower(), match[2].lower(), match[3], match[4]
        return f"https://{tenant}.{pod}.myworkdayjobs.com/wday/cxs/{tenant}/{site}{path}"
    match = _WORKDAY_SITE_JOB_URL.match(url)
    if match:
        pod, tenant, site, path = match[1].lower(), match[2].lower(), match[3], match[4]
        return f"https://{pod}.myworkdaysite.com/wday/cxs/{tenant}/{site}{path}"
    return None


def fill_simplify_workday_gaps(
    collected_jobs: list[NormalizedJob],
    simplify_workday_listings: list[SimplifyListing],
    *,
    session_factory: Callable[[], Any] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> tuple[list[NormalizedJob], dict[str, Any]]:
    """Backfill Workday jobs present in SimplifyJobs but missed by main polling, with JDs."""
    started = time.monotonic()
    total_ref = len(simplify_workday_listings)
    if not simplify_workday_listings:
        return [], {
            "reference": 0,
            "covered": 0,
            "gap_filled": 0,
            "descriptions_fetched": 0,
            "descriptions_missing": 0,
            "seconds": 0.0,
        }

    missed = gap_fill_jobs(simplify_workday_listings, collected_jobs)
    covered = total_ref - len(missed)
    if not missed:
        elapsed = round(time.monotonic() - started, 2)
        stats = {
            "reference": total_ref,
            "covered": covered,
            "gap_filled": 0,
            "descriptions_fetched": 0,
            "descriptions_missing": 0,
            "seconds": elapsed,
        }
        log(
            f"SimplifyJobs Workday gap-fill done in {elapsed:.1f}s: "
            f"{covered}/{total_ref} already covered, 0 missed"
        )
        return [], stats

    if session_factory is None:
        import requests

        def session_factory() -> Any:
            session = requests.Session()
            session.headers.update(
                {
                    "User-Agent": "WeCanFindIntern-job-collector/1.0 (+public job boards)",
                    "Accept": "application/json",
                }
            )
            return session

    session = session_factory()
    filled: list[NormalizedJob] = []
    fetched = 0
    missing = 0
    for idx, job in enumerate(missed):
        if idx > 0:
            sleep(0.3)
        description = None
        cxs_url = _workday_cxs_detail_url(job.source_url)
        if cxs_url:
            try:
                resp = session.get(cxs_url, timeout=20)
                if resp.status_code == 200:
                    data = resp.json()
                    raw_desc = ((data or {}).get("jobPostingInfo") or {}).get("jobDescription")
                    if raw_desc:
                        text = html_to_markdown(html.unescape(raw_desc))
                        if text and len(text) >= 40:
                            description = text
            except Exception as exc:
                log(
                    f"SimplifyJobs Workday JD fetch failed for {job.source_url}: "
                    f"{type(exc).__name__}: {exc}",
                    "WARN",
                )
        if description:
            fetched += 1
            filled.append(job.model_copy(update={"description": description}))
        else:
            missing += 1
            filled.append(job)

    elapsed = round(time.monotonic() - started, 2)
    stats = {
        "reference": total_ref,
        "covered": covered,
        "gap_filled": len(filled),
        "descriptions_fetched": fetched,
        "descriptions_missing": missing,
        "seconds": elapsed,
    }
    log(
        f"SimplifyJobs Workday gap-fill done in {elapsed:.1f}s: "
        f"{covered}/{total_ref} covered, +{len(filled)} gap-filled "
        f"(jd_ok={fetched}, jd_missing={missing})"
    )
    return filled, stats


def load_workday_boards(
    boards_path: Path,
    *,
    scope: Scope,
    discover: bool = True,
) -> tuple[list[Board], list[SimplifyListing], dict[str, int]]:
    """Load Workday boards from the local registry and optionally merge discovered ones."""
    all_boards = load_boards(boards_path)
    workday_boards = [b for b in all_boards if b.provider == "workday"]
    initial_keys = {b.key for b in workday_boards}
    discovery_stats: dict[str, int] = {"registry_workday_boards": len(workday_boards)}
    simplify_workday_listings: list[SimplifyListing] = []

    if not discover:
        return workday_boards, simplify_workday_listings, discovery_stats

    simplify_started = time.monotonic()
    try:
        simplify = fetch_simplify(scope)
    except Exception as error:
        log(f"SimplifyJobs discovery skipped: {type(error).__name__}: {error}", "WARN")
        discovery_stats["simplify_failed"] = 1
    else:
        known = len(workday_boards)
        wd_from_simplify = [b for b in simplify.boards if b.provider == "workday"]
        simplify_workday_listings = [
            item for item in simplify.listings if item.platform == "workday"
        ]
        workday_boards = merge_boards(workday_boards, wd_from_simplify)
        discovery_stats["workday_boards_from_simplify"] = len(workday_boards) - known
        discovery_stats["simplify_workday_listings"] = len(simplify_workday_listings)
        discovery_stats["simplify_seconds"] = round(time.monotonic() - simplify_started)
        log(
            f"SimplifyJobs discovery done in {time.monotonic() - simplify_started:.1f}s: "
            f"+{len(workday_boards) - known} Workday boards, "
            f"{len(simplify_workday_listings)} Workday listings"
        )

    stapply_started = time.monotonic()
    try:
        stapply = collect_stapply_jobs(scope)
    except Exception as error:
        log(f"Stapply discovery skipped: {type(error).__name__}: {error}", "WARN")
        discovery_stats["stapply_failed"] = 1
    else:
        known = len(workday_boards)
        wd_from_stapply = [b for b in stapply.boards if b.provider == "workday"]
        workday_boards = merge_boards(workday_boards, wd_from_stapply)
        discovery_stats["workday_boards_from_stapply"] = len(workday_boards) - known
        discovery_stats["stapply_seconds"] = round(time.monotonic() - stapply_started)
        log(
            f"Stapply discovery done in {time.monotonic() - stapply_started:.1f}s: "
            f"+{len(workday_boards) - known} Workday boards"
        )

    new_boards = [b for b in workday_boards if b.key not in initial_keys]
    if new_boards:
        _append_boards_to_registry(boards_path, new_boards)
        discovery_stats["appended_to_registry"] = len(new_boards)
        log(f"Appended {len(new_boards)} newly discovered Workday boards to {boards_path}")

    return workday_boards, simplify_workday_listings, discovery_stats


def run_workday_collection(
    *,
    boards_path: Path = DEFAULT_BOARDS_PATH,
    out_dir: Path = DEFAULT_OUT_DIR,
    discover: bool = True,
    budget_seconds: float | None = None,
    include_new_grad: bool = False,
    log_file: Path | None = None,
    session_factory: Callable[[], Any] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Run one Workday-only collection and persist jobs, stats, and logs locally."""
    out_dir.mkdir(parents=True, exist_ok=True)
    default_log = out_dir / "logs" / f"{datetime.now().strftime('%Y-%m-%d_%H-%M')}.log"
    resolved_log = log_file if log_file is not None else default_log
    configure_log_file(resolved_log)

    started_at = datetime.now(UTC)
    started_mono = time.monotonic()
    scope = Scope(include_new_grad=include_new_grad)

    try:
        log(
            f"Workday collection started (boards={boards_path}, out={out_dir}, "
            f"discover={discover}, budget_seconds={budget_seconds})"
        )
        boards, simplify_workday_listings, discovery_stats = load_workday_boards(
            boards_path, scope=scope, discover=discover
        )
        pod_counts = Counter(host_key(board) for board in boards)
        log(
            f"Polling {len(boards)} Workday boards across {len(pod_counts)} pods: "
            + ", ".join(f"{pod}={count}" for pod, count in pod_counts.most_common())
        )

        collect_started = time.monotonic()
        deadline = collect_started + budget_seconds if budget_seconds is not None else None
        collected = collect_ats_jobs(
            boards,
            scope=scope,
            deadline=deadline,
            session_factory=session_factory,
            sleep=sleep,
            progress=log,
        )
        collect_seconds = round(time.monotonic() - collect_started, 2)

        gap_filled_jobs, gap_fill_stats = fill_simplify_workday_gaps(
            collected.jobs,
            simplify_workday_listings,
            session_factory=session_factory,
            sleep=sleep,
        )
        all_jobs_by_fp = {job.source_fingerprint: job for job in collected.jobs}
        for job in gap_filled_jobs:
            all_jobs_by_fp.setdefault(job.source_fingerprint, job)
        final_jobs = sorted(all_jobs_by_fp.values(), key=lambda job: job.source_fingerprint)

        jobs_path = out_dir / "jobs.jsonl.gz"
        result_path = out_dir / "result.json"
        _write_jobs_jsonl_gz(jobs_path, final_jobs)

        boards_ok = int(collected.stats.get("boards_ok", 0))
        boards_missing = int(collected.stats.get("boards_missing", 0))
        boards_failed = int(collected.stats.get("boards_failed", 0))
        boards_skipped = int(collected.stats.get("boards_skipped_deadline", 0))
        boards_polled = boards_ok + boards_missing + boards_failed
        rate_limited = int(collected.stats.get("rate_limited", 0))

        finished_at = datetime.now(UTC)
        total_seconds = round(time.monotonic() - started_mono, 2)
        summary: dict[str, Any] = {
            "started_at": started_at.isoformat(),
            "finished_at": finished_at.isoformat(),
            "duration_seconds": total_seconds,
            "collect_seconds": collect_seconds,
            "budget_seconds": budget_seconds,
            "boards_total": len(boards),
            "boards_polled": boards_polled,
            "boards_ok": boards_ok,
            "boards_missing": boards_missing,
            "boards_failed": boards_failed,
            "boards_skipped_deadline": boards_skipped,
            "jobs_collected": len(final_jobs),
            "jobs_from_boards": len(collected.jobs),
            "jobs_from_simplify_gap_fill": len(gap_filled_jobs),
            "rate_limit_cooldowns": rate_limited,
            "pods": dict(pod_counts.most_common()),
            "pod_stats": collected.pod_stats,
            "slowest_boards": collected.slowest_boards,
            "discovery": discovery_stats,
            "simplify_gap_fill": gap_fill_stats,
            "failed_boards": list(collected.failed_boards),
            "missing_boards": list(collected.missing_boards),
            "output_files": {
                "jobs": str(jobs_path),
                "result": str(result_path),
                "log": str(resolved_log),
            },
        }
        _write_json(result_path, summary)
        if collected.pod_stats:
            log("Per-pod summary (sorted by duration):")
            for pod, stats in collected.pod_stats.items():
                log(
                    f"  {pod}: {stats['duration_seconds']:.1f}s | "
                    f"ok={stats['boards_ok']}/{stats['boards_total']}, "
                    f"missing={stats['boards_missing']}, failed={stats['boards_failed']}, "
                    f"skipped={stats['boards_skipped_deadline']}, "
                    f"jobs={stats['jobs_kept']}, 429={stats['rate_limited']}"
                )
        if collected.slowest_boards:
            log("Slowest boards (top 10):")
            for item in collected.slowest_boards[:10]:
                log(
                    f"  {item['seconds']:.2f}s | {item['status']} | "
                    f"jobs={item['jobs']} | {item['board']}"
                )
        if collected.failed_boards:
            sample = collected.failed_boards[:20]
            log(
                f"Failed boards ({len(collected.failed_boards)} total, showing {len(sample)}):",
                "WARN",
            )
            for failure in sample:
                log(f"  {failure}", "WARN")
        log(
            f"Workday collection finished in {total_seconds:.1f}s "
            f"(collect={collect_seconds:.1f}s, gap_fill={gap_fill_stats['seconds']:.1f}s): "
            f"{len(final_jobs)} jobs (boards={len(collected.jobs)}, "
            f"simplify_gap_fill={len(gap_filled_jobs)}) from "
            f"{boards_polled}/{len(boards)} boards "
            f"(ok={boards_ok}, missing={boards_missing}, "
            f"failed={boards_failed}, skipped={boards_skipped}, "
            f"429_cooldowns={rate_limited}). Saved to {out_dir}"
        )
        return summary
    finally:
        configure_log_file(None)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="python -m workday_collector",
        description="Run standalone Workday job collection and save results locally.",
    )
    parser.add_argument(
        "--boards",
        type=Path,
        default=DEFAULT_BOARDS_PATH,
        help=f"Path to board registry JSON (default: {DEFAULT_BOARDS_PATH})",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=DEFAULT_OUT_DIR,
        help=f"Local directory for jobs.jsonl.gz, result.json, and workday.log (default: {DEFAULT_OUT_DIR})",
    )
    parser.add_argument(
        "--no-discover",
        action="store_true",
        help="Only poll Workday boards from --boards without fetching SimplifyJobs/Stapply.",
    )
    parser.add_argument(
        "--budget-seconds",
        type=float,
        default=None,
        help="Optional time budget in seconds (default: no timeout limit).",
    )
    parser.add_argument(
        "--include-new-grad",
        action="store_true",
        help="Include new-grad roles in addition to internships/co-ops.",
    )
    parser.add_argument(
        "--log-file",
        type=Path,
        default=None,
        help="Optional custom log file path (default: <out-dir>/logs/YYYY-MM-DD_HH-MM.log).",
    )
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    run_workday_collection(
        boards_path=args.boards,
        out_dir=args.out_dir,
        discover=not args.no_discover,
        budget_seconds=args.budget_seconds,
        include_new_grad=args.include_new_grad,
        log_file=args.log_file,
    )


if __name__ == "__main__":
    main()
