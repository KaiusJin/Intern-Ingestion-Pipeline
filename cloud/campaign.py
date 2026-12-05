#!/usr/bin/env python3
"""Orchestrate one campaign: plan, collect every source, then persist, dedupe and enrich."""

from __future__ import annotations

import dataclasses
import json
import os
import time
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from cloud.console import log
from cloud.ops.monitor import build_source_monitor, source_group
from cloud.pipeline.ingest import run_ingestion_pipeline
from cloud.sources.job_boards.details import fetch_descriptions
from cloud.sources.job_boards.simplify import SimplifyListing, gap_fill_jobs
from cloud.storage.jobs import DedupeTimings, JobIngestionRepository
from ingestion_domain.db import Database
from ingestion_domain.normalized_job import NormalizedJob


@dataclass(frozen=True, slots=True)
class CampaignResult:
    """Structured collection result used by the cloud publisher."""

    completed_at: datetime
    duration_seconds: float
    status: str
    unique_jobs_collected: int
    database_stats: dict[str, int]
    salary_stats: dict[str, int]
    recruiting_term_stats: dict[str, int]
    query_stats: dict[str, int]
    failures: tuple[str, ...]
    dedupe_seconds: dict[str, float] = dataclasses.field(default_factory=dict)
    # Operator report: per-source counts, timings and SimplifyJobs coverage.
    monitor: dict[str, Any] = dataclasses.field(default_factory=dict)
    # Failures that make the workflow red (a shard or discovery produced nothing).
    # Everything else in ``failures`` is soft: shown on the ops page as a warning.
    hard_failures: tuple[str, ...] = ()

    def payload(self) -> dict[str, Any]:
        return {
            "completed_at": self.completed_at.isoformat(),
            "duration_seconds": round(self.duration_seconds, 2),
            "status": self.status,
            "unique_jobs_collected": self.unique_jobs_collected,
            "database_stats": dict(self.database_stats),
            "dedupe_seconds": self.dedupe_seconds,
            "salary_stats": dict(self.salary_stats),
            "recruiting_term_stats": dict(self.recruiting_term_stats),
            "query_stats": dict(self.query_stats),
            "monitor": self.monitor,
            "failure_count": len(self.failures),
            "failures": list(self.failures),
            "hard_failures": list(self.hard_failures),
        }


def describe_gap_fill(
    fill: list[NormalizedJob], budget_seconds: float, query_stats: dict[str, int]
) -> list[NormalizedJob]:
    started = time.monotonic()
    result = fetch_descriptions([job.source_url for job in fill], budget_seconds=budget_seconds)
    query_stats.update({f"simplify_detail_{k}": int(v) for k, v in result.stats.items()})
    log(
        f"SimplifyJobs gap-fill descriptions: {result.stats['found']}/{len(fill)} found "
        f"in {time.monotonic() - started:.0f}s"
    )
    return [
        job.model_copy(update={"description": result.descriptions[job.source_url]})
        if job.source_url in result.descriptions
        else job
        for job in fill
    ]


@dataclass(frozen=True, slots=True)
class SweepInfo:
    number: int
    mode: str
    hours_old: int | None


def simplify_gap_fill(
    normalized_jobs: list[NormalizedJob],
    simplify_listings: list[SimplifyListing],
    query_stats: dict[str, int],
    *,
    detail_budget_seconds: float = 600.0,
) -> tuple[list[NormalizedJob], dict[str, Any]]:
    """(gap-fill jobs with descriptions, source monitor measured before the fill)."""
    monitor = build_source_monitor(normalized_jobs, simplify_listings)
    if not simplify_listings:
        return [], monitor
    # Workday gap-fill and JD fetching happen on CSC; skip Workday listings here.
    non_workday_listings = [item for item in simplify_listings if item.platform != "workday"]
    fill = gap_fill_jobs(non_workday_listings, normalized_jobs)
    if fill and detail_budget_seconds > 0:
        fill = describe_gap_fill(fill, detail_budget_seconds, query_stats)
    query_stats["simplify_gap_fill_jobs"] = len(fill)
    monitor["simplify_gap_fill_jobs"] = len(fill)
    log(
        "SimplifyJobs coverage before gap fill: "
        f"{monitor['coverage']['covered']}/{monitor['coverage']['reference']}; "
        f"added {len(fill)} gap-fill jobs"
    )
    return fill, monitor


async def persist_collection(
    database: Database,
    *,
    config_path: Path,
    plan_count: int,
    sweep: SweepInfo,
    normalized_jobs: list[NormalizedJob],
    failures: list[str],
    query_stats: dict[str, int],
    monitor: dict[str, Any],
    batch_size: int,
    start_time: float,
    hard_failures: list[str] | None = None,
) -> CampaignResult:
    """Persist, dedupe and enrich collected records, then build the campaign result."""
    hard_failures = list(hard_failures or [])
    repository: JobIngestionRepository | None = None
    run_record = None
    counts: Counter[str] = Counter()
    sweep_number, sweep_mode, hours_old = sweep.number, sweep.mode, sweep.hours_old
    try:
        repository = JobIngestionRepository(database.pool)
        sources = sorted({job.source for job in normalized_jobs})
        run_record = await repository.start_run(
            sources=sources,
            query={
                "campaign": config_path.name,
                "plan_count": plan_count,
                "sweep_number": sweep_number,
                "sweep_mode": sweep_mode,
                "recent_hours": hours_old,
            },
        )
        scraped_at = datetime.now(UTC)
        timings = DedupeTimings()
        dedupe_seconds: dict[str, float] = {}

        def log_persistence(persisted: Counter[str]) -> None:
            elapsed = time.monotonic() - persistence_started
            dedupe_seconds.update(timings.summary(elapsed))
            log(
                f"Dedupe stage complete in {elapsed:.1f}s: created={persisted['created']}, "
                f"merged={persisted['merged']}, updated={persisted['updated']}, "
                f"unchanged={persisted['unchanged']}"
            )
            log(f"Dedupe timing (seconds): {json.dumps(dedupe_seconds)}")

        persistence_started = time.monotonic()
        pipeline = await run_ingestion_pipeline(
            pool=database.pool,
            run_id=run_record.internal_id,
            jobs=normalized_jobs,
            scraped_at=scraped_at,
            batch_size=batch_size,
            outcomes=counts,
            timings=timings,
            after_persist=log_persistence,
        )

        # Stages 3 and 4: deterministic post-deduplication enrichment
        salary = pipeline.salary
        log(
            f"Salary stages complete: source={salary.structured}, "
            f"regex={salary.regex}, not_found={salary.not_found}, failed={salary.failed}"
        )

        term = pipeline.recruiting_term
        log(
            f"Recruiting term stages complete: regex={term.regex}, "
            f"not_found={term.not_found}, failed={term.failed}"
        )

        await repository.finish_run(
            run_record.internal_id,
            failed_count=len(failures),
            error_summary="\n".join(failures)[:2000] or None,
            partial=bool(failures),
        )
        duration = time.monotonic() - start_time
        result_status = (
            "failed" if failures and not normalized_jobs else "partial" if failures else "success"
        )
        result = CampaignResult(
            completed_at=datetime.now(UTC),
            duration_seconds=duration,
            status=result_status,
            unique_jobs_collected=len(normalized_jobs),
            dedupe_seconds=dedupe_seconds,
            database_stats={
                "created": counts["created"],
                "merged": counts["merged"],
                "updated": counts["updated"],
                "unchanged": counts["unchanged"],
            },
            salary_stats={
                "structured": salary.structured,
                "regex": salary.regex,
                "not_found": salary.not_found,
                "failed": salary.failed,
            },
            recruiting_term_stats={
                "regex": term.regex,
                "not_found": term.not_found,
                "failed": term.failed,
            },
            query_stats=query_stats,
            failures=tuple(failures),
            hard_failures=tuple(hard_failures),
            monitor={
                **monitor,
                "sources": {
                    **monitor.get("sources", {}),
                    **{
                        source: {**monitor.get("sources", {}).get(source, {}), "final_jobs": n}
                        for source, n in Counter(
                            source_group(job) for job in normalized_jobs
                        ).items()
                    },
                },
            },
        )
        summary_path = Path(os.getenv("WCFI_LOG_DIR", "logs")) / "campaign_summary_latest.json"
        summary_path.parent.mkdir(parents=True, exist_ok=True)
        summary_path.write_text(json.dumps(result.payload(), indent=2), encoding="utf-8")
        log(f"Collection campaign finished in {duration:.1f}s. Summary written to {summary_path}")
        return result
    except Exception as error:
        if repository is not None and run_record is not None:
            await repository.finish_run(
                run_record.internal_id,
                failed_count=max(1, len(failures)),
                error_summary=str(error)[:2000],
                partial=bool(counts),
            )
        log(f"Campaign encountered fatal error: {error}", level="ERROR")
        raise
