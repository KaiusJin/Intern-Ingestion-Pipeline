#!/usr/bin/env python3
"""Orchestrate one campaign: plan, collect every source, then persist, dedupe and enrich."""

from __future__ import annotations

import dataclasses
import json
import time
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from cloud.console import log
from cloud.ops.monitor import build_source_monitor, source_group
from cloud.pipeline.ingest import run_ingestion_pipeline
from cloud.sources.job_boards.details import fetch_descriptions
from cloud.sources.job_boards.simplify import SimplifyListing, gap_fill_jobs
from cloud.storage.jobs import DedupeTimings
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
    normalized_jobs: list[NormalizedJob],
    failures: list[str],
    query_stats: dict[str, int],
    monitor: dict[str, Any],
    batch_size: int,
    start_time: float,
    hard_failures: list[str] | None = None,
) -> CampaignResult:
    """Persist, dedupe and enrich collected records, then build the campaign result."""
    timings = DedupeTimings()
    persistence_started = time.monotonic()
    try:
        pipeline = await run_ingestion_pipeline(
            pool=database.pool,
            jobs=normalized_jobs,
            scraped_at=datetime.now(UTC),
            batch_size=batch_size,
            timings=timings,
        )
    except Exception as error:
        log(f"Campaign encountered fatal error: {error}", level="ERROR")
        raise
    outcomes, salary, term = pipeline["outcomes"], pipeline["salary"], pipeline["recruiting_term"]
    dedupe_seconds = timings.summary(time.monotonic() - persistence_started)
    log(
        f"Dedupe stage complete in {dedupe_seconds['total']:.1f}s: "
        + ", ".join(f"{key}={value}" for key, value in outcomes.items())
    )
    log(f"Dedupe timing (seconds): {json.dumps(dedupe_seconds)}")
    log(
        f"Salary stages complete: source={salary['structured']}, "
        f"regex={salary['regex']}, not_found={salary['not_found']}"
    )
    log(f"Recruiting term stages complete: regex={term['regex']}, not_found={term['not_found']}")

    duration = time.monotonic() - start_time
    status = "failed" if failures and not normalized_jobs else "partial" if failures else "success"
    final_jobs = Counter(source_group(job) for job in normalized_jobs)
    sources = dict(monitor.get("sources", {}))
    for source, count in final_jobs.items():
        sources[source] = {**sources.get(source, {}), "final_jobs": count}
    log(f"Collection campaign finished in {duration:.1f}s")
    return CampaignResult(
        completed_at=datetime.now(UTC),
        duration_seconds=duration,
        status=status,
        unique_jobs_collected=len(normalized_jobs),
        dedupe_seconds=dedupe_seconds,
        database_stats=outcomes,
        salary_stats=salary,
        recruiting_term_stats=term,
        query_stats=query_stats,
        failures=tuple(failures),
        hard_failures=tuple(hard_failures or ()),
        monitor={**monitor, "sources": sources},
    )
