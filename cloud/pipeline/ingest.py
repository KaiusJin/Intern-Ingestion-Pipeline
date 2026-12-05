"""Shared post-collection persistence and enrichment pipeline."""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from time import perf_counter

from psycopg_pool import AsyncConnectionPool

from cloud.console import log
from cloud.storage.jobs import DedupeTimings, JobIngestionRepository
from ingestion_domain.jobs import canonical_job_from_normalized
from ingestion_domain.normalized_job import NormalizedJob


@dataclass(frozen=True, slots=True)
class SalaryEnrichmentStats:
    structured: int = 0
    regex: int = 0
    not_found: int = 0
    failed: int = 0


@dataclass(frozen=True, slots=True)
class RecruitingTermEnrichmentStats:
    regex: int = 0
    not_found: int = 0
    failed: int = 0


@dataclass(frozen=True, slots=True)
class IngestionPipelineReport:
    outcomes: Counter[str]
    salary: SalaryEnrichmentStats
    recruiting_term: RecruitingTermEnrichmentStats


async def run_ingestion_pipeline(
    *,
    pool: AsyncConnectionPool,
    run_id: int,
    jobs: list[NormalizedJob],
    scraped_at: datetime,
    batch_size: int,
    outcomes: Counter[str] | None = None,
    timings: DedupeTimings | None = None,
    after_persist: Callable[[Counter[str]], None] | None = None,
) -> IngestionPipelineReport:
    """Canonicalize, deduplicate, finalize (classify/salary/term) and persist in batches."""

    if timings is None:
        timings = DedupeTimings()
    repository = JobIngestionRepository(pool, timings=timings)
    started = perf_counter()
    total = len(jobs)
    batches = (total + batch_size - 1) // batch_size
    log(f"Ingestion started: {total} records, {batches} batches of up to {batch_size}")
    structured_salaries = 0
    pipeline_outcomes = outcomes if outcomes is not None else Counter()
    for offset in range(0, total, batch_size):
        batch_started = perf_counter()
        with timings.measure("normalize"):
            batch = [
                await asyncio.to_thread(
                    canonical_job_from_normalized, job, scraped_at=scraped_at, classify=False
                )
                for job in jobs[offset : offset + batch_size]
            ]
        structured_salaries += sum(job.salary is not None for job in batch)
        persisted = await repository.ingest_batch(run_id=run_id, jobs=batch, scraped_at=scraped_at)
        pipeline_outcomes.update(persisted)
        processed = offset + len(batch)
        elapsed = perf_counter() - started
        log(
            f"Ingestion batch {offset // batch_size + 1}/{batches}: "
            f"processed={processed}/{total} ({100 * processed / total:.1f}%), "
            f"created={persisted['created']}, merged={persisted['merged']}, "
            f"updated={persisted['updated']}, unchanged={persisted['unchanged']}; "
            f"batch={perf_counter() - batch_started:.1f}s, elapsed={elapsed:.1f}s"
        )
    if after_persist is not None:
        after_persist(pipeline_outcomes)

    enrichment = getattr(repository, "enrichment_counts", Counter())
    salary = SalaryEnrichmentStats(
        structured=structured_salaries,
        regex=enrichment["salary_regex"],
        not_found=enrichment["salary_not_found"],
        failed=0,
    )
    recruiting_term = RecruitingTermEnrichmentStats(
        regex=enrichment["term_regex"],
        not_found=enrichment["term_not_found"],
        failed=0,
    )
    return IngestionPipelineReport(
        outcomes=pipeline_outcomes,
        salary=salary,
        recruiting_term=recruiting_term,
    )
