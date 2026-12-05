"""Post-collection persistence: canonicalize, dedupe, enrich and write in batches."""

from __future__ import annotations

from collections import Counter
from datetime import datetime
from time import perf_counter
from typing import Any

from psycopg_pool import AsyncConnectionPool

from cloud.console import log
from cloud.storage.jobs import DedupeTimings, JobIngestionRepository
from ingestion_domain.jobs import canonical_job_from_normalized
from ingestion_domain.normalized_job import NormalizedJob


async def run_ingestion_pipeline(
    *,
    pool: AsyncConnectionPool,
    jobs: list[NormalizedJob],
    scraped_at: datetime,
    batch_size: int,
    timings: DedupeTimings | None = None,
) -> dict[str, Any]:
    """Canonicalize, deduplicate, finalize (classify/salary/term) and persist in batches.

    Returns the outcome counts and the salary / recruiting-term enrichment counts.
    """

    timings = timings or DedupeTimings()
    repository = JobIngestionRepository(pool, timings=timings)
    started = perf_counter()
    total = len(jobs)
    batches = (total + batch_size - 1) // batch_size
    log(f"Ingestion started: {total} records, {batches} batches of up to {batch_size}")
    outcomes: Counter[str] = Counter()
    structured_salaries = 0
    for offset in range(0, total, batch_size):
        batch_started = perf_counter()
        with timings.measure("normalize"):
            batch = [
                canonical_job_from_normalized(job, scraped_at=scraped_at)
                for job in jobs[offset : offset + batch_size]
            ]
        structured_salaries += sum(job.salary is not None for job in batch)
        persisted = await repository.ingest_batch(jobs=batch)
        outcomes.update(persisted)
        processed = offset + len(batch)
        log(
            f"Ingestion batch {offset // batch_size + 1}/{batches}: "
            f"processed={processed}/{total} ({100 * processed / total:.1f}%), "
            f"created={persisted['created']}, merged={persisted['merged']}, "
            f"updated={persisted['updated']}, unchanged={persisted['unchanged']}; "
            f"batch={perf_counter() - batch_started:.1f}s, "
            f"elapsed={perf_counter() - started:.1f}s"
        )
    enrichment = repository.enrichment_counts
    return {
        "outcomes": {
            key: outcomes[key] for key in ("created", "merged", "updated", "unchanged")
        },
        "salary": {
            "structured": structured_salaries,
            "regex": enrichment["salary_regex"],
            "not_found": enrichment["salary_not_found"],
        },
        "recruiting_term": {
            "regex": enrichment["term_regex"],
            "not_found": enrichment["term_not_found"],
        },
    }
