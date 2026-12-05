"""Transactional, idempotent job ingestion with indexed dedupe candidate lookup."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from enum import StrEnum
from time import perf_counter
from typing import Any
from uuid import UUID, uuid4

from psycopg import AsyncConnection, sql
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from cloud.location import format_location_display
from cloud.storage.deduplication import (
    CandidateJob,
    DedupeAction,
    choose_duplicate,
)
from ingestion_domain.classification import classify_job
from ingestion_domain.jobs import (
    CanonicalJobInput,
    normalize_canonical_job_description,
)
from ingestion_domain.normalization import hourly_salary
from ingestion_domain.recruiting_term import extract_recruiting_term_regex
from ingestion_domain.salary import extract_salary_from_description


class IngestionOutcome(StrEnum):
    CREATED = "created"
    MERGED = "merged"
    UPDATED = "updated"
    UNCHANGED = "unchanged"


@dataclass(frozen=True, slots=True)
class IngestionRun:
    internal_id: int


class DedupeTimings:
    """Client-side wall time for nonoverlapping phases of one ingestion run."""

    def __init__(self) -> None:
        self.seconds = dict.fromkeys(
            ("normalize", "locks", "source_lookup", "candidates", "writes", "bulk_refresh"), 0.0
        )

    @contextmanager
    def measure(self, phase: str) -> Iterator[None]:
        started = perf_counter()
        try:
            yield
        finally:
            self.seconds[phase] += perf_counter() - started

    def summary(self, elapsed: float) -> dict[str, float]:
        other = max(0.0, elapsed - sum(self.seconds.values()))
        return {
            k: round(v, 3) for k, v in {**self.seconds, "other": other, "total": elapsed}.items()
        }


class JobIngestionRepository:
    """Write path optimized for bounded batches, not one connection per row."""

    def __init__(self, pool: AsyncConnectionPool, timings: DedupeTimings | None = None) -> None:
        self.pool = pool
        self.timings = timings if timings is not None else DedupeTimings()
        self.enrichment_counts: Counter[str] = Counter()

    async def start_run(
        self,
        *,
        sources: list[str],
        query: dict[str, Any],
    ) -> IngestionRun:
        async with self.pool.connection() as connection:
            row = await (
                await connection.execute(
                    """
                    INSERT INTO ingestion_runs (
                        sources, query
                    )
                    VALUES (%s, %s)
                    RETURNING id
                    """,
                    (sources, Jsonb(query)),
                )
            ).fetchone()
        return IngestionRun(internal_id=row["id"])

    async def ingest_batch(
        self,
        *,
        run_id: int,
        jobs: Iterable[CanonicalJobInput],
        scraped_at: datetime,
    ) -> Counter[str]:
        """Ingest a bounded batch in one transaction.

        Callers should use batches of roughly 100-500 jobs. Exact identities use
        unique bytea indexes; fuzzy scoring only sees at most 25 blocked candidates.
        """

        batch_jobs = list(jobs)
        counts: Counter[str] = Counter()
        if not batch_jobs:
            return counts
        async with self.pool.connection() as connection, connection.transaction():
            # Lock the whole batch in one globally ordered request, before reads.
            lock_keys = sorted(
                {
                    advisory_key(bytes.fromhex(value))
                    for job in batch_jobs
                    for value in (
                        job.source.source_fingerprint,
                        job.dedupe.block_key,
                        job.dedupe.direct_url_hash,
                    )
                    if value
                }
            )
            with self.timings.measure("locks"):
                await connection.execute(
                    "SELECT pg_advisory_xact_lock(key) "
                    "FROM (SELECT unnest(%s::bigint[]) AS key ORDER BY key) locks",
                    (lock_keys,),
                )
            occurrences = Counter(job.source.source_fingerprint for job in batch_jobs)
            with self.timings.measure("bulk_refresh"):
                skipped_fingerprints = await self._skip_existing_sources(
                    connection,
                    jobs=[
                        job for job in batch_jobs if occurrences[job.source.source_fingerprint] == 1
                    ],
                )
            counts[IngestionOutcome.UNCHANGED.value] += len(skipped_fingerprints)
            pending = [
                job
                for job in batch_jobs
                if job.source.source_fingerprint not in skipped_fingerprints
            ]
            if pending:
                counts.update(
                    await self._ingest_changed_batch(
                        connection, jobs=pending, scraped_at=scraped_at
                    )
                )
            await connection.execute(
                """
                UPDATE ingestion_runs
                SET fetched_count = fetched_count + %s,
                    created_count = created_count + %s,
                    merged_count = merged_count + %s,
                    updated_count = updated_count + %s,
                    unchanged_count = unchanged_count + %s
                WHERE id = %s
                """,
                (
                    sum(counts.values()),
                    counts[IngestionOutcome.CREATED.value],
                    counts[IngestionOutcome.MERGED.value],
                    counts[IngestionOutcome.UPDATED.value],
                    counts[IngestionOutcome.UNCHANGED.value],
                    run_id,
                ),
            )
        return counts

    async def _skip_existing_sources(
        self,
        connection: AsyncConnection,
        *,
        jobs: list[CanonicalJobInput],
    ) -> set[str]:
        """Return already-ingested fingerprints that do not need a missing-JD backfill."""

        if not jobs:
            return set()
        fingerprints = [bytes.fromhex(job.source.source_fingerprint) for job in jobs]
        has_descriptions = [bool((job.description or "").strip()) for job in jobs]
        rows = await (
            await connection.execute(
                """
                WITH incoming(source_fingerprint, has_description) AS (
                    SELECT * FROM unnest(%s::bytea[], %s::boolean[])
                )
                SELECT encode(js.source_fingerprint, 'hex') AS source_fingerprint
                FROM job_sources js
                JOIN jobs j ON j.id = js.job_id
                JOIN incoming ON incoming.source_fingerprint = js.source_fingerprint
                WHERE NOT incoming.has_description
                   OR (j.description IS NOT NULL AND btrim(j.description) <> '')
                """,
                (fingerprints, has_descriptions),
            )
        ).fetchall()
        return {row["source_fingerprint"] for row in rows}

    async def finish_run(
        self,
        run_id: int,
        *,
        failed_count: int = 0,
        error_summary: str | None = None,
        partial: bool = False,
    ) -> None:
        async with self.pool.connection() as connection:
            await connection.execute(
                """
                UPDATE ingestion_runs
                SET status = CASE
                        WHEN %s > 0 AND fetched_count = 0 THEN 3
                        WHEN %s OR %s > 0 THEN 2
                        ELSE 1
                    END,
                    finished_at = now(),
                    failed_count = failed_count + %s,
                    error_summary = %s
                WHERE id = %s
                """,
                (
                    failed_count,
                    partial,
                    failed_count,
                    failed_count,
                    error_summary,
                    run_id,
                ),
            )

    async def _ingest_changed_batch(
        self,
        connection: AsyncConnection,
        *,
        jobs: list[CanonicalJobInput],
        scraped_at: datetime,
    ) -> Counter[str]:
        with self.timings.measure("source_lookup"):
            sources = await (
                await connection.execute(
                    "SELECT * FROM job_sources WHERE source_fingerprint = ANY(%s::bytea[]) "
                    "ORDER BY id FOR UPDATE",
                    ([bytes.fromhex(job.source.source_fingerprint) for job in jobs],),
                )
            ).fetchall()
        sources = {bytes(row["source_fingerprint"]).hex(): row for row in sources}
        with self.timings.measure("candidates"):
            # Fetch only the batch's indexed blocks/direct URLs and known sources.
            # Load complete blocks so changes earlier in the batch are visible to
            # later decisions; scoring still uses 10 direct + 25 blocked candidates.
            records = await (
                await connection.execute(
                    """
                SELECT j.*, ARRAY(
                    SELECT encode(s.direct_url_hash, 'hex') FROM job_sources s
                    WHERE s.job_id = j.id AND s.direct_url_hash IS NOT NULL
                ) AS direct_url_hashes
                FROM jobs j
                WHERE j.id = ANY(%s::bigint[]) OR (
                    j.dedupe_block_key = ANY(%s::bytea[]) OR j.id IN (
                        SELECT job_id FROM job_sources
                        WHERE direct_url_hash = ANY(%s::bytea[])
                    )
                )
                ORDER BY j.id FOR UPDATE OF j
                """,
                    (
                        list({row["job_id"] for row in sources.values()}),
                        list({bytes.fromhex(job.dedupe.block_key) for job in jobs}),
                        list(
                            {
                                bytes.fromhex(job.dedupe.direct_url_hash)
                                for job in jobs
                                if job.dedupe.direct_url_hash
                            }
                        ),
                    ),
                )
            ).fetchall()
        records = {row["id"]: row for row in records}
        for row in records.values():
            row["direct_url_hashes"] = Counter(row["direct_url_hashes"])
        changed_jobs: set[int] = set()
        needs_finalize: set[int] = set()
        changed_sources: set[str] = set()
        counts: Counter[str] = Counter()
        for incoming in jobs:
            fingerprint = incoming.source.source_fingerprint
            source = sources.get(fingerprint)
            persisted = normalize_canonical_job_description(incoming)
            if source is not None:
                job_id = source["job_id"]
                current = records[job_id]
                needs_jd = not (current["description"] or "").strip() and bool(
                    (persisted.description or "").strip()
                )
                if not needs_jd:
                    counts[IngestionOutcome.UNCHANGED.value] += 1
                    continue
                backfill_missing_description(current, persisted)
                needs_finalize.add(job_id)
                outcome = IngestionOutcome.UPDATED
            else:
                with self.timings.measure("candidates"):
                    decision = choose_duplicate(incoming, batch_candidates(incoming, records))
                if decision.action is DedupeAction.MERGE:
                    job_id = decision.candidate_job_id
                    current = records[job_id]
                    if refresh_canonical_fields(current, persisted, scraped_at):
                        needs_finalize.add(job_id)
                    outcome = IngestionOutcome.MERGED
                else:
                    # Temporary IDs let later records dedupe against this new job
                    # before a single bulk INSERT assigns the real database IDs.
                    job_id = -(len(changed_jobs) + 1)
                    current = records[job_id] = {
                        **job_values(persisted, scraped_at),
                        "id": job_id,
                        "job_id": uuid4(),
                        "direct_url_hashes": Counter(),
                    }
                    needs_finalize.add(job_id)
                    outcome = IngestionOutcome.CREATED
                current["source_count"] += 1
                source = sources[fingerprint] = {
                    "id": None,
                    "job_id": job_id,
                    "source": incoming.source.source,
                    "source_job_id": incoming.source.source_job_id,
                    "source_fingerprint": bytes.fromhex(fingerprint),
                    "first_seen_at": incoming.first_seen_at,
                    "last_seen_at": scraped_at,
                }
            if incoming.dedupe.direct_url_hash:
                current["direct_url_hashes"][incoming.dedupe.direct_url_hash] += 1
            source.update(
                {
                    "source_url": incoming.source.source_url,
                    "direct_url": incoming.source.direct_url,
                    "direct_url_hash": hex_bytes(incoming.dedupe.direct_url_hash),
                    "last_seen_at": latest(source["last_seen_at"], scraped_at),
                }
            )
            changed_jobs.add(job_id)
            changed_sources.add(fingerprint)
            counts[outcome.value] += 1

        for key in sorted(needs_finalize):
            sal_status, term_status = finalize_canonical_job(records[key])
            if sal_status:
                self.enrichment_counts[f"salary_{sal_status}"] += 1
            if term_status:
                self.enrichment_counts[f"term_{term_status}"] += 1

        with self.timings.measure("writes"):
            new_jobs = [records[key] for key in sorted(changed_jobs, reverse=True) if key < 0]
            inserted = await insert_rows(
                connection,
                "jobs",
                [{"job_id": row["job_id"], **project(row, JOB_FIELDS)} for row in new_jobs],
                returning=("id", "job_id"),
            )
            by_job_id = {row["job_id"]: row["id"] for row in inserted}
            job_ids = {row["id"]: by_job_id[row["job_id"]] for row in new_jobs}
            await update_rows(
                connection,
                "jobs",
                [
                    {"id": key, **project(records[key], JOB_FIELDS)}
                    for key in sorted(changed_jobs)
                    if key > 0
                ],
            )
            pending_sources = [sources[key] for key in sorted(changed_sources)]
            for row in pending_sources:
                row["job_id"] = job_ids.get(row["job_id"], row["job_id"])
            await insert_rows(
                connection,
                "job_sources",
                [project(row, SOURCE_FIELDS) for row in pending_sources if row["id"] is None],
            )
            await update_rows(
                connection,
                "job_sources",
                [
                    {"id": row["id"], **project(row, SOURCE_FIELDS)}
                    for row in pending_sources
                    if row["id"] is not None
                ],
            )
        return counts


SOURCE_OWNED_JOB_FIELDS = [
    "title",
    "title_normalized",
    "company_name",
    "company_normalized",
    "location_text",
    "city",
    "region_code",
    "country_code",
    "location_normalized",
    "date_posted",
    "published_sort_at",
    "description",
    "description_hash",
    "work_mode",
    "salary_min",
    "salary_max",
]
JOB_FIELDS = SOURCE_OWNED_JOB_FIELDS + [
    "job_category",
    "job_subcategories",
    "skill_tags",
    "recruiting_season",
    "recruiting_year",
    "dedupe_block_key",
    "first_seen_at",
    "last_seen_at",
    "source_count",
]
SOURCE_FIELDS = [
    "job_id",
    "source",
    "source_job_id",
    "source_url",
    "direct_url",
    "direct_url_hash",
    "source_fingerprint",
    "first_seen_at",
    "last_seen_at",
]


def project(row: dict[str, Any], columns: list[str]) -> dict[str, Any]:
    return {name: row[name] for name in columns}


def latest(left, right):
    return max(value for value in (left, right) if value is not None) if left or right else None


def job_values(incoming: CanonicalJobInput, scraped_at: datetime) -> dict[str, Any]:
    salary = incoming.salary
    return {
        "title": incoming.title,
        "title_normalized": incoming.title_normalized,
        "company_name": incoming.company.name,
        "company_normalized": incoming.company.normalized_name,
        "location_text": format_location_display(incoming.location),
        "city": incoming.location.city,
        "region_code": incoming.location.region_code,
        "country_code": incoming.location.country_code,
        "location_normalized": incoming.location.normalized,
        "work_mode": incoming.work_mode.value,
        "job_category": incoming.job_category.value,
        "job_subcategories": incoming.job_subcategories,
        "skill_tags": incoming.skill_tags,
        "date_posted": incoming.date_posted,
        "published_sort_at": incoming.published_sort_at,
        "description": incoming.description,
        "description_hash": hex_bytes(incoming.dedupe.description_hash),
        "salary_min": salary.minimum if salary else None,
        "salary_max": salary.maximum if salary else None,
        "recruiting_season": None,
        "recruiting_year": None,
        "dedupe_block_key": bytes.fromhex(incoming.dedupe.block_key),
        "first_seen_at": incoming.first_seen_at,
        "last_seen_at": scraped_at,
        "source_count": 0,
    }


_LOCATION_FIELDS = (
    "location_text",
    "city",
    "region_code",
    "country_code",
    "location_normalized",
)


_SALARY_FIELDS = ("salary_min", "salary_max")


def _location_specificity(row: dict[str, Any]) -> tuple[int, int, int, int, int]:
    """Rank complete locations atomically: city > region > country > Remote > empty."""
    return (
        int(bool(row.get("city"))),
        int(bool(row.get("region_code"))),
        int(bool(row.get("country_code"))),
        int(row.get("location_normalized") == "remote"),
        int(bool(row.get("location_normalized") or row.get("location_text"))),
    )


def backfill_missing_description(
    current: dict[str, Any], incoming: CanonicalJobInput
) -> None:
    """Fill a missing JD once without touching other canonical fields."""
    current["description"] = incoming.description
    current["description_hash"] = hex_bytes(incoming.dedupe.description_hash)
    if current["work_mode"] == "unknown":
        current["work_mode"] = incoming.work_mode.value


def refresh_canonical_fields(
    current: dict[str, Any], incoming: CanonicalJobInput, scraped_at: datetime
) -> bool:
    """Apply merge rules in memory; return True when content changed and needs finalization."""
    values = job_values(incoming, scraped_at)
    content_changed = False
    if (len(incoming.description or ""), incoming.description or "") > (
        len(current["description"] or ""),
        current["description"] or "",
    ):
        current["description"] = incoming.description
        current["description_hash"] = values["description_hash"]
        content_changed = True
    if _location_specificity(values) > _location_specificity(current):
        for key in _LOCATION_FIELDS:
            current[key] = values[key]
        content_changed = True
    if (
        current["salary_min"] is None
        and current["salary_max"] is None
        and (values["salary_min"] is not None or values["salary_max"] is not None)
    ):
        for key in _SALARY_FIELDS:
            current[key] = values[key]
    if current["work_mode"] == "unknown" and values["work_mode"] != "unknown":
        current["work_mode"] = values["work_mode"]
        content_changed = True
    current.update(
        {
            "last_seen_at": latest(current["last_seen_at"], scraped_at),
        }
    )
    return content_changed


def finalize_canonical_job(row: dict[str, Any]) -> tuple[str | None, str | None]:
    """Run classification, salary regex and recruiting-term regex once before writing."""
    classification = classify_job(
        title=row["title"],
        description=row["description"],
    )
    row.update(
        {
            "job_category": classification.job_category.value,
            "job_subcategories": classification.job_subcategories,
            "skill_tags": classification.skill_tags,
        }
    )

    salary_status: str | None = None
    if row["salary_min"] is None and row["salary_max"] is None and row["description"]:
        extracted = extract_salary_from_description(
            row["description"], country_code=row["country_code"]
        )
        if extracted is not None:
            row.update(
                {
                    "salary_min": hourly_salary(extracted.minimum, extracted.interval),
                    "salary_max": hourly_salary(extracted.maximum, extracted.interval),
                }
            )
            salary_status = "regex"
        else:
            salary_status = "not_found"

    term_status: str | None = None
    if row.get("recruiting_season") is None or row.get("recruiting_year") is None:
        term = extract_recruiting_term_regex(row["title"], row["description"])
        if term is not None:
            row["recruiting_season"] = term.season
            row["recruiting_year"] = term.year
            term_status = "regex"
        else:
            term_status = "not_found"

    return salary_status, term_status


def batch_candidates(incoming: CanonicalJobInput, records: dict[int, dict]) -> list[CandidateJob]:
    active = list(records.values())
    direct = [
        row for row in active if row["direct_url_hashes"][incoming.dedupe.direct_url_hash] > 0
    ][:10]
    blocked = [
        row
        for row in active
        if bytes(row["dedupe_block_key"]).hex() == incoming.dedupe.block_key
        and (
            incoming.date_posted is None
            or row["date_posted"] is None
            or abs((row["date_posted"] - incoming.date_posted).days) <= 60
        )
    ]
    # Negative temporary IDs sort as newly inserted IDs, newest first.
    blocked.sort(
        key=lambda row: (
            abs((row["date_posted"] - incoming.date_posted).days)
            if row["date_posted"] and incoming.date_posted
            else 0,
            (0, row["id"]) if row["id"] < 0 else (1, -row["id"]),
        )
    )
    selected = {row["id"]: row for row in [*direct, *blocked[:25]]}
    return [
        CandidateJob(
            job_id=row["id"],
            title_normalized=row["title_normalized"],
            company_normalized=row["company_normalized"],
            location_normalized=row["location_normalized"],
            work_mode=row["work_mode"],
            date_posted=row["date_posted"],
            description=row["description"][:12000] if row["description"] else row["description"],
            description_hash=bytes(row["description_hash"]).hex()
            if row["description_hash"]
            else None,
            direct_url_hashes=frozenset(
                key for key, count in row["direct_url_hashes"].items() if count > 0
            ),
        )
        for row in selected.values()
    ]


def json_default(value):
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, (bytes, memoryview)):
        return "\\x" + bytes(value).hex()
    if isinstance(value, (Decimal, UUID)):
        return str(value)
    raise TypeError(f"Cannot serialize {type(value).__name__}")


def row_payload(rows: list[dict]) -> Jsonb:
    return Jsonb(rows, dumps=lambda value: json.dumps(value, default=json_default))


async def insert_rows(
    connection: AsyncConnection, table: str, rows: list[dict], *, returning: tuple[str, ...] = ()
) -> list[dict]:
    if not rows:
        return []
    columns = sql.SQL(", ").join(map(sql.Identifier, rows[0]))
    query = sql.SQL(
        "INSERT INTO {table} ({columns}) "
        "SELECT {columns} FROM jsonb_populate_recordset(NULL::{table}, %s)"
    ).format(table=sql.Identifier(table), columns=columns)
    if returning:
        query += sql.SQL(" RETURNING ") + sql.SQL(", ").join(map(sql.Identifier, returning))
    result = await connection.execute(query, (row_payload(rows),))
    return await result.fetchall() if returning else []


async def update_rows(connection: AsyncConnection, table: str, rows: list[dict]) -> None:
    if not rows:
        return
    assignments = sql.SQL(", ").join(
        sql.SQL("{name} = incoming.{name}").format(name=sql.Identifier(name))
        for name in rows[0]
        if name != "id"
    )
    await connection.execute(
        sql.SQL(
            "UPDATE {table} target SET {assignments}, updated_at = now() "
            "FROM jsonb_populate_recordset(NULL::{table}, %s) incoming "
            "WHERE target.id = incoming.id"
        ).format(table=sql.Identifier(table), assignments=assignments),
        (row_payload(rows),),
    )


def advisory_key(value: bytes) -> int:
    return int.from_bytes(value[:8], byteorder="big", signed=True)


def hex_bytes(value: str | None) -> bytes | None:
    return bytes.fromhex(value) if value else None
