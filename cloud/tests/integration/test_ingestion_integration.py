"""Integration tests for run_ingestion_pipeline + JobIngestionRepository."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

from psycopg import sql
from psycopg.types.json import Jsonb

from cloud.location import parse_location
from cloud.pipeline.ingest import run_ingestion_pipeline
from cloud.storage import jobs as storage_jobs
from ingestion_domain.normalized_job import (
    NormalizedJob,
    Salary,
    WorkMode,
    build_source_fingerprint,
)


class _FakeResult:
    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self._rows = rows or []

    async def fetchall(self) -> list[dict[str, Any]]:
        return list(self._rows)


class FakePostgresPool:
    """Minimal stateful in-memory Postgres emulator for JobIngestionRepository."""

    def __init__(self) -> None:
        self.jobs: dict[int, dict[str, Any]] = {}
        self.job_sources: dict[int, dict[str, Any]] = {}
        self.runs: dict[int, dict[str, int]] = {}
        self.write_queries: list[str] = []
        self._next_job_id = 1
        self._next_source_id = 1

    def _query_text(self, query: Any) -> str:
        if isinstance(query, sql.Composable):
            return query.as_string(None)
        return str(query)

    @asynccontextmanager
    async def connection(self):
        yield _FakeConnection(self)


class _FakeConnection:
    def __init__(self, db: FakePostgresPool) -> None:
        self._db = db

    @asynccontextmanager
    async def transaction(self):
        yield

    async def execute(self, query: Any, params: tuple[Any, ...] = ()) -> _FakeResult:
        text = self._db._query_text(query)
        upper = " ".join(text.split()).upper()

        if "PG_ADVISORY_XACT_LOCK" in upper:
            return _FakeResult()

        if "WITH INCOMING(SOURCE_FINGERPRINT, HAS_DESCRIPTION)" in upper:
            fps, has_descs = params
            by_fp = {bytes(s["source_fingerprint"]): s for s in self._db.job_sources.values()}
            skipped = []
            for fp, has_desc in zip(fps, has_descs, strict=True):
                src = by_fp.get(bytes(fp))
                if src is None:
                    continue
                job = self._db.jobs[src["job_id"]]
                if (not has_desc) or bool((job.get("description") or "").strip()):
                    skipped.append({"source_fingerprint": bytes(fp).hex()})
            return _FakeResult(skipped)

        if upper.startswith("SELECT * FROM JOB_SOURCES WHERE SOURCE_FINGERPRINT = ANY"):
            wanted = {bytes(fp) for fp in params[0]}
            rows = [
                dict(s)
                for s in sorted(self._db.job_sources.values(), key=lambda r: r["id"])
                if bytes(s["source_fingerprint"]) in wanted
            ]
            return _FakeResult(rows)

        if "FROM JOBS J" in upper and "DIRECT_URL_HASHES" in upper:
            known_ids = set(params[0])
            block_keys = {bytes(k) for k in params[1]}
            direct_hashes = {bytes(h) for h in params[2]}
            direct_job_ids = {
                s["job_id"]
                for s in self._db.job_sources.values()
                if s.get("direct_url_hash") and bytes(s["direct_url_hash"]) in direct_hashes
            }
            out = []
            for job_id, job in sorted(self._db.jobs.items()):
                matched = job_id in known_ids or (
                    bytes(job["dedupe_block_key"]) in block_keys or job_id in direct_job_ids
                )
                if matched:
                    row = dict(job)
                    row["direct_url_hashes"] = [
                        bytes(s["direct_url_hash"]).hex()
                        for s in self._db.job_sources.values()
                        if s["job_id"] == job_id and s.get("direct_url_hash")
                    ]
                    out.append(row)
            return _FakeResult(out)

        if upper.startswith("UPDATE INGESTION_RUNS"):
            fetched, created, merged, updated, unchanged, run_id = params
            run = self._db.runs.setdefault(
                run_id, {"fetched": 0, "created": 0, "merged": 0, "updated": 0, "unchanged": 0}
            )
            run["fetched"] += fetched
            run["created"] += created
            run["merged"] += merged
            run["updated"] += updated
            run["unchanged"] += unchanged
            return _FakeResult()

        if upper.startswith("INSERT INTO"):
            self._db.write_queries.append(text)
            payload = params[0].obj if isinstance(params[0], Jsonb) else params[0]
            if '"jobs"' in text:
                returned = []
                for item in payload:
                    row = dict(item)
                    row["id"] = self._db._next_job_id
                    self._db._next_job_id += 1
                    self._db.jobs[row["id"]] = row
                    returned.append({"id": row["id"], "job_id": row["job_id"]})
                return _FakeResult(returned)
            if '"job_sources"' in text:
                returned = []
                for item in payload:
                    row = dict(item)
                    row["id"] = self._db._next_source_id
                    self._db._next_source_id += 1
                    self._db.job_sources[row["id"]] = row
                    returned.append(
                        {"id": row["id"], "source_fingerprint": row["source_fingerprint"]}
                    )
                return _FakeResult(returned)

        if upper.startswith("UPDATE") and "JSONB_POPULATE_RECORDSET" in upper:
            self._db.write_queries.append(text)
            payload = params[0].obj if isinstance(params[0], Jsonb) else params[0]
            target = self._db.jobs if '"jobs"' in text else self._db.job_sources
            for item in payload:
                target[item["id"]].update(item)
            return _FakeResult()

        raise AssertionError(f"Unhandled SQL in FakePostgresPool: {text}")


def _make_job(
    *,
    source: str,
    source_job_id: str,
    title: str = "Software Engineer Intern",
    company: str = "Acme Corp",
    location_text: str = "Toronto, ON, Canada",
    direct_url: str | None = "https://careers.acme.test/jobs/swe-intern",
    description: str | None = None,
    work_mode: WorkMode | None = None,
    salary: Salary | None = None,
    date_posted: date | None = date(2026, 10, 1),
) -> NormalizedJob:
    url = f"https://{source}.example.test/jobs/{source_job_id}"
    return NormalizedJob(
        source_fingerprint=build_source_fingerprint(source, source_job_id, url),
        source=source,
        source_job_id=source_job_id,
        source_url=url,
        direct_url=direct_url,
        title=title,
        company_name=company,
        location=parse_location(location_text),
        date_posted=date_posted,
        work_mode=work_mode,
        description=description,
        salary=salary,
        raw={"source": source, "id": source_job_id},
    )


def test_same_batch_cross_source_merge_and_single_finalization(monkeypatch) -> None:
    db = FakePostgresPool()
    classify_calls = 0
    original_classify = storage_jobs.classify_job

    def counting_classify(*args, **kwargs):
        nonlocal classify_calls
        classify_calls += 1
        return original_classify(*args, **kwargs)

    monkeypatch.setattr(storage_jobs, "classify_job", counting_classify)

    linkedin_job = _make_job(
        source="linkedin",
        source_job_id="li-100",
        location_text="Remote",
        description="Join our engineering team.",
        work_mode=WorkMode.REMOTE,
    )
    indeed_job = _make_job(
        source="indeed",
        source_job_id="in-200",
        location_text="Toronto, ON, Canada",
        description=(
            "Summer 2027 Python backend engineering internship building REST APIs on AWS."
        ),
        salary=Salary(
            interval="hourly", minimum=35.0, maximum=45.0, currency="CAD", source="direct_data"
        ),
    )

    report = asyncio.run(
        run_ingestion_pipeline(
            pool=db,
            run_id=1,
            jobs=[linkedin_job, indeed_job],
            scraped_at=datetime(2026, 10, 2, tzinfo=UTC),
            batch_size=50,
        )
    )

    assert dict(+report.outcomes) == {"created": 1, "merged": 1}
    assert classify_calls == 1
    assert len(db.jobs) == 1
    assert len(db.job_sources) == 2

    job = db.jobs[1]
    assert job["source_count"] == 2
    assert (job["city"], job["region_code"], job["country_code"]) == ("Toronto", "ON", "CA")
    assert (job["salary_min"], job["salary_max"]) == (Decimal("35.00"), Decimal("45.00"))
    assert job["job_category"] == "software_engineering"
    assert "python" in job["skill_tags"]
    assert (job["recruiting_season"], job["recruiting_year"]) == ("summer", 2027)


def test_repeat_source_skips_with_zero_writes_and_backfills_missing_jd_once() -> None:
    db = FakePostgresPool()
    now = datetime(2026, 10, 2, tzinfo=UTC)

    with_jd = _make_job(
        source="linkedin",
        source_job_id="li-1",
        direct_url="https://acme.test/1",
        description="Build Python APIs.",
    )
    missing_jd = _make_job(
        source="linkedin",
        source_job_id="li-2",
        title="Data Scientist Intern",
        direct_url="https://acme.test/2",
        description=None,
    )

    # Round 1: both created.
    r1 = asyncio.run(
        run_ingestion_pipeline(
            pool=db, run_id=1, jobs=[with_jd, missing_jd], scraped_at=now, batch_size=50
        )
    )
    assert dict(+r1.outcomes) == {"created": 2}
    writes_after_r1 = len(db.write_queries)

    # Round 2: li-1 skipped (0 writes); li-2 backfills missing JD and runs finalize once.
    missing_jd_filled = missing_jd.model_copy(
        update={
            "description": "Winter 2027 internship working with SQL and PyTorch. Pay: $30-$40/hour."
        }
    )
    r2 = asyncio.run(
        run_ingestion_pipeline(
            pool=db,
            run_id=2,
            jobs=[with_jd, missing_jd_filled],
            scraped_at=now,
            batch_size=50,
        )
    )
    assert dict(+r2.outcomes) == {"unchanged": 1, "updated": 1}

    backfilled = db.jobs[2]
    assert backfilled["description"] is not None
    assert backfilled["job_category"] == "data_ai"
    assert (backfilled["salary_min"], backfilled["salary_max"]) == (
        Decimal("30.00"),
        Decimal("40.00"),
    )
    assert (backfilled["recruiting_season"], backfilled["recruiting_year"]) == ("winter", 2027)

    # Round 3: both now have JDs, so re-ingesting triggers ZERO write queries.
    writes_before_r3 = len(db.write_queries)
    r3 = asyncio.run(
        run_ingestion_pipeline(
            pool=db,
            run_id=3,
            jobs=[
                with_jd,
                missing_jd_filled.model_copy(update={"description": "Even longer JD text..."}),
            ],
            scraped_at=now,
            batch_size=50,
        )
    )
    assert dict(+r3.outcomes) == {"unchanged": 2}
    assert len(db.write_queries) == writes_before_r3
    assert writes_after_r1 < writes_before_r3


def test_cross_batch_merge_preserves_atomic_salary_location_and_work_mode() -> None:
    db = FakePostgresPool()
    now = datetime(2026, 10, 2, tzinfo=UTC)

    indeed_batch1 = _make_job(
        source="indeed",
        source_job_id="in-9",
        location_text="Washington, US",
        work_mode=WorkMode.HYBRID,
        description="Build distributed services.",
        salary=Salary(
            interval="hourly", minimum=30.0, maximum=None, currency="USD", source="direct_data"
        ),
    )
    linkedin_batch2 = _make_job(
        source="linkedin",
        source_job_id="li-9",
        location_text="Vancouver, BC, Canada",
        work_mode=None,
        description="Build distributed services with Go and Kubernetes.",
        salary=Salary(
            interval="yearly",
            minimum=90000.0,
            maximum=120000.0,
            currency="CAD",
            source="direct_data",
        ),
    )

    # batch_size=1 forces the two sources into separate DB batches.
    report = asyncio.run(
        run_ingestion_pipeline(
            pool=db,
            run_id=1,
            jobs=[indeed_batch1, linkedin_batch2],
            scraped_at=now,
            batch_size=1,
        )
    )

    assert dict(+report.outcomes) == {"created": 1, "merged": 1}
    assert len(db.jobs) == 1
    job = db.jobs[1]
    # Atomic location replacement (Vancouver BC CA, never spliced with WA US).
    assert (job["city"], job["region_code"], job["country_code"]) == ("Vancouver", "BC", "CA")
    # Atomic salary preservation (existing min-only is NOT spliced with incoming yearly max).
    assert (job["salary_min"], job["salary_max"]) == (Decimal("30.00"), None)
    # Work mode from Indeed is preserved when LinkedIn has unknown.
    assert job["work_mode"] == "hybrid"
