"""Focused tests for canonical job refresh semantics."""

import asyncio
from datetime import UTC, datetime
from decimal import Decimal

from cloud.sources.jobspy.adapter import normalize_record
from cloud.storage.jobs import (
    JobIngestionRepository,
    finalize_canonical_job,
    job_values,
    refresh_canonical_fields,
)
from ingestion_domain.jobs import canonical_job_from_normalized


def test_merged_content_is_reclassified_when_finalized():
    normalized = normalize_record(
        {
            "site": "indeed",
            "id": "job-1",
            "job_url": "https://example.test/jobs/1",
            "title": "Python Software Engineer Intern",
            "company": "Example",
            "location": "Toronto, ON, Canada",
            "description": "Build Python services and APIs.",
        }
    )
    canonical = canonical_job_from_normalized(
        normalized,
        scraped_at=datetime.now(UTC),
    )
    current = job_values(canonical, datetime.now(UTC))
    current.update(
        {
            "description": "Build APIs",
            "work_mode": "unknown",
        }
    )
    assert refresh_canonical_fields(current, canonical, datetime.now(UTC))
    finalize_canonical_job(current)

    assert current["description"] == canonical.description
    assert current["job_category"] == "software_engineering"


def test_existing_sources_are_skipped_and_only_marked_seen():
    class FakeResult:
        async def fetchall(self):
            return [{"source_fingerprint": "ab" * 32}]

    class FakeConnection:
        def __init__(self):
            self.executed = []

        async def execute(self, query, params):
            assert query.count("%s") == len(params)
            self.executed.append((query, params))
            return FakeResult()

    normalized = normalize_record(
        {
            "site": "indeed",
            "id": "job-bulk",
            "job_url": "https://example.test/jobs/bulk",
            "title": "Software Engineer Intern",
            "company": "Example",
            "description": "Build services.",
        }
    )
    canonical = canonical_job_from_normalized(normalized).model_copy(
        update={
            "source": canonical_job_from_normalized(normalized).source.model_copy(
                update={"source_fingerprint": "ab" * 32}
            )
        }
    )
    connection = FakeConnection()

    skipped = asyncio.run(
        JobIngestionRepository(None)._skip_existing_sources(
            connection,
            jobs=[canonical],
            scraped_at=datetime.now(UTC),
        )
    )

    assert skipped == {"ab" * 32}
    assert len(connection.executed) == 1
    query = connection.executed[0][0]
    assert "j.description IS NOT NULL" in query
    assert query.count("SET last_seen_at") == 2 and "updated_at" not in query


def test_merge_replaces_location_atomically_with_more_specific_place():
    now = datetime.now(UTC)
    remote = canonical_job_from_normalized(
        normalize_record(
            {
                "site": "indeed",
                "id": "r1",
                "job_url": "https://example.test/jobs/r1",
                "title": "Software Engineer Intern",
                "company": "Example",
                "location": "Remote",
            }
        ),
        scraped_at=now,
    )
    toronto = canonical_job_from_normalized(
        normalize_record(
            {
                "site": "linkedin",
                "id": "t1",
                "job_url": "https://example.test/jobs/t1",
                "title": "Software Engineer Intern",
                "company": "Example",
                "location": "Toronto, ON, Canada",
            }
        ),
        scraped_at=now,
    )
    current = job_values(remote, now)
    refresh_canonical_fields(current, toronto, now)
    assert (
        current["city"],
        current["region_code"],
        current["country_code"],
        current["location_text"],
        current["location_normalized"],
    ) == ("Toronto", "ON", "CA", "Toronto, Ontario, Canada", "toronto|on|ca")

    # Region-only WA, US merged with Vancouver, BC, CA must NOT splice into Vancouver, WA, US.
    wa_only = canonical_job_from_normalized(
        normalize_record(
            {
                "site": "indeed",
                "id": "w1",
                "job_url": "https://example.test/jobs/w1",
                "title": "Software Engineer Intern",
                "company": "Example",
                "location": "Washington, US",
            }
        ),
        scraped_at=now,
    )
    vancouver = canonical_job_from_normalized(
        normalize_record(
            {
                "site": "linkedin",
                "id": "v1",
                "job_url": "https://example.test/jobs/v1",
                "title": "Software Engineer Intern",
                "company": "Example",
                "location": "Vancouver, BC, Canada",
            }
        ),
        scraped_at=now,
    )
    current_wa = job_values(wa_only, now)
    refresh_canonical_fields(current_wa, vancouver, now)
    assert (
        current_wa["city"],
        current_wa["region_code"],
        current_wa["country_code"],
        current_wa["location_text"],
        current_wa["location_normalized"],
    ) == ("Vancouver", "BC", "CA", "Vancouver, British Columbia, Canada", "vancouver|bc|ca")


def test_merge_replaces_salary_atomically_as_a_group():
    now = datetime.now(UTC)
    no_salary = canonical_job_from_normalized(
        normalize_record(
            {
                "site": "linkedin",
                "id": "s0",
                "job_url": "https://example.test/jobs/s0",
                "title": "Software Engineer Intern",
                "company": "Example",
                "location": "Toronto, ON, Canada",
            }
        ),
        scraped_at=now,
    )
    hourly_min_only = canonical_job_from_normalized(
        normalize_record(
            {
                "site": "indeed",
                "id": "s1",
                "job_url": "https://example.test/jobs/s1",
                "title": "Software Engineer Intern",
                "company": "Example",
                "location": "Toronto, ON, Canada",
                "min_amount": 30,
                "currency": "USD",
                "interval": "hourly",
            }
        ),
        scraped_at=now,
    )
    yearly_range = canonical_job_from_normalized(
        normalize_record(
            {
                "site": "glassdoor",
                "id": "s2",
                "job_url": "https://example.test/jobs/s2",
                "title": "Software Engineer Intern",
                "company": "Example",
                "location": "Toronto, ON, Canada",
                "min_amount": 90000,
                "max_amount": 120000,
                "currency": "CAD",
                "interval": "yearly",
            }
        ),
        scraped_at=now,
    )

    # Empty salary receives the entire incoming hourly salary pair atomically.
    current = job_values(no_salary, now)
    refresh_canonical_fields(current, hourly_min_only, now)
    assert (current["salary_min"], current["salary_max"]) == (Decimal("30.00"), None)

    # Existing partial salary (min only) must NOT splice max from another source.
    refresh_canonical_fields(current, yearly_range, now)
    assert (current["salary_min"], current["salary_max"]) == (Decimal("30.00"), None)


def test_finalize_canonical_job_runs_classification_and_regex_once():
    now = datetime.now(UTC)
    canonical = canonical_job_from_normalized(
        normalize_record(
            {
                "site": "linkedin",
                "id": "f1",
                "job_url": "https://example.test/jobs/f1",
                "title": "Python Software Engineer Intern - Summer 2027",
                "company": "Example",
                "location": "Toronto, ON, Canada",
                "description": (
                    "Build Python backend services and APIs. Compensation: $35-$45/hour."
                ),
            }
        ),
        scraped_at=now,
    )
    row = job_values(canonical, now)
    assert row["job_category"] == "other"
    assert row["skill_tags"] == []
    assert row["salary_min"] is None
    assert row["recruiting_season"] is None

    sal_status, term_status = finalize_canonical_job(row)
    assert (sal_status, term_status) == ("regex", "regex")
    assert row["job_category"] == "software_engineering"
    assert "python" in row["skill_tags"]
    assert (row["salary_min"], row["salary_max"]) == (Decimal("35.00"), Decimal("45.00"))
    assert (row["recruiting_season"], row["recruiting_year"]) == ("summer", 2027)
