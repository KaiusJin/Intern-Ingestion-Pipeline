"""Merge-candidate selection."""

from datetime import UTC, date, datetime

from cloud.location import parse_location
from cloud.storage.deduplication import CandidateJob, choose_duplicate, score_candidate
from ingestion_domain.jobs import canonical_job_from_normalized
from ingestion_domain.normalized_job import NormalizedJob

DESCRIPTION = "Build data pipelines in Python and SQL for the analytics platform team."


def _incoming():
    return canonical_job_from_normalized(
        NormalizedJob(
            source_fingerprint="ab" * 32,
            source="indeed",
            source_url="https://example.test/jobs/1",
            title="Data Engineering Intern",
            company_name="Acme",
            location=parse_location("Toronto, ON, Canada"),
            date_posted=date(2026, 10, 1),
            description=DESCRIPTION,
        ),
        scraped_at=datetime(2026, 10, 2, tzinfo=UTC),
    )


def _candidate(job_id, *, title, location, description, description_hash=None):
    return CandidateJob(
        job_id=job_id,
        title_normalized=title,
        company_normalized="acme",
        location_normalized=location,
        work_mode="unknown",
        date_posted=date(2026, 10, 1),
        description=description,
        description_hash=description_hash,
        direct_url_hashes=frozenset(),
    )


def test_a_merge_candidate_wins_over_a_higher_scored_non_match():
    incoming = _incoming()
    # Same JD, different title wording and city: merges, but scores lower.
    same_posting = _candidate(
        1,
        title="data engineering intern analytics",
        location="vancouver|bc|ca",
        description=incoming.description,
        description_hash=incoming.dedupe.description_hash,
    )
    # Same city and a close title but another JD: scores higher, must not merge.
    lookalike = _candidate(
        2,
        title="data engineer intern",
        location=incoming.dedupe.location_key,
        description="Design dashboards for the finance team using Tableau and Excel daily.",
    )
    merge_a, score_a = score_candidate(incoming, same_posting)
    merge_b, score_b = score_candidate(incoming, lookalike)
    assert merge_a and not merge_b and score_b > score_a

    assert choose_duplicate(incoming, [lookalike, same_posting]) == 1
    assert choose_duplicate(incoming, [lookalike]) is None
