"""Stable job contracts independent from JobSpy and PostgreSQL."""

from __future__ import annotations

from datetime import UTC, date, datetime, time
from decimal import Decimal

from pydantic import BaseModel

from ingestion_domain.location import Location
from ingestion_domain.normalization import (
    description_hash,
    ensure_utc,
    hash_text,
    hourly_salary,
    normalize_company,
    normalize_job_description,
    normalize_text,
    normalize_title,
    to_decimal,
)
from ingestion_domain.normalized_job import (
    NormalizedJob,
    Salary,
    WorkMode,
    canonicalize_url,
)
from ingestion_domain.salary import validated_salary


class SalaryRange(BaseModel):
    """Hourly salary range (all intervals normalized to $/hour)."""

    minimum: Decimal | None = None
    maximum: Decimal | None = None


class IngestionSource(BaseModel):
    source: str
    source_job_id: str | None = None
    source_url: str
    direct_url: str | None = None
    source_fingerprint: str


class DedupeKeys(BaseModel):
    company_key: str
    title_key: str
    location_key: str
    block_key: str
    description_hash: str | None = None
    direct_url_hash: str | None = None


class CanonicalJobInput(BaseModel):
    title: str
    company_name: str | None = None
    location: Location
    work_mode: WorkMode
    date_posted: date | None = None
    published_sort_at: datetime
    description: str | None = None
    salary: SalaryRange | None = None
    dedupe: DedupeKeys
    source: IngestionSource


def canonical_job_from_normalized(
    job: NormalizedJob,
    *,
    scraped_at: datetime | None = None,
) -> CanonicalJobInput:
    """Convert a source-neutral posting into the long-lived business contract.

    Provider-structured salary is part of the source contract and is safe to
    persist immediately. Classification, description salary and the recruiting
    term are derived after deduplication, from the merged row.
    """

    seen_at = ensure_utc(scraped_at or datetime.now(UTC))
    title_key = normalize_title(job.title)
    company_key = normalize_company(job.company_name)
    location = job.location
    work_mode = derive_work_mode(job)
    # The hash covers the JD's words only, so a formatting difference between
    # sources or converter versions does not hide an identical posting.
    description = normalize_job_description(job.description)
    content_hash = description_hash(description) if description else None
    canonical_direct_url = canonicalize_url(job.direct_url) if job.direct_url else None
    direct_url_hash = hash_text(canonical_direct_url) if canonical_direct_url else None
    date_sort = (
        datetime.combine(job.date_posted, time.min, tzinfo=UTC) if job.date_posted else seen_at
    )
    location_key = location.normalized or work_mode.value
    block_company = company_key or f"unknown:{title_key}"
    block_key = hash_text(f"{block_company}|{location_key}")

    salary = structured_salary_range(job.salary)

    return CanonicalJobInput(
        title=job.title,
        company_name=job.company_name,
        location=location,
        work_mode=work_mode,
        date_posted=job.date_posted,
        published_sort_at=date_sort,
        description=description,
        salary=salary,
        dedupe=DedupeKeys(
            company_key=company_key,
            title_key=title_key,
            location_key=location_key,
            block_key=block_key,
            description_hash=content_hash,
            direct_url_hash=direct_url_hash,
        ),
        source=IngestionSource(
            source=job.source,
            source_job_id=job.source_job_id,
            source_url=canonicalize_url(job.source_url),
            direct_url=canonical_direct_url,
            source_fingerprint=job.source_fingerprint,
        ),
    )


def structured_salary_range(source_salary: Salary | None) -> SalaryRange | None:
    """Validate one provider-owned salary and convert it to an hourly range."""

    if (
        source_salary is None
        or not source_salary.interval
        or (source_salary.minimum is None and source_salary.maximum is None)
    ):
        return None
    validated = validated_salary(
        interval=source_salary.interval,
        minimum=to_decimal(source_salary.minimum),
        maximum=to_decimal(source_salary.maximum),
    )
    if validated is None:
        return None
    return SalaryRange(
        minimum=hourly_salary(validated.minimum, validated.interval),
        maximum=hourly_salary(validated.maximum, validated.interval),
    )


def derive_work_mode(job: NormalizedJob) -> WorkMode:
    """The source's own work mode, then a Remote location, then the description."""
    if job.work_mode is not None:
        return job.work_mode
    if job.location.normalized == WorkMode.REMOTE.value:
        return WorkMode.REMOTE
    inferred = infer_work_mode_from_text(job.description)
    if inferred:
        return inferred
    return WorkMode.UNKNOWN


def infer_work_mode_from_text(description: str | None) -> WorkMode | None:
    """Infer only explicit work-mode wording from a job description."""

    text = normalize_text(description)
    if not text:
        return None
    if "hybrid" in text:
        return WorkMode.HYBRID
    if any(
        token in text
        for token in ("fully remote", "100 remote", "work remotely", "remote position")
    ):
        return WorkMode.REMOTE
    if any(token in text for token in ("on site", "onsite", "in person", "work at our")):
        return WorkMode.ONSITE
    return None
