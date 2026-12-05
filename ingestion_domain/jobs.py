"""Stable job contracts independent from JobSpy and PostgreSQL."""

from __future__ import annotations

from datetime import UTC, date, datetime, time
from decimal import Decimal

from pydantic import BaseModel, Field

from ingestion_domain.classification import (
    JobCategory,
    classify_job,
)
from ingestion_domain.location import Location
from ingestion_domain.normalization import (
    default_salary_currency,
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


class CompanyProfile(BaseModel):
    name: str | None = None
    normalized_name: str = ""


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
    title_normalized: str
    company: CompanyProfile
    location: Location
    work_mode: WorkMode
    job_category: JobCategory
    job_subcategories: list[str] = Field(default_factory=list)
    skill_tags: list[str] = Field(default_factory=list)
    date_posted: date | None = None
    published_sort_at: datetime
    description: str | None = None
    salary: SalaryRange | None = None
    dedupe: DedupeKeys
    source: IngestionSource
    first_seen_at: datetime


def canonical_job_from_normalized(
    job: NormalizedJob,
    *,
    scraped_at: datetime | None = None,
    classify: bool = True,
) -> CanonicalJobInput:
    """Convert a source-neutral posting into the long-lived business contract.

    Provider-structured salary is part of the source contract and is safe to
    persist immediately. Description-derived salary remains a post-deduplication
    enrichment concern.
    """

    seen_at = ensure_utc(scraped_at or datetime.now(UTC))
    title_key = normalize_title(job.title)
    company_key = normalize_company(job.company_name)
    location = job.location
    work_mode = derive_work_mode(job)
    description_hash = hash_text(job.description) if job.description else None
    canonical_direct_url = canonicalize_url(job.direct_url) if job.direct_url else None
    direct_url_hash = hash_text(canonical_direct_url) if canonical_direct_url else None
    date_sort = (
        datetime.combine(job.date_posted, time.min, tzinfo=UTC) if job.date_posted else seen_at
    )
    location_key = location.normalized or work_mode.value
    block_company = company_key or f"unknown:{title_key}"
    block_key = hash_text(f"{block_company}|{location_key}")

    salary = structured_salary_range(job.salary, country_code=location.country_code)

    classification = (
        classify_job(title=job.title, description=job.description) if classify else None
    )

    return CanonicalJobInput(
        title=job.title,
        title_normalized=title_key,
        company=CompanyProfile(
            name=job.company_name,
            normalized_name=company_key,
        ),
        location=location,
        work_mode=work_mode,
        job_category=classification.job_category if classification else JobCategory.OTHER,
        job_subcategories=classification.job_subcategories if classification else [],
        skill_tags=classification.skill_tags if classification else [],
        date_posted=job.date_posted,
        published_sort_at=date_sort,
        description=job.description,
        salary=salary,
        dedupe=DedupeKeys(
            company_key=company_key,
            title_key=title_key,
            location_key=location_key,
            block_key=block_key,
            description_hash=description_hash,
            direct_url_hash=direct_url_hash,
        ),
        source=IngestionSource(
            source=job.source,
            source_job_id=job.source_job_id,
            source_url=canonicalize_url(job.source_url),
            direct_url=canonical_direct_url,
            source_fingerprint=job.source_fingerprint,
        ),
        first_seen_at=seen_at,
    )


def structured_salary_range(
    source_salary: Salary | None,
    *,
    country_code: str | None,
) -> SalaryRange | None:
    """Validate one provider-owned salary without treating JD guesses as structured data."""

    if (
        source_salary is None
        or not source_salary.interval
        or (source_salary.minimum is None and source_salary.maximum is None)
    ):
        return None
    if (source_salary.source or "").casefold() in {
        "description",
        "job_description",
    }:
        return None
    validated = validated_salary(
        interval=source_salary.interval,
        minimum=to_decimal(source_salary.minimum),
        maximum=to_decimal(source_salary.maximum),
        currency=(
            source_salary.currency or default_salary_currency(country_code)
        ).upper(),
        source=source_salary.source or "provider",
    )
    if validated is None:
        return None
    return SalaryRange(
        minimum=hourly_salary(validated.minimum, validated.interval),
        maximum=hourly_salary(validated.maximum, validated.interval),
    )


def normalize_canonical_job_description(job: CanonicalJobInput) -> CanonicalJobInput:
    """Normalize the winning canonical JD after deduplication has completed."""

    description = normalize_job_description(job.description)
    description_hash = hash_text(description) if description else None
    if description == job.description and description_hash == job.dedupe.description_hash:
        return job
    return job.model_copy(
        update={
            "description": description,
            "dedupe": job.dedupe.model_copy(
                update={"description_hash": description_hash}
            ),
        }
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
