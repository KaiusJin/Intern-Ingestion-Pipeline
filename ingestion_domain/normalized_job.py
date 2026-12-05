"""Source-neutral posting contract shared by ingestion adapters."""

from __future__ import annotations

import hashlib
from datetime import date
from enum import StrEnum
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from pydantic import BaseModel, Field

from ingestion_domain.location import Location


class WorkMode(StrEnum):
    ONSITE = "onsite"
    HYBRID = "hybrid"
    REMOTE = "remote"
    UNKNOWN = "unknown"


class Salary(BaseModel):
    interval: str | None = None
    minimum: float | None = None
    maximum: float | None = None
    currency: str | None = None
    source: str | None = None


class NormalizedJob(BaseModel):
    """Stable provider-independent input used by canonicalization."""

    source_fingerprint: str
    source: str
    source_job_id: str | None = None
    source_url: str
    direct_url: str | None = None
    title: str
    company_name: str | None = None
    location: Location = Field(default_factory=Location)
    date_posted: date | None = None
    description: str | None = None
    salary: Salary | None = None
    # The work mode as the source states it; None lets derive_work_mode infer it.
    work_mode: WorkMode | None = None
    raw: dict[str, Any] = Field(default_factory=dict)


def build_source_fingerprint(
    source: str, source_id: str | None, source_url: str
) -> str:
    identity = source_id or canonicalize_url(source_url)
    return hashlib.sha256(f"{source}:{identity}".encode()).hexdigest()


def canonicalize_url(url: str) -> str:
    parts = urlsplit(url.strip())
    kept_query = [
        (key, value)
        for key, value in parse_qsl(parts.query, keep_blank_values=True)
        if not key.lower().startswith("utm_")
        and key.lower() not in {"trk", "trackingid", "ref", "refid"}
    ]
    return urlunsplit(
        (
            parts.scheme.lower(),
            parts.netloc.lower(),
            parts.path.rstrip("/"),
            urlencode(kept_query),
            "",
        )
    )
