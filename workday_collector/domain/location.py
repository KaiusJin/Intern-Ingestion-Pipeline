"""The ``Location`` stored on ``NormalizedJob``. Parsing lives in ``workday_collector.location``."""

from __future__ import annotations

from pydantic import BaseModel


class Location(BaseModel):
    city: str | None = None
    region_code: str | None = None
    country_code: str | None = None
    normalized: str = ""
