"""The location value stored on jobs; ``cloud.location`` parses raw text into it."""

from __future__ import annotations

from pydantic import BaseModel


class Location(BaseModel):
    city: str | None = None
    region_code: str | None = None
    country_code: str | None = None
    normalized: str = ""
