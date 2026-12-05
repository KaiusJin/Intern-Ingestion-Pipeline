"""Deterministic text/company/salary normalization helpers.

This module is intentionally free of IO and pydantic contracts so it can be
reused by both the domain layer and the ingestion boundary.
"""

from __future__ import annotations

import hashlib
import re
import unicodedata
from datetime import UTC, datetime
from decimal import Decimal

COMPANY_SUFFIXES = re.compile(
    r"\b(?:incorporated|inc|limited|ltd|corporation|corp|company|co|llc|plc)\.?$"
)

SALARY_ANNUALIZATION_FACTORS = {
    "hourly": Decimal("2080"),
    "daily": Decimal("260"),
    "weekly": Decimal("52"),
    "monthly": Decimal("12"),
    "yearly": Decimal("1"),
    "annual": Decimal("1"),
}


def normalize_text(value: str | None) -> str:
    if not value:
        return ""
    text = unicodedata.normalize("NFKC", value).casefold()
    text = text.replace("&", " and ")
    text = re.sub(r"[^\w]+", " ", text, flags=re.UNICODE)
    return " ".join(text.split())


_LIST_ITEM = re.compile(r"(?:[-*+]|\d{1,3}[.)])\s")
_MAX_LIST_INDENT = 8
_LINK_TARGET = re.compile(r"\]\([^)\s]*\)")


def normalize_job_description(value: str | None) -> str | None:
    """Trim spaces and keep the Markdown structure of a JD.

    A run of blank lines becomes one blank line, so paragraphs, headings and
    lists stay apart; consecutive list items stay together (a tight list).
    Nested list items keep their indentation; other lines lose leading spaces.
    """

    if not value:
        return None
    text = unicodedata.normalize("NFKC", value).replace("\r\n", "\n").replace("\r", "\n")
    out: list[str] = []
    gap = False
    for raw in text.replace("\t", "    ").split("\n"):
        body = re.sub(r"[^\S\n]+", " ", raw).strip()
        if not body:
            gap = bool(out)
            continue
        is_item = bool(_LIST_ITEM.match(body))
        if gap and not (is_item and _LIST_ITEM.match(out[-1].lstrip())):
            out.append("")
        indent = min(len(raw) - len(raw.lstrip()), _MAX_LIST_INDENT) if is_item else 0
        out.append(" " * indent + body)
        gap = False
    return "\n".join(out) or None


def description_hash(description: str) -> str:
    """Hash of a JD's words only.

    Markdown markers, escapes, link targets, case and spacing are ignored, so the
    same posting formatted differently (by another source or a converter change)
    keeps one hash and the exact-JD merge rule still matches it.
    """

    text = _LINK_TARGET.sub("]", unicodedata.normalize("NFKC", description)).casefold()
    return hash_text(" ".join(re.findall(r"[^\W_]+", text)))


def normalize_company(value: str | None) -> str:
    normalized = normalize_text(value)
    previous = None
    while normalized and normalized != previous:
        previous = normalized
        normalized = COMPANY_SUFFIXES.sub("", normalized).strip()
    return normalized


def normalize_title(value: str) -> str:
    normalized = normalize_text(value)
    tokens = normalized.split()
    expansions = {
        "swe": ["software", "engineer"],
        "sr": ["senior"],
        "jr": ["junior"],
        "dev": ["developer"],
    }
    expanded: list[str] = []
    for token in tokens:
        expanded.extend(expansions.get(token, [token]))
    return " ".join(expanded)


def hash_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def to_decimal(value: float | None) -> Decimal | None:
    return Decimal(str(value)) if value is not None else None


def annualize_salary(value: Decimal | None, interval: str | None) -> Decimal | None:
    if value is None or not interval:
        return None
    factor = SALARY_ANNUALIZATION_FACTORS.get(normalize_text(interval))
    return (value * factor).quantize(Decimal("0.01")) if factor else None


def hourly_salary(value: Decimal | None, interval: str | None) -> Decimal | None:
    """Convert any validated salary amount to an hourly rate (2080 hours/year)."""
    annual = annualize_salary(value, interval)
    return (annual / Decimal("2080")).quantize(Decimal("0.01")) if annual is not None else None


def ensure_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)
