"""Workday CXS board client that emits ``NormalizedJob`` records."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any, Protocol

from markdownify import markdownify

from workday_collector.boards import Board
from workday_collector.domain.location import parse_location
from workday_collector.domain.normalized_job import NormalizedJob, build_source_fingerprint
from workday_collector.relevance import (
    INTERN_TITLE,
    countries_in,
    pick_location,
    title_kind,
)

WORKDAY_SEARCHES = ("intern", "co-op")
WORKDAY_PAGE = 20
WORKDAY_MAX_PAGES = 25
WORKDAY_BARREN_PAGES = 2
_MULTI_LOCATION_RE = re.compile(r"\b\d+\s+locations?\b", re.I)
_RELATIVE_POSTED = re.compile(r"posted (today|yesterday|(\d+)\+? days? ago)", re.I)


class HttpGet(Protocol):
    def __call__(self, url: str, params: dict[str, Any] | None = None, json: Any = None) -> Any:
        """GET (or POST ``json``); decoded JSON, or None when the board does not exist."""


@dataclass
class Scope:
    countries: frozenset[str] = frozenset({"US", "CA"})


@dataclass
class BoardResult:
    jobs: list[NormalizedJob]
    listed: int
    exists: bool = True


def html_to_markdown(value: str | None) -> str | None:
    return markdownify(value).strip() or None if value else None


def _iso_date(value: Any) -> date | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).date()
    except ValueError:
        return None


def _should_fetch_detail(listed_location: str, scope: Scope) -> bool:
    """Allow empty, multi-location, Remote, or in-scope country postings to fetch detail."""
    if not listed_location or _MULTI_LOCATION_RE.search(listed_location):
        return True
    loc = parse_location(listed_location)
    return loc.normalized == "remote" or (loc.country_code in scope.countries)


def _workday_urls(token: str) -> tuple[str, str]:
    host, tenant, site = token.split("/", 2)
    return f"https://{host}/wday/cxs/{tenant}/{site}", f"https://{host}/{site}"


def _workday_posted(info: dict[str, Any]) -> date | None:
    if info.get("startDate"):
        return _iso_date(info["startDate"])
    match = _RELATIVE_POSTED.search(info.get("postedOn") or "")
    if not match:
        return None
    days = (
        0
        if match[1].lower() == "today"
        else 1
        if match[1].lower() == "yesterday"
        else int(match[2])
    )
    return date.fromordinal(datetime.now(UTC).date().toordinal() - days)


def _build_workday_job(
    board: Board,
    *,
    job_id: str,
    url: str,
    title: str,
    locations: list[str | None],
    hint_countries: set[str],
    posted: date | None,
    description: str | None,
    is_remote: bool | None,
    raw: dict[str, Any],
    scope: Scope,
) -> NormalizedJob | None:
    countries = set(hint_countries)
    remote = bool(is_remote)
    for text in locations:
        if not text:
            continue
        loc = parse_location(text)
        if loc.normalized == "remote":
            remote = True
        elif loc.country_code:
            countries.add(loc.country_code)
    countries &= scope.countries
    if not countries and not remote:
        return None
    return NormalizedJob(
        source_fingerprint=build_source_fingerprint("workday", job_id, url),
        source="workday",
        source_job_id=job_id,
        source_url=url,
        direct_url=url,
        title=title.strip(),
        company_name=board.company or board.token,
        location_text=pick_location(locations, countries) or ("Remote" if remote else None),
        date_posted=posted,
        employment_types=["internship"],
        is_remote=remote or None,
        description=description,
        raw={"ats_board": board.token, "ats_kind": "internship", **raw},
    )


def fetch_workday(board: Board, get: HttpGet, scope: Scope) -> BoardResult:
    """Search a Workday board for internship/co-op postings and fetch in-scope details."""
    api, public = _workday_urls(board.token)
    candidates: dict[str, dict[str, Any]] = {}
    listed = 0
    for term in WORKDAY_SEARCHES:
        total = None
        barren = 0
        for page in range(WORKDAY_MAX_PAGES):
            body = {
                "appliedFacets": {},
                "limit": WORKDAY_PAGE,
                "offset": page * WORKDAY_PAGE,
                "searchText": term,
            }
            payload = get(f"{api}/jobs", json=body)
            if payload is None:
                if page == 0 and term == WORKDAY_SEARCHES[0]:
                    return BoardResult([], 0, exists=False)
                break
            postings = payload.get("jobPostings") or []
            if total is None:
                total = int(payload.get("total") or 0)
            listed += len(postings)
            for posting in postings:
                path = posting.get("externalPath")
                if path:
                    candidates.setdefault(path, posting)
            hits = any(INTERN_TITLE.search(p.get("title") or "") for p in postings)
            barren = 0 if hits else barren + 1
            if not postings or (page + 1) * WORKDAY_PAGE >= total or barren >= WORKDAY_BARREN_PAGES:
                break

    jobs = []
    tenant = board.token.split("/")[1]
    for path, posting in candidates.items():
        title = posting.get("title") or ""
        if title_kind(title) is None:
            continue
        listed_location = posting.get("locationsText") or ""
        if not _should_fetch_detail(listed_location, scope):
            continue
        detail = get(f"{api}{path}")
        info = (detail or {}).get("jobPostingInfo") or {}
        if not info:
            continue
        full_title = info.get("title") or title
        if title_kind(full_title) is None:
            continue
        country = (info.get("country") or {}).get("descriptor")
        locations = [
            info.get("location"),
            *(info.get("additionalLocations") or []),
            listed_location,
        ]
        job = _build_workday_job(
            board,
            job_id=f"{tenant}:{info.get('jobReqId') or info.get('id') or path}",
            url=info.get("externalUrl") or f"{public}{path}",
            title=full_title,
            locations=locations,
            hint_countries=countries_in(country),
            posted=_workday_posted(info),
            description=html_to_markdown(info.get("jobDescription")),
            is_remote=info.get("remoteType") == "Remote" or None,
            raw={"ats_time_type": info.get("timeType")},
            scope=scope,
        )
        if job is not None:
            jobs.append(job)
    return BoardResult(jobs, listed)
