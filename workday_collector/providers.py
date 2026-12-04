"""Workday CXS board client that emits ``NormalizedJob`` records."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING, Any, Protocol

from markdownify import markdownify

from workday_collector.boards import Board
from workday_collector.domain.normalized_job import (
    NormalizedJob,
    WorkMode,
    build_source_fingerprint,
)
from workday_collector.location import (
    Location,
    country_from_field,
    in_scope,
    parse_places,
    primary_location,
    remote_location,
    resolve_location,
)
from workday_collector.relevance import INTERN_TITLE, title_kind
from workday_collector.seen import posting_id
from workday_collector.throttle import (
    BoardFetchError,
    CloudflareChallengeError,
    PodAbandonedError,
    RateLimitedError,
    RunAbortedError,
)
from workday_collector.work_mode import source_work_mode

if TYPE_CHECKING:
    from workday_collector.seen import SeenStore

WORKDAY_SEARCHES = ("intern", "co-op")
WORKDAY_PAGE = 20
WORKDAY_MAX_PAGES = 25
WORKDAY_BARREN_PAGES = 2
_MULTI_LOCATION_RE = re.compile(r"\b\d+\s+locations?\b", re.IGNORECASE)
_RELATIVE_POSTED = re.compile(
    r"posted (today|yesterday|(\d+)\+? days? ago)", re.IGNORECASE
)


class HttpGet(Protocol):
    def __call__(
        self, url: str, params: dict[str, Any] | None = None, json: Any = None
    ) -> Any:
        """GET (or POST ``json``); decoded JSON, or None when the board does not exist."""


@dataclass
class BoardResult:
    jobs: list[NormalizedJob]
    listed: int
    exists: bool = True
    candidates: int = 0
    known: int = 0
    details_fetched: int = 0
    details_failed: int = 0
    detail_errors: list[str] = field(default_factory=list)
    # Unprocessed Workday JSON of every job returned: listing row + detail payload.
    raw: list[dict[str, Any]] = field(default_factory=list)
    # (job_id, job or None) for every posting resolved; applied to the seen store only
    # when the board's result is accepted, so a board cut short ships and marks nothing.
    resolved: list[tuple[str, NormalizedJob | None]] = field(default_factory=list)


def html_to_markdown(value: str | None) -> str | None:
    return markdownify(value).strip() or None if value else None


def _iso_date(value: Any) -> date | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value)).date()
    except ValueError:
        return None


def _should_fetch_detail(listed_location: str) -> bool:
    """Fetch the detail unless the listing names only places outside the US/Canada.

    Empty text, "3 Locations" and places whose country cannot be told are fetched;
    the detail's own fields decide.
    """
    if not listed_location or _MULTI_LOCATION_RE.search(listed_location):
        return True
    return any(
        in_scope(place) or place.country_code is None
        for place in parse_places([listed_location])
    )


def scoped_location(places: list[Location], *, remote: bool) -> Location | None:
    """The job's stored place: its first US/Canadian or Remote place; Remote when
    the board says the job is remote and none of its places is in scope."""
    location = primary_location(places)
    if location is None and remote:
        return remote_location()
    return location


def with_country(places: list[Location], country: str | None) -> list[Location]:
    """Add the board's structured country when no parsed place already carries it."""
    code = country_from_field(country)
    if code is None or any(place.country_code == code for place in places):
        return places
    return [*places, resolve_location(country=code)]


def workday_places(info: dict[str, Any], listed_location: str) -> list[Location]:
    """Every place of a posting, primary first: the detail's ``location`` and
    ``additionalLocations``, else the listing's text; plus the detail's country."""
    texts = [info.get("location"), *(info.get("additionalLocations") or [])]
    if not any(texts) and not _MULTI_LOCATION_RE.search(listed_location):
        texts = [listed_location]
    country = (info.get("country") or {}).get("descriptor")
    return with_country(parse_places(texts), country)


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
    places: list[Location],
    posted: date | None,
    description: str | None,
    mode: WorkMode | None,
    extras: dict[str, Any] | None = None,
) -> NormalizedJob | None:
    location = scoped_location(places, remote=mode is WorkMode.REMOTE)
    if location is None:
        return None
    return NormalizedJob(
        source_fingerprint=build_source_fingerprint("workday", job_id, url),
        source="workday",
        source_job_id=job_id,
        source_url=url,
        direct_url=url,
        title=title.strip(),
        company_name=board.company or board.token,
        ats_board=board.token,
        location=location,
        date_posted=posted,
        work_mode=mode,
        description=description,
        raw={"workday": extras} if extras else {},
    )


def fetch_workday(
    board: Board,
    get: HttpGet,
    seen: SeenStore | None = None,
    *,
    full: bool = True,
) -> BoardResult:
    """Search a Workday board for CS internship/co-op postings and fetch their details.

    With ``seen`` and ``full=False`` only postings whose Workday job ID is not in the
    store get a detail request, and only those are returned (an incremental package).
    ``seen`` is only read here; ``BoardResult.resolved`` says what to record in it.
    A detail that fails for a non-throttling reason skips that posting (it is retried
    next run); throttling and abort errors propagate and end the board.
    """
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
            if (
                not postings
                or (page + 1) * WORKDAY_PAGE >= total
                or barren >= WORKDAY_BARREN_PAGES
            ):
                break

    jobs = []
    raw_records: list[dict[str, Any]] = []
    fetched = known = considered = failed = 0
    errors: list[str] = []
    resolved: list[tuple[str, NormalizedJob | None]] = []
    tenant = board.token.split("/")[1]
    for path, posting in candidates.items():
        title = posting.get("title") or ""
        if title_kind(title) is None:
            continue
        listed_location = posting.get("locationsText") or ""
        if not _should_fetch_detail(listed_location):
            continue
        considered += 1
        job_key = posting_id(path, posting)
        if seen is not None and seen.known(board.token, job_key) and not full:
            known += 1
            continue
        try:
            detail = get(f"{api}{path}")
        except (
            CloudflareChallengeError,
            RateLimitedError,
            PodAbandonedError,
            RunAbortedError,
        ):
            raise
        except BoardFetchError as exc:
            failed += 1
            errors.append(f"{path}: {exc}")
            continue
        fetched += 1
        info = (detail or {}).get("jobPostingInfo") or {}
        if not info:
            continue
        full_title = info.get("title") or title
        if title_kind(full_title) is None:
            resolved.append((job_key, None))
            continue
        country = (info.get("country") or {}).get("descriptor")
        places = workday_places(info, listed_location)
        # Workday's remoteType ("Remote", "Hybrid", "On-site") is the work mode.
        remote_type = info.get("remoteType") or posting.get("remoteType")
        job = _build_workday_job(
            board,
            job_id=f"{tenant}:{info.get('jobReqId') or info.get('id') or path}",
            url=info.get("externalUrl") or f"{public}{path}",
            title=full_title,
            places=places,
            posted=_workday_posted(info),
            description=html_to_markdown(info.get("jobDescription")),
            mode=source_work_mode(remote_type),
            extras={
                "job_req_id": info.get("jobReqId"),
                "job_posting_id": info.get("jobPostingId"),
                "listing_job_id": job_key,
                "time_type": info.get("timeType"),
                "remote_type": remote_type,
                "locations": [
                    loc
                    for loc in (
                        info.get("location"),
                        *(info.get("additionalLocations") or []),
                        listed_location,
                    )
                    if loc
                ],
                "country": country,
                "posted_on": info.get("postedOn"),
                "start_date": info.get("startDate"),
                "board": board.token,
                "collected_at": datetime.now(UTC).isoformat(timespec="seconds"),
            },
        )
        resolved.append((job_key, job))
        if job is not None:
            jobs.append(job)
            raw_records.append(
                {
                    "source": "workday",
                    "source_fingerprint": job.source_fingerprint,
                    "board": board.token,
                    "company": board.company,
                    "job_id": job_key,
                    "detail_url": f"{api}{path}",
                    "listing": posting,
                    "detail": detail,
                }
            )
    return BoardResult(
        jobs,
        listed,
        candidates=considered,
        known=known,
        details_fetched=fetched,
        details_failed=failed,
        detail_errors=errors,
        raw=raw_records,
        resolved=resolved,
    )
