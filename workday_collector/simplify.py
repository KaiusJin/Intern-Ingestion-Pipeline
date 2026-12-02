"""SimplifyJobs community lists: Workday board discovery and gap filling."""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from workday_collector.boards import Board, board_from_url, merge_boards
from workday_collector.domain.location import parse_location
from workday_collector.domain.normalized_job import NormalizedJob, build_source_fingerprint
from workday_collector.providers import Scope
from workday_collector.relevance import (
    pick_location,
    title_kind,
)

LISTINGS = {
    "internships": "https://raw.githubusercontent.com/SimplifyJobs/Summer2026-Internships/dev/.github/scripts/listings.json",
}
CS_CATEGORIES = frozenset(
    {
        "software",
        "ai/ml/data",
        "quant",
        "software engineering",
        "data science, ai & machine learning",
        "quantitative finance",
    }
)
_POSTING_ID = re.compile(
    r"/jobs?/(\d{5,})|([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})"
    r"|_((?:jr|r|req)[-_]?\d{4,}(?:-\d+)?)\b|/(\d{6,})(?:[/?#]|$)",
    re.I,
)
_STOP = re.compile(
    r"\b(inc|llc|ltd|corp|corporation|co|company|the|group|technologies|technology|usa|us|na|labs?)\b"
)
_NOISE = re.compile(r"\b(20\d\d|summer|fall|winter|spring|intern(ship)?|co ?op|\d+)\b")


@dataclass
class SimplifyListing:
    list_name: str
    listing_id: str
    company: str
    title: str
    url: str
    locations: list[str]
    countries: set[str]
    kind: str
    date_posted: int | None
    category: str | None

    @property
    def platform(self) -> str:
        return "workday"


@dataclass
class SimplifySnapshot:
    listings: list[SimplifyListing]
    boards: list[Board]
    stats: Counter[str] = field(default_factory=Counter)


def posting_key(url: str | None) -> str | None:
    """A provider posting id found in a URL, comparable across sources."""
    if not url:
        return None
    match = _POSTING_ID.search(url)
    if not match:
        return None
    return next(group for group in match.groups() if group).lower()


def _company_key(name: str | None) -> str:
    text = re.sub(r"[^a-z0-9 ]", " ", (name or "").lower())
    return " ".join(_STOP.sub(" ", text).split())


def _title_tokens(title: str | None) -> frozenset[str]:
    text = re.sub(r"[^a-z0-9 ]", " ", (title or "").lower())
    return frozenset(_NOISE.sub(" ", text).split())


def parse_listings(
    lists: dict[str, list[dict[str, Any]]], scope: Scope
) -> tuple[list[SimplifyListing], list[Board], Counter[str]]:
    """Active, visible, in-scope listings plus every board their URLs reveal."""
    stats: Counter[str] = Counter()
    listings: list[SimplifyListing] = []
    boards: list[Board] = []
    for list_name, rows in lists.items():
        for row in rows:
            stats[f"{list_name}_rows"] += 1
            board = board_from_url(row.get("url"), row.get("company_name"))
            if board is None:
                continue
            boards.append(board)
            if not row.get("active") or row.get("is_visible") is False:
                continue
            title = str(row.get("title") or "").strip()
            url = str(row.get("url") or "").strip()
            if not title or not url:
                continue
            category = row.get("category")
            kind = title_kind(title, intern_hint=True)
            if kind is None and str(category or "").casefold() in CS_CATEGORIES:
                kind = "internship"
            if kind is None:
                stats["out_of_scope_title"] += 1
                continue
            locations = [str(loc) for loc in row.get("locations") or []]
            countries: set[str] = set()
            is_remote = False
            for location in locations:
                parsed = parse_location(location)
                if parsed.normalized == "remote":
                    is_remote = True
                elif parsed.country_code:
                    countries.add(parsed.country_code)
            countries &= set(scope.countries)
            if not countries and not is_remote:
                stats["out_of_scope_location"] += 1
                continue
            listings.append(
                SimplifyListing(
                    list_name=list_name,
                    listing_id=str(row.get("id") or url),
                    company=str(row.get("company_name") or "").strip(),
                    title=title,
                    url=url,
                    locations=locations,
                    countries=countries,
                    kind=kind,
                    date_posted=row.get("date_posted"),
                    category=category,
                )
            )
            stats["active_in_scope"] += 1
    return listings, merge_boards(boards), stats


class _Index:
    """Match a listing to collected jobs by posting id, else by company + title."""

    def __init__(self, jobs: Iterable[NormalizedJob]):
        self.keys: set[str] = set()
        self.titles: dict[str, list[frozenset[str]]] = defaultdict(list)
        for job in jobs:
            for url in (job.source_url, job.direct_url):
                key = posting_key(url)
                if key:
                    self.keys.add(key)
            self.titles[_company_key(job.company_name)].append(_title_tokens(job.title))

    def __contains__(self, listing: SimplifyListing) -> bool:
        key = posting_key(listing.url)
        if key and key in self.keys:
            return True
        tokens = _title_tokens(listing.title)
        company = _company_key(listing.company)
        candidates = self.titles.get(company, [])
        if not candidates and len(company) >= 4:
            candidates = next(
                (
                    v
                    for k, v in self.titles.items()
                    if len(k) >= 4 and (k.startswith(company) or company.startswith(k))
                ),
                [],
            )
        return any(
            tokens and other and len(tokens & other) / len(tokens | other) >= 0.6
            for other in candidates
        )


def _posted(value: Any) -> Any:
    if isinstance(value, (int, float)) and value > 0:
        return datetime.fromtimestamp(value, UTC).date()
    return None


def gap_fill_jobs(
    listings: list[SimplifyListing], collected: Iterable[NormalizedJob]
) -> list[NormalizedJob]:
    """Listings no other source collected, as ``simplify`` jobs pointing at the employer."""
    index = _Index(collected)
    jobs: dict[str, NormalizedJob] = {}
    for listing in listings:
        if listing in index:
            continue
        job = NormalizedJob(
            source_fingerprint=build_source_fingerprint(
                "simplify", listing.listing_id, listing.url
            ),
            source="simplify",
            source_job_id=listing.listing_id,
            source_url=listing.url,
            direct_url=listing.url,
            title=listing.title,
            company_name=listing.company or None,
            location_text=pick_location(listing.locations, listing.countries),
            date_posted=_posted(listing.date_posted),
            employment_types=["internship"],
            is_remote=any(parse_location(loc).normalized == "remote" for loc in listing.locations)
            or None,
            raw={
                "via": "simplify",
                "list": listing.list_name,
                "category": listing.category,
                "platform": listing.platform,
                "ats_kind": listing.kind,
            },
        )
        jobs[job.source_fingerprint] = job
    return sorted(jobs.values(), key=lambda job: job.source_fingerprint)


def fetch_simplify(
    scope: Scope,
    *,
    get_json: Callable[[str], Any] | None = None,
) -> SimplifySnapshot:
    if get_json is None:
        import requests

        session = requests.Session()
        session.headers["User-Agent"] = "WeCanFindIntern-job-collector/1.0"
        get_json = lambda url: session.get(url, timeout=60).json()
    lists = {name: get_json(url) for name, url in LISTINGS.items()}
    listings, boards, stats = parse_listings(lists, scope)
    stats["boards_discovered"] = len(boards)
    return SimplifySnapshot(listings=listings, boards=boards, stats=stats)
