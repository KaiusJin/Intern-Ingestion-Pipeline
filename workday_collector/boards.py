"""Workday board registry and URL parsing."""

from __future__ import annotations

import json
import re
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

PROVIDERS = ("workday",)

_WORKDAY_JOBS = re.compile(
    r"https?://([a-z0-9-]+)\.(wd\d+)\.myworkdayjobs\.com/(?:[a-z]{2}-[a-z]{2}/)?([A-Za-z0-9_-]+)",
    re.IGNORECASE,
)
_WORKDAY_SITE = re.compile(
    r"https?://(wd\d+)\.myworkdaysite\.com/(?:[a-z]{2}-[a-z]{2}/)?recruiting/([A-Za-z0-9_-]+)/"
    r"([A-Za-z0-9_-]+)",
    re.IGNORECASE,
)


@dataclass(frozen=True, order=True)
class Board:
    provider: str
    token: str
    company: str | None = None

    @property
    def key(self) -> tuple[str, str]:
        return self.provider, self.token.casefold()


def workday_token(url: str) -> str | None:
    """Return ``host/tenant/site`` for a Workday posting URL, else None."""
    match = _WORKDAY_JOBS.match(url)
    if match:
        tenant, pod, site = match[1].lower(), match[2].lower(), match[3]
        if site.casefold() in {"wday", "job", "jobs"}:
            return None
        return f"{tenant}.{pod}.myworkdayjobs.com/{tenant}/{site}"
    match = _WORKDAY_SITE.match(url)
    if match:
        return f"{match[1].lower()}.myworkdaysite.com/{match[2].lower()}/{match[3]}"
    return None


def board_from_url(url: str | None, company: str | None = None) -> Board | None:
    """Return the Workday board a posting URL belongs to, or None."""
    if not url:
        return None
    token = workday_token(url)
    return Board("workday", token, company or None) if token else None


def merge_boards(*groups: Iterable[Board]) -> list[Board]:
    """Union boards by (provider, token); the first non-empty company name wins."""
    merged: dict[tuple[str, str], Board] = {}
    for group in groups:
        for board in group:
            current = merged.get(board.key)
            if current is None or (not current.company and board.company):
                merged[board.key] = board
    return sorted(merged.values())


def load_boards(path: Path) -> list[Board]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    boards = []
    for row in payload.get("boards", []):
        provider = str(row.get("provider", "")).strip().lower()
        token = str(row.get("token", "")).strip()
        if provider in PROVIDERS and token:
            boards.append(
                Board(provider, token, (row.get("company") or "").strip() or None)
            )
    return merge_boards(boards)
