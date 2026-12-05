"""What earlier runs already emitted, so each run only fetches and ships new postings.

The first run (no store yet, or ``--full``) fetches every in-scope posting and its
package is kept as the baseline. Later runs still list every board (the only way to
discover new postings), but request the detail page only for postings whose
Workday job ID is not in the store, and their package holds only those new jobs.

The store keeps, per board, every CS intern/co-op posting ID that passed the title
and location pre-filter, with ``kept`` telling whether its detail was in scope.
Out-of-scope postings are remembered too, so they are not fetched again.

A slim catalog of every job emitted so far (no descriptions) lets the SimplifyJobs
gap fill tell which listings are already covered by an earlier package.
"""

from __future__ import annotations

import gzip
import json
import re
import threading
from collections.abc import Iterable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from ingestion_domain.normalized_job import NormalizedJob

STORE_VERSION = 1
# A posting not listed for this long is dropped from the store (it may come back as new).
FORGET_AFTER_DAYS = 183
_CATALOG_FIELDS = (
    "source_fingerprint",
    "source",
    "source_url",
    "direct_url",
    "title",
    "company_name",
)
# Workday paths end with the requisition ID: /job/City/Title_JR2027176 or ..._R-12345-1.
_PATH_ID = re.compile(r"_([A-Za-z]{0,6}[-_]?\d[\w-]*)$")


def posting_id(path: str, posting: dict[str, Any] | None = None) -> str:
    """Stable Workday job ID for a listing row: requisition ID when visible, else the path."""
    last = path.rstrip("/").rsplit("/", 1)[-1]
    match = _PATH_ID.search(last)
    if match:
        return match[1].upper()
    for field in (posting or {}).get("bulletFields") or []:
        text = str(field).strip()
        if re.fullmatch(r"[A-Za-z]{0,6}[-_]?\d[\w-]*", text):
            return text.upper()
    return path


class SeenStore:
    def __init__(
        self,
        payload: dict[str, Any] | None = None,
        *,
        today: date | None = None,
        exists: bool = False,
    ) -> None:
        payload = payload or {}
        self.boards: dict[str, dict[str, dict[str, Any]]] = payload.get("boards") or {}
        self.simplify: dict[str, dict[str, Any]] = payload.get("simplify") or {}
        self.today = (today or datetime.now(UTC).date()).isoformat()
        self.exists = exists
        self._lock = threading.Lock()
        self.added = 0
        self.refreshed = 0

    # ----------------------------------------------------------------- workday postings

    def known(self, board_token: str, job_id: str) -> bool:
        """True if seen before; refreshes its last-seen date."""
        with self._lock:
            entry = self.boards.get(board_token.casefold(), {}).get(job_id)
            if entry is None:
                return False
            entry["last"] = self.today
            self.refreshed += 1
            return True

    def add(self, board_token: str, job_id: str, job: NormalizedJob | None) -> None:
        with self._lock:
            board = self.boards.setdefault(board_token.casefold(), {})
            first = (board.get(job_id) or {}).get("first", self.today)
            board[job_id] = {
                "first": first,
                "last": self.today,
                "kept": job is not None,
                "fp": job.source_fingerprint if job is not None else None,
            }
            self.added += 1

    # ----------------------------------------------------------------- simplify listings

    def simplify_known(self, listing_id: str) -> bool:
        with self._lock:
            entry = self.simplify.get(listing_id)
            if entry is not None:
                entry["last"] = self.today
            return entry is not None

    def simplify_add(self, listing_id: str) -> None:
        with self._lock:
            first = (self.simplify.get(listing_id) or {}).get("first", self.today)
            self.simplify[listing_id] = {"first": first, "last": self.today}

    # ----------------------------------------------------------------- persistence

    def stats(self) -> dict[str, Any]:
        with self._lock:
            postings = sum(len(b) for b in self.boards.values())
            kept = sum(
                1 for b in self.boards.values() for e in b.values() if e.get("kept")
            )
            return {
                "existed": self.exists,
                "boards": len(self.boards),
                "postings": postings,
                "postings_in_scope": kept,
                "simplify_listings": len(self.simplify),
                "added_this_run": self.added,
                "refreshed_this_run": self.refreshed,
            }

    def _prune(self) -> int:
        cutoff = (
            date.fromisoformat(self.today) - timedelta(days=FORGET_AFTER_DAYS)
        ).isoformat()
        dropped = 0
        for board in list(self.boards):
            entries = self.boards[board]
            for key in [
                k for k, e in entries.items() if str(e.get("last", "")) < cutoff
            ]:
                del entries[key]
                dropped += 1
            if not entries:
                del self.boards[board]
        for key in [
            k for k, e in self.simplify.items() if str(e.get("last", "")) < cutoff
        ]:
            del self.simplify[key]
            dropped += 1
        return dropped

    @classmethod
    def load(cls, path: Path) -> SeenStore:
        if not path.exists():
            return cls()
        with gzip.open(path, "rt", encoding="utf-8") as handle:
            payload = json.load(handle)
        if not isinstance(payload, dict) or payload.get("version") != STORE_VERSION:
            raise ValueError(f"{path}: unsupported seen-store format")
        return cls(payload, exists=True)

    def save(self, path: Path) -> int:
        with self._lock:
            dropped = self._prune()
            payload = {
                "version": STORE_VERSION,
                "updated": self.today,
                "boards": self.boards,
                "simplify": self.simplify,
            }
        _write_gz_atomic(path, json.dumps(payload, separators=(",", ":")))
        return dropped


# --------------------------------------------------------------------------- catalog


class CatalogJob(NormalizedJob):
    """A slim emitted job plus the day it was emitted."""

    emitted: str | None = None


def load_catalog(path: Path) -> list[CatalogJob]:
    """Slim records of every job emitted so far (for SimplifyJobs coverage matching)."""
    if not path.exists():
        return []
    jobs: list[CatalogJob] = []
    with gzip.open(path, "rt", encoding="utf-8") as handle:
        for line in handle:
            if not line.strip():
                continue
            try:
                record = json.loads(line)
                # Catalogs written before ``emitted`` kept the day in ``raw``.
                record.setdefault("emitted", (record.pop("raw", None) or {}).get("emitted"))
                jobs.append(CatalogJob.model_validate(record))
            except (ValueError, ValidationError):
                continue
    return jobs


def save_catalog(path: Path, previous: Iterable[CatalogJob], new: Iterable[NormalizedJob]) -> int:
    """Append ``new`` (slimmed) to the catalog; drop entries emitted over 6 months ago."""
    cutoff = (datetime.now(UTC).date() - timedelta(days=FORGET_AFTER_DAYS)).isoformat()
    today = datetime.now(UTC).date().isoformat()
    merged: dict[str, CatalogJob] = {}
    for job in previous:
        if (job.emitted or today) >= cutoff:
            merged[job.source_fingerprint] = job
    for job in new:
        slim = CatalogJob.model_validate(
            {**{field: getattr(job, field) for field in _CATALOG_FIELDS}, "emitted": today}
        )
        merged.setdefault(job.source_fingerprint, slim)
    lines = "".join(job.model_dump_json() + "\n" for job in merged.values())
    _write_gz_atomic(path, lines)
    return len(merged)


def _write_gz_atomic(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with gzip.open(tmp, "wt", encoding="utf-8") as handle:
        handle.write(text)
    tmp.replace(path)
