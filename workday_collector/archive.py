"""Append-only gzip JSONL archives kept next to each run.

* ``raw/<run_id>.jobs.jsonl.gz``: for every job a run ships (a CS internship/co-op
  posting in scope), the unprocessed source data it was built from: the Workday
  listing row and the full detail payload, or for a SimplifyJobs gap fill the listing
  row and the Workday detail payload when fetched. ``source_fingerprint`` links each
  line to the job in the package.
* ``history/<run_id>.http_events.jsonl.gz``: every HTTP response that was not a plain
  success (429, Cloudflare challenge, 5xx, other 4xx, invalid JSON) and every network
  error, with the headers and body excerpt needed to tell them apart afterwards.

Both are kept for ``retention_days`` like packages and logs.
"""

from __future__ import annotations

import gzip
import json
import threading
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from types import TracebackType
from typing import Any, Self


class JsonlArchive:
    """Append-only gzip JSONL writer; use as a context manager."""

    def __init__(self, path: Path | None) -> None:
        self.path = path
        self._lock = threading.Lock()
        self._stack = ExitStack()
        self._handle: Any = None
        self.records = 0

    def __enter__(self) -> Self:
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._handle = self._stack.enter_context(
                gzip.open(self.path, "at", encoding="utf-8")
            )
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()

    def write(self, record: dict[str, Any]) -> None:
        if self._handle is None:
            return
        line = json.dumps(
            {"captured_at": datetime.now(UTC).isoformat(), **record},
            ensure_ascii=False,
            separators=(",", ":"),
            default=str,
        )
        with self._lock:
            self._handle.write(line + "\n")
            self.records += 1

    def close(self) -> None:
        with self._lock:
            self._stack.close()
            self._handle = None

    def stats(self) -> dict[str, Any]:
        size = self.path.stat().st_size if self.path and self.path.exists() else 0
        return {
            "file": f"{self.path.parent.name}/{self.path.name}" if self.path else None,
            "records": self.records,
            "bytes": size,
        }
