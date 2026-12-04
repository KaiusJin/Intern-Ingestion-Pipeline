"""Timestamped logging to stdout and an optional local log file."""

from __future__ import annotations

import threading
from datetime import datetime
from pathlib import Path
from typing import TextIO

_lock = threading.Lock()
_log_handle: TextIO | None = None


def configure_log_file(path: Path | None) -> None:
    """Open (or close when None) a local log file to mirror stdout logs."""
    global _log_handle
    with _lock:
        if _log_handle is not None:
            _log_handle.close()
            _log_handle = None
        if path is not None:
            path.parent.mkdir(parents=True, exist_ok=True)
            _log_handle = path.open("a", encoding="utf-8")


def log(message: str, level: str = "INFO") -> None:
    now_str = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{now_str}] [{level}] {message}"
    with _lock:
        print(line, flush=True)
        if _log_handle is not None:
            _log_handle.write(line + "\n")
            _log_handle.flush()
