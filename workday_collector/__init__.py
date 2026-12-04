"""Standalone Workday job collector."""

from pathlib import Path

from workday_collector.boards import Board, board_from_url, load_boards
from workday_collector.collector import AtsCollection, collect_ats_jobs

DEFAULT_BOARDS_PATH = (
    Path(__file__).resolve().parent.parent / "config" / "job_boards.json"
)

__all__ = [
    "DEFAULT_BOARDS_PATH",
    "AtsCollection",
    "Board",
    "board_from_url",
    "collect_ats_jobs",
    "load_boards",
]
