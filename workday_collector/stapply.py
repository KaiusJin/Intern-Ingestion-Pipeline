"""Discover Workday boards from the Stapply public Parquet dataset (MIT)."""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from workday_collector.boards import Board, board_from_url, merge_boards
from workday_collector.providers import Scope

STAPPLY_PARQUET = "https://stapply.ai/data/jobs.parquet"
_INTERN_SQL = (
    r"\b(intern|interns|internship|co-?op|coop|student|fellows?|fellowship|residency|"
    r"resident|apprentice|trainee|placement)\b"
)


class StapplyUnavailableError(RuntimeError):
    """The Stapply dataset could not be read (moved, offline, or malformed)."""


@dataclass
class StapplyCollection:
    boards: list[Board]
    stats: Counter[str] = field(default_factory=Counter)


def fetch_stapply_workday_rows(
    scope: Scope, source: str = STAPPLY_PARQUET
) -> list[dict[str, Any]]:
    """Query only Workday board URL columns from the remote Parquet file."""
    import duckdb

    countries = sorted(scope.countries)
    placeholders = ", ".join("?" for _ in countries)
    sql = (
        "SELECT DISTINCT url, apply_url, company FROM read_parquet(?) "
        f"WHERE lower(ats_type) = 'workday' AND country_iso IN ({placeholders}) "
        "AND NOT coalesce(is_stale, false) AND regexp_matches(lower(title), ?)"
    )
    connection = duckdb.connect()
    try:
        connection.execute("INSTALL httpfs; LOAD httpfs;")
        cursor = connection.execute(sql, [source, *countries, _INTERN_SQL])
        names = [column[0] for column in cursor.description]
        return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
    except duckdb.Error as exc:
        raise StapplyUnavailableError(f"{type(exc).__name__}: {exc}") from exc
    finally:
        connection.close()


def collect_stapply_jobs(
    scope: Scope,
    *,
    fetch_rows: Callable[[Scope], list[dict[str, Any]]] = fetch_stapply_workday_rows,
) -> StapplyCollection:
    """Return Workday boards discovered in Stapply."""
    rows = fetch_rows(scope)
    found: list[Board] = []
    for row in rows:
        for url in (row.get("url"), row.get("apply_url")):
            board = board_from_url(url, row.get("company"))
            if board is not None:
                found.append(board)
    boards = merge_boards(found)
    return StapplyCollection(
        boards=boards,
        stats=Counter({"rows": len(rows), "boards_discovered": len(boards)}),
    )
