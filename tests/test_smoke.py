"""Smoke tests verifying module imports, CLI wiring, and end-to-end runnability."""

from __future__ import annotations

import importlib
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any, ClassVar

import pytest

from workday_collector import DEFAULT_BOARDS_PATH, load_boards
from workday_collector.location import format_location_display, parse_location
from workday_collector.run import main, run_workday_collection


def test_all_modules_importable() -> None:
    modules = (
        "workday_collector",
        "workday_collector.boards",
        "workday_collector.collector",
        "workday_collector.console",
        "workday_collector.providers",
        "workday_collector.relevance",
        "workday_collector.run",
        "workday_collector.simplify",
        "workday_collector.stapply",
        "workday_collector.location",
        "workday_collector.work_mode",
        "workday_collector.domain.location",
        "workday_collector.domain.normalized_job",
    )
    for name in modules:
        importlib.import_module(name)


@pytest.mark.skipif(
    not DEFAULT_BOARDS_PATH.exists(), reason="config/job_boards.json is local, not in git"
)
def test_registry_loads() -> None:
    boards = load_boards(DEFAULT_BOARDS_PATH)
    assert any(b.provider == "workday" for b in boards)


def test_location_parser_runs() -> None:
    loc = parse_location("Toronto, Ontario, Canada")
    assert loc.country_code == "CA"
    assert format_location_display(parse_location("Remote")) == "Remote"


def test_cli_help_runs() -> None:
    try:
        main(["--help"])
    except SystemExit as exc:
        assert exc.code == 0


def test_run_workday_collection_smoke(tmp_path: Path, monkeypatch) -> None:
    from workday_collector import run as workday_run

    boards_file = tmp_path / "job_boards.json"
    boards_file.write_text(
        json.dumps(
            {
                "boards": [
                    {
                        "provider": "workday",
                        "token": "acme.wd1.myworkdayjobs.com/acme/External",
                        "company": "Acme",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(workday_run, "DEFAULT_BOARDS_PATH", boards_file)
    monkeypatch.setattr(
        workday_run,
        "fetch_simplify",
        lambda: SimpleNamespace(boards=[], listings=[]),
    )
    monkeypatch.setattr(
        workday_run,
        "collect_stapply_jobs",
        lambda: SimpleNamespace(boards=[]),
    )

    class _Resp:
        status_code = 200
        headers: ClassVar[dict[str, str]] = {}

        def json(self) -> dict[str, Any]:
            return {"total": 0, "jobPostings": []}

    class _Session:
        def post(
            self, url: str, params: Any = None, json: Any = None, timeout: int = 30
        ) -> _Resp:
            return _Resp()

        def get(self, url: str, params: Any = None, timeout: int = 30) -> _Resp:
            return _Resp()

    out_dir = tmp_path / "out"
    summary = run_workday_collection(
        out_dir=out_dir,
        session_factory=_Session,
        sleep=lambda _s: None,
    )
    assert not (out_dir / "jobs.jsonl.gz").exists()
    assert (out_dir / "result.json").exists()
    assert Path(summary["history"]["log"]).exists()
    assert (out_dir / summary["package"]["file"]).exists()
    assert (out_dir / summary["package"]["raw"]["file"]).exists()
