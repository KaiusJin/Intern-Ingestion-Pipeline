"""End-to-end tests for the standalone Workday-only local collector entrypoint."""

from __future__ import annotations

import gzip
import json
from pathlib import Path
from typing import Any

from workday_collector.run import run_workday_collection


class _FakeResponse:
    def __init__(self, status_code: int, payload: dict[str, Any] | None = None) -> None:
        self.status_code = status_code
        self._payload = payload or {}
        self.headers: dict[str, str] = {}

    def json(self) -> dict[str, Any]:
        return self._payload


def test_run_workday_collection_end_to_end_local_outputs(tmp_path: Path) -> None:
    boards_file = tmp_path / "job_boards.json"
    boards_file.write_text(
        json.dumps(
            {
                "boards": [
                    {"provider": "greenhouse", "token": "stripe", "company": "Stripe"},
                    {
                        "provider": "workday",
                        "token": "acme.wd1.myworkdayjobs.com/acme/External",
                        "company": "Acme",
                    },
                    {
                        "provider": "workday",
                        "token": "beta.wd5.myworkdayjobs.com/beta/Careers",
                        "company": "Beta",
                    },
                ]
            }
        ),
        encoding="utf-8",
    )

    calls: list[str] = []
    wd1_first_429 = {"hit": False}

    class FakeSession:
        def post(
            self, url: str, params: Any = None, json: Any = None, timeout: int = 30
        ) -> _FakeResponse:
            calls.append(url)
            if "acme.wd1.myworkdayjobs.com" in url:
                if not wd1_first_429["hit"]:
                    wd1_first_429["hit"] = True
                    return _FakeResponse(429)
                return _FakeResponse(
                    200,
                    {
                        "total": 1,
                        "jobPostings": [
                            {
                                "title": "Software Engineer Intern",
                                "externalPath": "/job/Toronto/Software-Engineer-Intern_R1",
                                "locationsText": "Toronto, ON, Canada",
                                "postedOn": "Posted Today",
                                "bulletFields": ["R1"],
                            }
                        ],
                    },
                )
            return _FakeResponse(200, {"total": 0, "jobPostings": []})

        def get(self, url: str, params: Any = None, timeout: int = 30) -> _FakeResponse:
            calls.append(url)
            return _FakeResponse(
                200,
                {
                    "jobPostingInfo": {
                        "jobDescription": "<p>Build backend systems.</p>",
                        "location": "Toronto, ON, Canada",
                        "startDate": "2026-11-30",
                    }
                },
            )

    out_dir = tmp_path / "out"
    summary = run_workday_collection(
        boards_path=boards_file,
        out_dir=out_dir,
        discover=False,
        session_factory=FakeSession,
        sleep=lambda _s: None,
    )

    assert not any("greenhouse" in url for url in calls)
    assert summary["boards_total"] == 2
    assert summary["boards_polled"] == 2
    assert summary["boards_ok"] == 2
    assert summary["jobs_collected"] == 1
    assert summary["rate_limit_cooldowns"] == 1
    assert summary["duration_seconds"] >= 0
    assert summary["collect_seconds"] >= 0

    jobs_path = out_dir / "jobs.jsonl.gz"
    result_path = out_dir / "result.json"
    log_path = Path(summary["output_files"]["log"])
    assert jobs_path.exists()
    assert result_path.exists()
    assert log_path.exists()
    assert log_path.parent == out_dir / "logs"

    with gzip.open(jobs_path, "rt", encoding="utf-8") as handle:
        lines = [json.loads(line) for line in handle]
    assert len(lines) == 1
    assert lines[0]["source"] == "workday"
    assert lines[0]["title"] == "Software Engineer Intern"

    saved_summary = json.loads(result_path.read_text(encoding="utf-8"))
    assert saved_summary["boards_polled"] == 2
    assert saved_summary["rate_limit_cooldowns"] == 1
    assert saved_summary["pods"] == {
        "workday:wd1.myworkdayjobs.com": 1,
        "workday:wd5.myworkdayjobs.com": 1,
    }
    assert saved_summary["pod_stats"]["workday:wd1.myworkdayjobs.com"]["rate_limited"] == 1
    assert saved_summary["pod_stats"]["workday:wd1.myworkdayjobs.com"]["jobs_kept"] == 1
    assert saved_summary["pod_stats"]["workday:wd5.myworkdayjobs.com"]["rate_limited"] == 0
    assert len(saved_summary["slowest_boards"]) == 2

    log_text = log_path.read_text(encoding="utf-8")
    assert "Workday collection started" in log_text
    assert "Per-pod summary" in log_text
    assert "Slowest boards" in log_text
    assert "Workday collection finished" in log_text
    assert "429_cooldowns=1" in log_text


def test_load_workday_boards_appends_new_discoveries_to_registry_end(
    tmp_path: Path, monkeypatch
) -> None:
    from types import SimpleNamespace

    from workday_collector import run as workday_run
    from workday_collector.boards import Board
    from workday_collector.providers import Scope

    boards_file = tmp_path / "job_boards.json"
    boards_file.write_text(
        json.dumps(
            {
                "note": "test",
                "boards": [
                    {
                        "provider": "workday",
                        "token": "acme.wd1.myworkdayjobs.com/acme/External",
                        "company": "Acme",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    discovered = Board("workday", "newco.wd5.myworkdayjobs.com/newco/Careers", "NewCo")
    monkeypatch.setattr(
        workday_run,
        "fetch_simplify",
        lambda _scope: SimpleNamespace(boards=[discovered], listings=[]),
    )
    monkeypatch.setattr(
        workday_run,
        "collect_stapply_jobs",
        lambda _scope: SimpleNamespace(boards=[]),
    )

    boards, listings, stats = workday_run.load_workday_boards(
        boards_file, scope=Scope(), discover=True
    )
    assert len(boards) == 2
    assert listings == []
    assert stats["appended_to_registry"] == 1

    saved = json.loads(boards_file.read_text(encoding="utf-8"))
    assert len(saved["boards"]) == 2
    assert saved["boards"][-1] == {
        "provider": "workday",
        "token": "newco.wd5.myworkdayjobs.com/newco/Careers",
        "company": "NewCo",
    }


def test_fill_simplify_workday_gaps_fetches_missed_workday_jd() -> None:
    from workday_collector.run import fill_simplify_workday_gaps
    from workday_collector.simplify import SimplifyListing

    missed_listing = SimplifyListing(
        list_name="internships",
        listing_id="sim-1",
        company="Acme",
        title="Quantitative Developer Program",
        url="https://acme.wd5.myworkdayjobs.com/en-US/External/job/Toronto/Quant-Dev_R99",
        locations=["Toronto, ON, Canada"],
        countries={"CA"},
        category="Quant",
        kind="internship",
        date_posted=None,
    )

    requested_urls: list[str] = []

    class FakeSession:
        def get(self, url: str, timeout: int = 20) -> _FakeResponse:
            requested_urls.append(url)
            return _FakeResponse(
                200,
                {
                    "jobPostingInfo": {
                        "jobDescription": (
                            "<p>Build low-latency trading infrastructure and quantitative "
                            "research pipelines with our engineering team.</p>"
                        )
                    }
                },
            )

    filled, stats = fill_simplify_workday_gaps(
        [],
        [missed_listing],
        session_factory=FakeSession,
        sleep=lambda _s: None,
    )
    assert requested_urls == [
        "https://acme.wd5.myworkdayjobs.com/wday/cxs/acme/External/job/Toronto/Quant-Dev_R99"
    ]
    assert len(filled) == 1
    assert filled[0].source == "simplify"
    assert "low-latency trading infrastructure" in (filled[0].description or "")
    assert stats["reference"] == 1
    assert stats["covered"] == 0
    assert stats["gap_filled"] == 1
    assert stats["descriptions_fetched"] == 1
    assert stats["descriptions_missing"] == 0
