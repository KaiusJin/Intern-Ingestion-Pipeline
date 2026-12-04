"""Retry / give-up policy, ops telemetry, history retention, incremental packages, raw JSON."""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from workday_collector.archive import JsonlArchive
from workday_collector.boards import Board
from workday_collector.collector import CollectorConfig, HttpClient, collect_ats_jobs
from workday_collector.history import (
    backoff_active,
    prune_old_files,
    rate_scale_for,
    update_backoff,
    write_run_history,
)
from workday_collector.ops import HttpMetrics, latency_summary
from workday_collector.providers import fetch_workday
from workday_collector.seen import SeenStore, posting_id
from workday_collector.throttle import (
    CLOUDFLARE_BOARD_MAX_CHALLENGES,
    POD_SKIP_CONSECUTIVE_THROTTLED,
    RATE_LIMIT_MAX_RETRIES,
    CloudflareChallengeError,
    GlobalLimiter,
    PodAbandonedError,
    PodBreaker,
    PodLimiter,
    RateLimitedError,
    RunGuard,
    classify_response,
)

CF_HTML = (
    "<!DOCTYPE html><html><title>Just a moment...</title>"
    "<script src='/cdn-cgi/challenge-platform/x'></script></html>"
)


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += max(0.0, seconds)


class Resp:
    def __init__(
        self,
        status: int,
        payload: Any = None,
        headers: dict[str, str] | None = None,
        text: str = "",
    ) -> None:
        self.status_code = status
        self._payload = payload if payload is not None else {}
        self.headers = headers or {"Content-Type": "application/json"}
        self.text = text
        self.content = (text or json.dumps(self._payload)).encode()

    def json(self) -> Any:
        return self._payload


def challenge() -> Resp:
    return Resp(
        429,
        headers={"Content-Type": "text/html", "cf-mitigated": "challenge"},
        text=CF_HTML,
    )


class ScriptedSession:
    """Returns responses from a script, then ``default`` forever; counts calls."""

    def __init__(self, script: list[Resp], default: Resp | None = None) -> None:
        self.script = list(script)
        self.default = default or Resp(200, {"total": 0, "jobPostings": []})
        self.calls = 0

    def _next(self) -> Resp:
        self.calls += 1
        return self.script.pop(0) if self.script else self.default

    def get(self, url: str, params: Any = None, timeout: Any = None) -> Resp:
        return self._next()

    def post(
        self, url: str, params: Any = None, json: Any = None, timeout: Any = None
    ) -> Resp:
        return self._next()


def make_client(
    session: Any,
    clock: FakeClock,
    guard: RunGuard | None = None,
    events: JsonlArchive | None = None,
) -> HttpClient:
    return HttpClient(
        session,
        pod="workday:wd1.myworkdayjobs.com",
        limiter=GlobalLimiter(100.0, clock=clock),
        guard=guard or RunGuard(clock=clock, sleep=clock.sleep),
        metrics=HttpMetrics(clock),
        pod_limiter=PodLimiter(100.0, clock=clock),
        clock=clock,
        log=lambda *_a, **_k: None,
        events=events,
    )


# --------------------------------------------------------------------------- classification


def test_classify_cloudflare_challenge_and_plain_429() -> None:
    assert classify_response(403, {"cf-mitigated": "challenge"}) == "cf_challenge"
    assert (
        classify_response(429, {"Content-Type": "text/html"}, CF_HTML) == "cf_challenge"
    )
    assert (
        classify_response(429, {"Content-Type": "text/html"}, "error code: 1015")
        == "cf_block"
    )
    assert (
        classify_response(429, {"Content-Type": "application/json"}, "{}")
        == "rate_limited"
    )
    assert classify_response(200, {"Content-Type": "application/json"}) == "ok"
    assert classify_response(422, {}) == "missing"
    assert classify_response(None, {}) == "network"


# --------------------------------------------------------------------------- retry / give-up


def test_plain_429_is_retried_ten_times_then_trips_the_pod() -> None:
    clock = FakeClock()
    session = ScriptedSession([], default=Resp(429))
    client = make_client(session, clock)
    with pytest.raises(RateLimitedError):
        client("https://acme.wd1.myworkdayjobs.com/x", json={})
    assert session.calls == RATE_LIMIT_MAX_RETRIES + 1 == 11
    assert client.breaker.state == "cooling"


def test_429_then_success_returns_payload_and_backs_off() -> None:
    clock = FakeClock()
    session = ScriptedSession([Resp(429), Resp(200, {"ok": 1})])
    client = make_client(session, clock)
    t0 = clock.now
    assert client("https://acme.wd1.myworkdayjobs.com/x", json={}) == {"ok": 1}
    assert clock.now - t0 >= 13  # first rung of the ladder (15 s, jittered)
    assert client.pod_limiter.decreases == 1


def test_long_retry_after_abandons_pod() -> None:
    clock = FakeClock()
    session = ScriptedSession([Resp(429, headers={"Retry-After": "3600"})])
    client = make_client(session, clock)
    with pytest.raises(PodAbandonedError):
        client("https://acme.wd1.myworkdayjobs.com/x")
    assert session.calls == 1


def test_twenty_challenges_in_a_row_abandon_the_pod() -> None:
    clock = FakeClock()
    guard = RunGuard(clock=clock, sleep=clock.sleep)
    session = ScriptedSession([], default=challenge())
    client = make_client(session, clock, guard=guard)
    with pytest.raises(PodAbandonedError) as info:
        client("https://acme.wd1.myworkdayjobs.com/x")
    assert info.value.cloudflare
    assert session.calls == POD_SKIP_CONSECUTIVE_THROTTLED == 20
    assert not guard.aborted and guard.cf_challenges == 20
    with pytest.raises(PodAbandonedError):  # the pod's next request is refused
        client("https://acme.wd1.myworkdayjobs.com/y")
    assert session.calls == 20


def test_board_skipped_after_twenty_challenges_with_successes_between() -> None:
    clock = FakeClock()
    script = [
        r
        for _ in range(CLOUDFLARE_BOARD_MAX_CHALLENGES)
        for r in (challenge(), Resp(200, {}))
    ]
    session = ScriptedSession(script)
    client = make_client(session, clock)
    with pytest.raises(CloudflareChallengeError):
        for _ in range(CLOUDFLARE_BOARD_MAX_CHALLENGES):
            client("https://acme.wd1.myworkdayjobs.com/x")
    assert client.breaker.state != "abandoned"


def test_success_resets_the_consecutive_count() -> None:
    clock = FakeClock()
    script = [*[challenge()] * 19, Resp(200, {"ok": 1})] * 2
    client = make_client(ScriptedSession(script), clock)
    assert client("https://acme.wd1.myworkdayjobs.com/x") == {"ok": 1}
    client.reset_board()  # next board: isolate the pod rule from the board rule
    assert client("https://acme.wd1.myworkdayjobs.com/x") == {"ok": 1}
    assert client.breaker.max_consecutive_429 == 19
    assert client.breaker.state == "healthy"


def test_challenge_then_success_recovers() -> None:
    clock = FakeClock()
    guard = RunGuard(clock=clock, sleep=clock.sleep)
    session = ScriptedSession([challenge(), Resp(200, {"ok": 1})])
    client = make_client(session, clock, guard=guard)
    assert client("https://acme.wd1.myworkdayjobs.com/x") == {"ok": 1}
    assert not guard.aborted and guard.cf_challenges == 1


def test_pod_breaker_abandons_on_second_exhaustion() -> None:
    breaker = PodBreaker()
    breaker.on_exhausted(0.0)
    assert breaker.state == "cooling"
    breaker.on_exhausted(0.0)
    assert breaker.state == "abandoned"


def test_pod_limiter_halves_on_throttle_and_recovers_per_success() -> None:
    limiter = PodLimiter(1.0, clock=FakeClock())
    for _ in range(10):
        limiter.on_throttle()
    assert limiter.rps == pytest.approx(0.05)  # floor
    for _ in range(19):
        limiter.on_success()
    assert limiter.rps == pytest.approx(1.0)
    assert limiter.snapshot()["lowest_rps"] == pytest.approx(0.05)


def test_pods_slow_down_independently() -> None:
    clock = FakeClock()
    slow = make_client(ScriptedSession([challenge(), Resp(200, {})]), clock)
    fast = make_client(ScriptedSession([Resp(200, {})]), clock)
    slow("https://a.wd3.myworkdayjobs.com/x")
    fast("https://b.wd1.myworkdayjobs.com/x")
    assert slow.pod_limiter.decreases == 1 and fast.pod_limiter.decreases == 0


def test_global_limiter_is_a_fixed_ceiling() -> None:
    clock = FakeClock()
    limiter = GlobalLimiter(2.0, clock=clock, rng=__import__("random").Random(1))
    waits = [limiter.reserve() for _ in range(5)]
    assert waits[0] == 0 and waits[-1] > 1.0


# --------------------------------------------------------------------------- collector


def _boards(n: int, pod: str = "wd1") -> list[Board]:
    return [
        Board("workday", f"t{i}.{pod}.myworkdayjobs.com/t{i}/External", f"T{i}")
        for i in range(n)
    ]


def test_collect_skips_pod_after_twenty_challenges_in_a_row() -> None:
    clock = FakeClock()
    sessions: list[ScriptedSession] = []

    def factory() -> ScriptedSession:
        sessions.append(ScriptedSession([], default=challenge()))
        return sessions[-1]

    result = collect_ats_jobs(
        [*_boards(3, "wd3"), *_boards(1, "wd1")],
        session_factory=factory,
        sleep=clock.sleep,
        clock=clock,
        rotation_seed=1,
        config=CollectorConfig(max_rps=100, pod_max_rps=100, max_concurrent_pods=1),
    )
    assert result.aborted is None
    wd3 = result.pod_stats["workday:wd3.myworkdayjobs.com"]
    assert wd3["state"] == "abandoned" and wd3["boards_skipped"] == 3
    assert wd3["http"]["requests"] == POD_SKIP_CONSECUTIVE_THROTTLED
    assert wd3["http"]["cloudflare_challenges"] == POD_SKIP_CONSECUTIVE_THROTTLED
    assert result.stats["boards_skipped_cloudflare"] == 4  # wd1 too: all challenges


def test_collect_records_per_board_and_pod_metrics() -> None:
    clock = FakeClock()
    result = collect_ats_jobs(
        _boards(3),
        session_factory=lambda: ScriptedSession([]),
        sleep=clock.sleep,
        clock=clock,
        rotation_seed=1,
        config=CollectorConfig(max_rps=100, pod_max_rps=100),
    )
    assert result.stats["boards_ok"] == 3
    pod = result.pod_stats["workday:wd1.myworkdayjobs.com"]
    assert pod["http"]["requests"] == 6  # "intern" + "co-op" search per board
    assert pod["http"]["status_counts"] == {"200": 6}
    assert pod["boards_polled"] == 3 and pod["pacing"]["decreases"] == 0
    assert all(r["requests"] == 2 and r["status"] == "ok" for r in result.board_records)
    assert result.http["latency_seconds"]["count"] == 6


def test_deadline_skips_remaining_boards() -> None:
    clock = FakeClock()
    guard = RunGuard(clock=clock, sleep=clock.sleep, deadline_seconds=0.5)

    class Slow(ScriptedSession):
        def _next(self) -> Resp:
            clock.now += 1
            return super()._next()

    result = collect_ats_jobs(
        _boards(5),
        session_factory=lambda: Slow([]),
        sleep=clock.sleep,
        clock=clock,
        rotation_seed=1,
        guard=guard,
        config=CollectorConfig(max_rps=100, pod_max_rps=100),
    )
    assert result.aborted == "deadline"
    assert result.stats["boards_skipped_deadline"] >= 4


# --------------------------------------------------------------------------- incremental


POSTING = {
    "title": "Software Engineer Intern",
    "externalPath": "/job/Toronto/Software-Engineer-Intern_R123",
    "locationsText": "Toronto, Ontario, Canada",
    "bulletFields": ["R123"],
}
DETAIL = {
    "jobPostingInfo": {
        "title": "Software Engineer Intern",
        "location": "Toronto, Ontario, Canada",
        "country": {"descriptor": "Canada"},
        "jobReqId": "R123",
        "externalUrl": "https://acme.wd1.myworkdayjobs.com/External/job/Toronto/Software-Engineer-Intern_R123",
        "jobDescription": "<p>Build things with Python and distributed systems.</p>",
        "startDate": "2026-11-01",
    }
}


class BoardSession:
    """One board with one CS intern posting; counts detail requests."""

    def __init__(self) -> None:
        self.details = 0

    def post(
        self, url: str, params: Any = None, json: Any = None, timeout: Any = None
    ) -> Resp:
        return Resp(200, {"total": 1, "jobPostings": [POSTING]})

    def get(self, url: str, params: Any = None, timeout: Any = None) -> Resp:
        self.details += 1
        return Resp(200, DETAIL)


def test_posting_id_prefers_requisition_id() -> None:
    assert posting_id("/job/Toronto/Software-Engineer-Intern_R123") == "R123"
    assert posting_id("/job/X/Title_JR2027176-1") == "JR2027176-1"
    assert posting_id("/job/X/Title", {"bulletFields": ["REQ-42"]}) == "REQ-42"
    assert posting_id("/job/X/Title") == "/job/X/Title"


def test_fetch_workday_skips_known_ids_in_incremental_mode() -> None:
    clock = FakeClock()
    session = BoardSession()
    client = make_client(session, clock)
    board = Board("workday", "acme.wd1.myworkdayjobs.com/acme/External", "Acme")
    seen = SeenStore()
    first = fetch_workday(board, client, seen, full=True)
    assert len(first.jobs) == 1 and session.details == 1
    assert first.raw[0]["detail"] == DETAIL and first.raw[0]["listing"] == POSTING
    # fetch_workday only reads the store; the caller records what it shipped.
    assert seen.stats()["postings"] == 0
    for job_id, job in first.resolved:
        seen.add(board.token, job_id, job)
    second = fetch_workday(board, client, seen, full=False)
    assert second.jobs == [] and second.known == 1 and session.details == 1


def _run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, **kwargs: Any
) -> dict[str, Any]:
    from workday_collector import run as workday_run

    boards_file = tmp_path / "job_boards.json"
    if not boards_file.exists():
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
            )
        )
    monkeypatch.setattr(workday_run, "DEFAULT_BOARDS_PATH", boards_file)
    monkeypatch.setattr(
        workday_run,
        "fetch_simplify",
        lambda: SimpleNamespace(boards=[], listings=[]),
    )
    monkeypatch.setattr(
        workday_run, "collect_stapply_jobs", lambda: SimpleNamespace(boards=[])
    )
    return workday_run.run_workday_collection(
        out_dir=tmp_path / "out",
        session_factory=kwargs.pop("session_factory", BoardSession),
        sleep=lambda _s: None,
        **kwargs,
    )


def _lines(path: Path) -> list[dict[str, Any]]:
    with gzip.open(path, "rt", encoding="utf-8") as handle:
        return [json.loads(line) for line in handle if line.strip()]


def test_first_run_is_full_baseline_then_incremental(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    out = tmp_path / "out"
    out.mkdir()
    (out / "jobs.jsonl.gz").write_bytes(gzip.compress(b'{"legacy": true}\n'))

    first = _run(tmp_path, monkeypatch)
    assert first["mode"] == "full" and first["status"] == "ok"
    assert first["jobs"]["package"] == 1
    assert first["legacy_archived"] and (out / first["legacy_archived"][0]).exists()
    assert (out / first["package"]["baseline_file"]).exists()
    raw = _lines(out / first["package"]["raw"]["file"])
    assert len(raw) == 1 and raw[0]["detail"]["jobPostingInfo"]["jobReqId"] == "R123"
    assert not (out / "jobs.jsonl.gz").exists()  # moved to baseline/, not copied
    assert (
        raw[0]["source_fingerprint"]
        == _lines(out / first["package"]["file"])[0]["source_fingerprint"]
    )

    time.sleep(1.1)  # distinct run_id
    second = _run(tmp_path, monkeypatch)
    assert second["mode"] == "incremental"
    assert second["jobs"]["package"] == 0
    assert second["postings"]["known_skipped"] == 1
    assert second["postings"]["details_fetched"] == 0
    assert _lines(out / second["package"]["file"]) == []
    # Earlier packages and raw files are kept, and the index lists both runs.
    assert (out / first["package"]["file"]).exists()
    assert (out / first["package"]["raw"]["file"]).exists()
    index = [
        json.loads(line)
        for line in (out / "packages" / "index.jsonl").read_text().splitlines()
    ]
    assert [line["mode"] for line in index] == ["full", "incremental"]
    assert (
        index[0]["sha256"]
        == hashlib.sha256((out / first["package"]["file"]).read_bytes()).hexdigest()
    )
    assert json.loads((out / "result.json").read_text())["run_id"] == second["run_id"]


def test_force_full_reships_everything(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _run(tmp_path, monkeypatch)
    time.sleep(1.1)
    again = _run(tmp_path, monkeypatch, force_full=True)
    assert again["mode"] == "full" and again["jobs"]["package"] == 1


def test_crash_before_package_index_loses_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A crash while writing outputs leaves the postings unseen and records the crash."""
    from workday_collector import run as workday_run

    def broken(*_a: Any, **_k: Any) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(workday_run, "_write_jobs_jsonl_gz", broken)
    with pytest.raises(OSError, match="disk full"):
        _run(tmp_path, monkeypatch)
    out = tmp_path / "out"
    assert not (out / "state" / "seen.json.gz").exists()
    assert not (out / "result.json").exists()
    runs = [
        json.loads(line)
        for line in (out / "history" / "runs.jsonl").read_text().splitlines()
    ]
    assert runs[-1]["status"] == "crashed" and "disk full" in runs[-1]["error"]
    crashed = json.loads((out / "history" / runs[-1]["result_file"]).read_text())
    assert "OSError" in crashed["traceback"] and crashed["code"]["source_sha256"]

    monkeypatch.undo()
    time.sleep(1.1)
    again = _run(tmp_path, monkeypatch)
    assert again["mode"] == "full" and again["jobs"]["package"] == 1


def test_unexpected_payload_is_located_and_fails_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Broken(BoardSession):
        def post(
            self, url: str, params: Any = None, json: Any = None, timeout: Any = None
        ) -> Resp:
            return Resp(200, {"total": 1, "jobPostings": [42]})

    summary = _run(tmp_path, monkeypatch, session_factory=Broken)
    assert summary["status"] == "failed"
    error = summary["failed_boards"][0]["error"]
    assert error.startswith("AttributeError") and " @ providers.py:" in error


def test_abnormal_responses_are_written_to_http_events(tmp_path: Path) -> None:
    clock = FakeClock()
    session = ScriptedSession(
        [Resp(429, headers={"Retry-After": "2", "cf-ray": "1-YYZ"}), Resp(503)],
        default=Resp(200, {"ok": True}),
    )
    path = tmp_path / "events.jsonl.gz"
    with JsonlArchive(path) as events:
        client = make_client(session, clock, events=events)
        assert client("https://acme.wd1.myworkdayjobs.com/x") == {"ok": True}
        assert events.stats()["records"] == 2
    rows = _lines(path)
    assert [(r["status"], r["kind"], r["action"]) for r in rows] == [
        (429, "rate_limited", "retry"),
        (503, "transient", "retry"),
    ]
    assert rows[0]["headers"]["cf-ray"] == "1-YYZ" and rows[0]["wait_s"] >= 2


def test_gap_fill_retries_listing_whose_jd_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A listing whose JD fetch failed ships now and is tried again next run."""
    from workday_collector import run as workday_run

    url = "https://acme.wd1.myworkdayjobs.com/External/job/Toronto/SWE-Intern_R9"
    listing = SimpleNamespace(listing_id="L1", platform="workday")
    stub = SimpleNamespace(source_job_id="L1", source_url=url)
    monkeypatch.setattr(workday_run, "gap_fill_jobs", lambda _l, _c: [_job(stub)])

    def failing(_url: str) -> Any:
        raise RateLimitedError("429 x10")

    seen = SeenStore()
    _, first = workday_run.fill_simplify_workday_gaps(
        [], [listing], seen=seen, full=False, client=failing, guard=None
    )
    assert first["retry_next_run"] == 1 and not seen.simplify_known("L1")
    filled, second = workday_run.fill_simplify_workday_gaps(
        [], [listing], seen=seen, full=False, client=lambda _u: DETAIL, guard=None
    )
    assert second.get("retry_next_run", 0) == 0 and seen.simplify_known("L1")
    assert filled[0].description and "Python" in filled[0].description


def _job(stub: Any) -> Any:
    from workday_collector.domain.normalized_job import NormalizedJob

    return NormalizedJob.model_validate(
        {
            "source_fingerprint": "fp-L1",
            "source": "simplify",
            "source_job_id": stub.source_job_id,
            "source_url": stub.source_url,
            "title": "Software Engineer Intern",
            "company_name": "Acme",
        }
    )


# --------------------------------------------------------------------------- metrics


def test_latency_summary_percentiles() -> None:
    summary = latency_summary([0.1 * i for i in range(1, 101)])
    assert summary["count"] == 100 and summary["max"] == pytest.approx(10.0)
    assert summary["p50"] == pytest.approx(5.0, abs=0.11)


def test_http_metrics_counts_timeouts_and_bytes() -> None:
    clock = FakeClock()
    metrics = HttpMetrics(clock)
    metrics.begin("p", "h")
    metrics.end("p", status=None, kind="network", seconds=30, error="ReadTimeout")
    metrics.begin("p", "h")
    metrics.end(
        "p",
        status=200,
        kind="ok",
        seconds=1,
        bytes_in=500,
        bytes_out=50,
        cf_ray="abc-YYZ",
    )
    totals = metrics.totals()
    assert totals["timeouts"] == 1 and totals["bytes_in"] == 500
    assert metrics.pod_snapshot("p")["cloudflare_colos"] == {"YYZ": 1}


# --------------------------------------------------------------------------- history / retention / backoff


def test_history_appends_and_never_overwrites(tmp_path: Path) -> None:
    summary = {
        "run_id": "r1",
        "status": "ok",
        "started_at": datetime.now(UTC).isoformat(),
    }
    first = write_run_history(tmp_path, "r1", summary, [{"board": "a"}])
    second = write_run_history(tmp_path, "r1", summary, [{"board": "b"}])
    assert first["result"] != second["result"]
    assert len((tmp_path / "runs.jsonl").read_text().splitlines()) == 2
    assert _lines(Path(second["boards"]))[0]["board"] == "b"


def test_prune_only_removes_files_older_than_retention(tmp_path: Path) -> None:
    packages = tmp_path / "packages"
    packages.mkdir()
    old, new = packages / "old.jobs.jsonl.gz", packages / "new.jobs.jsonl.gz"
    old.write_text("x")
    new.write_text("y")
    seven_months = time.time() - 210 * 86400
    os.utime(old, (seven_months, seven_months))
    index = packages / "index.jsonl"
    index.write_text(
        json.dumps(
            {"started_at": (datetime.now(UTC) - timedelta(days=210)).isoformat()}
        )
        + "\n"
        + json.dumps({"started_at": datetime.now(UTC).isoformat()})
        + "\n"
    )
    os.utime(index, (seven_months, seven_months))
    removed = prune_old_files([packages], retention_days=183)
    assert removed == [str(old)]
    assert new.exists() and index.exists()
    assert len(index.read_text().splitlines()) == 1


def test_backoff_slows_down_then_skips_at_most_one_day(tmp_path: Path) -> None:
    path = tmp_path / "backoff.json"
    now = datetime(2026, 12, 3, 0, 30, tzinfo=UTC)
    nxt = now + timedelta(hours=23, minutes=30)  # next 00:00 run

    def throttled(state: dict[str, Any]) -> dict[str, Any]:
        return update_backoff(
            path, state, throttled_out=True, abort_reason="cloudflare", now=now
        )

    first = throttled({})
    assert not backoff_active(first, nxt) and rate_scale_for(first) == 0.5
    assert not first["needs_attention"]
    second = throttled(first)
    assert not backoff_active(second, nxt) and rate_scale_for(second) == 0.25
    assert second["needs_attention"]
    third = throttled(second)
    assert backoff_active(third, nxt)  # the next daily run is skipped ...
    assert not backoff_active(third, nxt + timedelta(days=1))  # ... only that one
    assert rate_scale_for(third) == 0.125
    fifth = throttled(throttled(third))
    assert not backoff_active(fifth, nxt + timedelta(days=1))  # never longer than 24 h
    assert rate_scale_for(fifth) == 0.125
    reset = update_backoff(path, fifth, throttled_out=False, abort_reason=None, now=now)
    assert reset["consecutive_aborts"] == 0 and not reset["needs_attention"]
    assert not backoff_active(reset, now)
