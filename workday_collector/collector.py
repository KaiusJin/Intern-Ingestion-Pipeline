"""Poll every registered Workday board and return in-scope ``NormalizedJob`` records.

Pacing and give-up rules live in ``throttle.py``; this module schedules pods, runs
the per-request retry loop, and records per-board / per-pod telemetry for ops.
"""

from __future__ import annotations

import os
import random
import threading
import time
import traceback
from collections import Counter, deque
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

import requests

from workday_collector.archive import JsonlArchive
from workday_collector.boards import Board
from workday_collector.console import log as console_log
from workday_collector.domain.normalized_job import NormalizedJob
from workday_collector.ops import HttpMetrics, ResourceSampler, human_bytes
from workday_collector.providers import BoardResult, fetch_workday
from workday_collector.throttle import (
    CLOUDFLARE_BACKOFF_SECONDS,
    CLOUDFLARE_BOARD_MAX_CHALLENGES,
    DEFAULT_MAX_RPS,
    POD_MAX_RPS,
    POD_SKIP_CONSECUTIVE_THROTTLED,
    RATE_LIMIT_BACKOFF_SECONDS,
    RATE_LIMIT_MAX_RETRIES,
    RETRY_AFTER_GIVE_UP_SECONDS,
    TRANSIENT_BACKOFF_SECONDS,
    BoardFetchError,
    CloudflareChallengeError,
    GlobalLimiter,
    PodAbandonedError,
    PodBreaker,
    PodLimiter,
    RateLimitedError,
    RunAbortedError,
    RunGuard,
    classify_response,
    parse_retry_after,
)

if TYPE_CHECKING:
    from workday_collector.seen import SeenStore

# An honest, stable identity. Cloudflare's throttling here is rate based (a single
# request from the CSC IP with this UA gets 200), so the fix is pacing, not disguise.
USER_AGENT = os.getenv(
    "WORKDAY_COLLECTOR_USER_AGENT",
    "WeCanFindIntern-job-collector/1.0 (+public job boards)",
)
DEFAULT_MAX_CONCURRENT_PODS = 16
# An unexpected payload shape fails one board instead of the whole pod.
PAYLOAD_ERRORS: tuple[type[Exception], ...] = (
    ValueError,
    KeyError,
    TypeError,
    AttributeError,
)
# Response headers worth keeping for an abnormal response.
_EVENT_HEADERS = (
    "Retry-After",
    "cf-ray",
    "cf-mitigated",
    "cf-cache-status",
    "server",
    "Content-Type",
    "x-wd-request-id",
    "x-ratelimit-limit",
    "x-ratelimit-remaining",
    "x-ratelimit-reset",
)
CONNECT_TIMEOUT_SECONDS = 10
READ_TIMEOUT_SECONDS = 30

__all__ = [
    "USER_AGENT",
    "AtsCollection",
    "BoardFetchError",
    "CollectorConfig",
    "HttpClient",
    "collect_ats_jobs",
    "default_session_factory",
    "host_key",
]


def default_session_factory() -> Any:
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})
    return session


@dataclass
class CollectorConfig:
    max_rps: float = DEFAULT_MAX_RPS  # fixed ceiling for the whole process
    pod_max_rps: float = POD_MAX_RPS
    pod_initial_rps: float | None = None  # lowered after throttled runs
    max_concurrent_pods: int = DEFAULT_MAX_CONCURRENT_PODS
    progress_every: float = 60.0
    ops_every: float = 300.0


@dataclass
class AtsCollection:
    jobs: list[NormalizedJob]
    stats: Counter[str] = field(default_factory=Counter)
    failed_boards: list[dict[str, str]] = field(default_factory=list)
    missing_boards: list[str] = field(default_factory=list)
    pod_stats: dict[str, dict[str, Any]] = field(default_factory=dict)
    slowest_boards: list[dict[str, Any]] = field(default_factory=list)
    board_records: list[dict[str, Any]] = field(default_factory=list)
    http: dict[str, Any] = field(default_factory=dict)
    aborted: str | None = None
    abort_detail: str | None = None
    limiter: dict[str, Any] = field(default_factory=dict)


def host_key(board: Board) -> str:
    if board.provider == "workday":
        host = board.token.split("/", 1)[0]
        return (
            "workday:" + host.split(".", 1)[1]
            if host.count(".") > 2
            else "workday:" + host
        )
    return board.provider


def _jitter(rng: random.Random, low: float = 0.8, high: float = 1.25) -> float:
    return rng.uniform(low, high)


class HttpClient:
    """Per-pod HTTP getter: pacing, classification, retries, breaker and metrics."""

    def __init__(
        self,
        session: Any,
        *,
        pod: str,
        limiter: GlobalLimiter,
        guard: RunGuard,
        metrics: HttpMetrics,
        breaker: PodBreaker | None = None,
        pod_limiter: PodLimiter | None = None,
        clock: Callable[[], float] = time.monotonic,
        stats: Counter[str] | None = None,
        stats_lock: threading.Lock | None = None,
        log: Callable[..., None] = console_log,
        rng: random.Random | None = None,
        events: JsonlArchive | None = None,
    ) -> None:
        self.session = session
        self.events = events
        self.pod = pod
        self.limiter = limiter
        self.guard = guard
        self.metrics = metrics
        self.breaker = breaker or PodBreaker()
        self.pod_limiter = pod_limiter or PodLimiter(clock=clock)
        self.clock = clock
        self.stats = stats if stats is not None else Counter()
        self.stats_lock = stats_lock or threading.Lock()
        self.log = log
        self.rng = rng or random.Random()
        self.requests = 0
        self.board_challenges = 0

    def reset_board(self) -> None:
        self.board_challenges = 0

    def _bump(self, key: str) -> None:
        with self.stats_lock:
            self.stats[key] += 1

    def _event(
        self, ctx: dict[str, Any], wait: float | None = None, action: str = ""
    ) -> None:
        """One line per abnormal response in history/<run>.http_events.jsonl.gz."""
        if self.events is None:
            return
        self.events.write(
            {
                **ctx,
                "action": action,
                "wait_s": round(wait, 1) if wait is not None else None,
                "pod_rps": round(self.pod_limiter.rps, 3),
                "pod_consecutive_throttled": self.breaker.consecutive_429,
                "pod_state": self.breaker.state,
            }
        )

    def _wait_turn(self) -> None:
        breaker = self.breaker
        if breaker.state == "abandoned":
            raise PodAbandonedError(f"{self.pod} abandoned after repeated 429s")
        if breaker.state == "cooling":
            wait = breaker.cooling_until - self.clock()
            if wait > 0:
                self.log(
                    f"{self.pod}: breaker open, pausing {wait:.0f}s (trip {breaker.trips})",
                    "WARN",
                )
                self.guard.pause(wait)
            breaker.state = "throttled"
        self.guard.check()
        self.guard.pause(self.pod_limiter.reserve())
        self.guard.pause(self.limiter.reserve())
        self.guard.check()

    def __call__(
        self, url: str, params: dict[str, Any] | None = None, json: Any = None
    ) -> Any:
        transient = 0
        throttled = 0
        attempt = 0
        host = urlsplit(url).hostname
        while True:
            self._wait_turn()
            self.metrics.begin(self.pod, host)
            started = self.clock()
            response = None
            status: int | None = None
            error: str | None = None
            error_detail: str | None = None
            body_head = ""
            bytes_in = 0
            try:
                timeout = (CONNECT_TIMEOUT_SECONDS, READ_TIMEOUT_SECONDS)
                if json is None:
                    response = self.session.get(url, params=params, timeout=timeout)
                else:
                    response = self.session.post(
                        url, params=params, json=json, timeout=timeout
                    )
                status = int(response.status_code)
                content = getattr(response, "content", b"") or b""
                bytes_in = (
                    len(content) if isinstance(content, (bytes, bytearray)) else 0
                )
                ctype = str(
                    (getattr(response, "headers", None) or {}).get("Content-Type", "")
                )
                if status != 200 or "html" in ctype.lower():
                    try:
                        body_head = (getattr(response, "text", "") or "")[:4000]
                    except (UnicodeDecodeError, LookupError):
                        body_head = ""
            except (requests.RequestException, OSError) as exc:  # reset, timeout, DNS
                error = type(exc).__name__
                error_detail = f"{error}: {str(exc)[:300]}"
            elapsed = self.clock() - started
            headers = (
                (getattr(response, "headers", None) or {})
                if response is not None
                else {}
            )
            kind = classify_response(status, headers, body_head)
            request = getattr(response, "request", None)
            body = getattr(request, "body", None) if request is not None else None
            bytes_out = len(url) + (len(body) if isinstance(body, (bytes, str)) else 0)
            self.metrics.end(
                self.pod,
                status=status,
                kind=kind,
                seconds=elapsed,
                bytes_in=bytes_in,
                bytes_out=bytes_out,
                error=error,
                cf_ray=str(headers.get("cf-ray", "")) or None,
                retry=attempt > 0,
            )
            self.requests += 1
            attempt += 1
            challenges = self.guard.observe(kind)
            payload: Any = None
            if kind == "ok":
                try:
                    payload = response.json()
                except ValueError:
                    kind = "invalid_json"

            ctx = {
                "pod": self.pod,
                "method": "GET" if json is None else "POST",
                "url": url,
                "attempt": attempt,
                "status": status,
                "kind": kind,
                "error": error_detail,
                "latency_s": round(elapsed, 3),
                "headers": {
                    k: str(headers.get(k))
                    for k in _EVENT_HEADERS
                    if headers.get(k) is not None
                },
                "body_head": body_head[:1500] or None,
                "run_challenges": challenges,
            }

            if kind in {"cf_challenge", "cf_block", "rate_limited"}:
                self.pod_limiter.on_throttle()
                self.breaker.on_throttle()
                retry_after = parse_retry_after(headers.get("Retry-After"))
                if self.breaker.state == "abandoned":
                    self._bump(
                        "rate_limited"
                        if kind == "rate_limited"
                        else "cloudflare_challenges"
                    )
                    self._event(ctx, action="abandon_pod")
                    self.log(
                        f"{self.pod}: {POD_SKIP_CONSECUTIVE_THROTTLED} 429s / challenges in a "
                        f"row (last: {kind}, HTTP {status}, cf-ray={headers.get('cf-ray', '-')}) "
                        f"on {url}; skipping the pod's remaining boards",
                        "WARN",
                    )
                    raise PodAbandonedError(
                        f"{POD_SKIP_CONSECUTIVE_THROTTLED} consecutive 429s / challenges",
                        cloudflare=kind != "rate_limited",
                    )
                if kind == "rate_limited":
                    self._bump("rate_limited")
                    ladder = RATE_LIMIT_BACKOFF_SECONDS
                    cooldown = (
                        retry_after
                        if retry_after is not None
                        else ladder[min(throttled, len(ladder) - 1)]
                    )
                    if (
                        retry_after is not None
                        and retry_after > RETRY_AFTER_GIVE_UP_SECONDS
                    ):
                        self.breaker.abandon()
                        self._event(ctx, action="abandon_pod")
                        self.log(
                            f"{self.pod}: HTTP {status} with Retry-After={retry_after:.0f}s on "
                            f"{url}; giving up on this pod for this run",
                            "WARN",
                        )
                        raise PodAbandonedError(
                            f"HTTP {status} Retry-After {retry_after:.0f}s"
                        )
                    if throttled >= RATE_LIMIT_MAX_RETRIES:
                        self.breaker.on_exhausted(self.clock())
                        abandoned = self.breaker.state == "abandoned"
                        self._event(
                            ctx,
                            action="abandon_pod"
                            if abandoned
                            else "defer_board_pause_pod",
                        )
                        self.log(
                            f"{self.pod}: HTTP {status} still after {RATE_LIMIT_MAX_RETRIES} "
                            f"retries on {url}; "
                            + (
                                "abandoning the pod's remaining boards"
                                if abandoned
                                else "deferring the board, pausing the pod "
                                f"(trip {self.breaker.trips})"
                            ),
                            "WARN",
                        )
                        if abandoned:
                            raise PodAbandonedError(
                                "pod breaker exhausted (repeated 429s)"
                            )
                        raise RateLimitedError(
                            f"HTTP {status} after {throttled + 1} attempts"
                        )
                    throttled += 1
                    wait = cooldown * _jitter(self.rng, 0.9, 1.3)
                    if retry_after is not None:
                        # Never come back before the server said we may; jitter only adds.
                        wait = max(wait, retry_after * _jitter(self.rng, 1.0, 1.2))
                    self._event(ctx, wait, "retry")
                    self.log(
                        f"{self.pod}: HTTP 429 (HTTP {status}) retry "
                        f"{throttled}/{RATE_LIMIT_MAX_RETRIES} in {wait:.0f}s"
                        f" | Retry-After={headers.get('Retry-After', '-')} "
                        f"cf-ray={headers.get('cf-ray', '-')} pod_rps={self.pod_limiter.rps:.2f} | {url}",
                        "WARN",
                    )
                    self.guard.pause(wait)
                    continue

                self._bump("cloudflare_challenges")
                self.board_challenges += 1
                if self.board_challenges >= CLOUDFLARE_BOARD_MAX_CHALLENGES:
                    self._event(ctx, action="skip_board")
                    self.log(
                        f"{self.pod}: Cloudflare {kind} "
                        f"{self.board_challenges}/{CLOUDFLARE_BOARD_MAX_CHALLENGES} "
                        f"(HTTP {status}, cf-ray={headers.get('cf-ray', '-')}) on {url}; "
                        "skipping this board",
                        "WARN",
                    )
                    raise CloudflareChallengeError(
                        f"Cloudflare {kind} {self.board_challenges}/"
                        f"{CLOUDFLARE_BOARD_MAX_CHALLENGES} (HTTP {status})"
                    )
                ladder = CLOUDFLARE_BACKOFF_SECONDS
                cooldown = max(
                    retry_after or 0,
                    ladder[min(self.board_challenges - 1, len(ladder) - 1)],
                )
                wait = cooldown * _jitter(self.rng, 0.9, 1.3)
                if retry_after is not None:
                    wait = max(wait, retry_after * _jitter(self.rng, 1.0, 1.2))
                self._event(ctx, wait, "retry")
                self.log(
                    f"{self.pod}: Cloudflare {kind} (HTTP {status}) board retry "
                    f"{self.board_challenges}/{CLOUDFLARE_BOARD_MAX_CHALLENGES} in {wait:.0f}s"
                    f" | run_cf={challenges} Retry-After={headers.get('Retry-After', '-')} "
                    f"cf-ray={headers.get('cf-ray', '-')} pod_rps={self.pod_limiter.rps:.2f} | {url}",
                    "WARN",
                )
                self.guard.pause(wait)
                continue

            if kind in {"network", "transient"}:
                reason = error_detail if status is None else f"HTTP {status}"
                if transient >= len(TRANSIENT_BACKOFF_SECONDS):
                    self._event(ctx, action="fail_request")
                    raise BoardFetchError(
                        f"gave up after {transient + 1} attempts: {reason}"
                    )
                wait = TRANSIENT_BACKOFF_SECONDS[transient] * _jitter(self.rng)
                self._event(ctx, wait, "retry")
                self.guard.pause(wait)
                transient += 1
                continue

            self.pod_limiter.on_success()
            self.breaker.on_success()
            if kind == "missing":
                return None
            if kind == "invalid_json":
                self._event(ctx, action="fail_request")
                raise BoardFetchError(f"invalid JSON (HTTP {status})")
            if kind == "error":
                self._event(ctx, action="fail_request")
                raise BoardFetchError(f"HTTP {status}")
            return payload


def describe_unexpected(exc: BaseException) -> str:
    """``ValueError: msg @ providers.py:123 in fetch_workday`` (innermost own frame)."""
    frames = [
        frame
        for frame in traceback.extract_tb(exc.__traceback__)
        if "workday_collector" in frame.filename
    ]
    location = ""
    if frames:
        frame = frames[-1]
        location = f" @ {Path(frame.filename).name}:{frame.lineno} in {frame.name}"
    return f"{type(exc).__name__}: {exc}"[:300] + location


def collect_ats_jobs(
    boards: Iterable[Board],
    *,
    session_factory: Callable[[], Any] | None = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    rotation_seed: int | None = None,
    progress: Callable[..., None] | None = None,
    progress_every: float | None = None,
    config: CollectorConfig | None = None,
    guard: RunGuard | None = None,
    limiter: GlobalLimiter | None = None,
    metrics: HttpMetrics | None = None,
    resources: ResourceSampler | None = None,
    seen: SeenStore | None = None,
    full: bool = True,
    raw: JsonlArchive | None = None,
    events: JsonlArchive | None = None,
) -> AtsCollection:
    """Fetch boards with one sequential worker per pod, under one global request budget."""
    config = config or CollectorConfig()
    if progress_every is not None:
        config.progress_every = progress_every
    session_factory = session_factory or default_session_factory
    guard = guard or RunGuard(clock=clock, sleep=sleep)
    limiter = limiter or GlobalLimiter(config.max_rps, clock=clock)
    metrics = metrics or HttpMetrics(clock)
    emit = progress or (lambda *_args, **_kw: None)

    queues: dict[str, deque[Board]] = {}
    rng = random.Random(
        int(time.time() // 3600) if rotation_seed is None else rotation_seed
    )
    for board in sorted(boards):
        queues.setdefault(host_key(board), deque()).append(board)
    for queue in queues.values():
        queue.rotate(rng.randrange(len(queue)))

    result = AtsCollection(jobs=[])
    found: dict[str, NormalizedJob] = {}
    lock = threading.Lock()
    tracebacks_logged: set[str] = set()
    totals = {key: len(queue) for key, queue in queues.items()}
    done: Counter[str] = Counter()
    breakers = {key: PodBreaker() for key in queues}
    pod_limiters = {
        key: PodLimiter(
            config.pod_max_rps, initial_rps=config.pod_initial_rps, clock=clock
        )
        for key in queues
    }
    pod_state = {key: "queued" for key in queues}
    pod_stats: dict[str, dict[str, Any]] = {
        key: {
            "boards_total": len(queue),
            "boards_ok": 0,
            "boards_missing": 0,
            "boards_failed": 0,
            "boards_skipped": 0,
            "boards_deferred": 0,
            "jobs_new": 0,
            "postings_candidates": 0,
            "postings_known": 0,
            "details_fetched": 0,
            "details_failed": 0,
            "duration_seconds": 0.0,
        }
        for key, queue in queues.items()
    }
    started = last_progress = last_ops = clock()

    def host_line(key: str) -> str:
        snap = metrics.pod_snapshot(key)
        latency = snap.get("latency_seconds") or {}
        state = breakers[key].state if pod_state[key] == "running" else pod_state[key]
        return (
            f"  {key.split(':')[-1]}: {done[key]}/{totals[key]} boards, state={state}, "
            f"in_flight={snap.get('in_flight', 0)}, req={snap.get('requests', 0)}, "
            f"rps_5m={snap.get('rps_recent', 0)}, pod_rps={pod_limiters[key].rps:.2f}, "
            f"429={snap.get('status_counts', {}).get('429', 0)} "
            f"(in a row {breakers[key].consecutive_429}), "
            f"p50={latency.get('p50', '-')}s p95={latency.get('p95', '-')}s, "
            f"timeouts={snap.get('timeouts', 0)}"
        )

    def report_progress(force: bool = False) -> None:
        nonlocal last_progress, last_ops
        now = clock()
        if not force and now - last_progress < config.progress_every:
            return
        # A forced final report right after a regular one would repeat the same line.
        repeat = force and now - last_progress < 1.0
        last_progress = now
        stats = result.stats
        http = metrics.totals()
        behind = sorted(
            (key for key in totals if done[key] < totals[key]),
            key=lambda key: done[key] - totals[key],
        )
        hosts = ", ".join(
            f"{key.split(':')[-1]} {done[key]}/{totals[key]}" for key in behind[:4]
        )
        if not repeat:
            emit(
                f"ATS progress {(now - started) / 60:.0f} min: "
                f"{sum(done.values())}/{sum(totals.values())} boards "
                f"(ok={stats['boards_ok']}, missing={stats['boards_missing']}, "
                f"failed={stats['boards_failed']}, skipped={stats['boards_skipped']}), "
                f"{len(found)} jobs | http req={http['requests']} "
                f"429={http['rate_limited']} cf={http['cloudflare_challenges']} "
                f"timeouts={http['timeouts']} pods_running="
                f"{sum(state == 'running' for state in pod_state.values())}"
                + (f"; unfinished hosts: {hosts}" if hosts else "")
            )
        if force or now - last_ops >= config.ops_every:
            last_ops = now
            latency = http["latency_seconds"]
            emit(
                f"HTTP: status={http['status_counts']} retries={http['retries']} "
                f"conn_errors={http['connection_errors']} "
                f"latency avg={latency.get('avg', '-')}s p50={latency.get('p50', '-')}s "
                f"p95={latency.get('p95', '-')}s max={latency.get('max', '-')}s "
                f"in={human_bytes(http['bytes_in'])} out={human_bytes(http['bytes_out'])}"
            )
            if resources is not None:
                snap = resources.snapshot()
                net = snap.get("host_network") or {}
                emit(
                    f"Resources: cpu={snap['cpu_percent_recent']}% "
                    f"(avg {snap['cpu_percent_avg']}%), rss={human_bytes(snap['rss_bytes'])} "
                    f"peak={human_bytes(snap['max_rss_bytes'])}, threads={snap['threads']}, "
                    f"load={snap['load_avg']}, host_net rx={human_bytes(net.get('rx_bytes'))} "
                    f"tx={human_bytes(net.get('tx_bytes'))}"
                )
            emit("Hosts:")
            for key in sorted(totals, key=lambda k: totals[k], reverse=True):
                if pod_state[key] != "queued" or done[key]:
                    emit(host_line(key))

    def record(
        board: Board,
        key: str,
        status: str,
        *,
        outcome: BoardResult | None = None,
        error: Exception | None = None,
        elapsed: float = 0.0,
        requests: int = 0,
    ) -> None:
        label = f"{board.provider}:{board.token}"
        with lock:
            done[key] += 1
            pod = pod_stats[key]
            jobs_count = 0
            if status == "failed":
                result.stats["boards_failed"] += 1
                pod["boards_failed"] += 1
                result.failed_boards.append({"board": label, "error": str(error)})
            elif status == "missing":
                result.stats["boards_missing"] += 1
                pod["boards_missing"] += 1
                result.missing_boards.append(label)
            elif status == "ok" and outcome is not None:
                result.stats["boards_ok"] += 1
                pod["boards_ok"] += 1
                for job in outcome.jobs:
                    found[job.source_fingerprint] = job
                if seen is not None:
                    for job_key, job in outcome.resolved:
                        seen.add(board.token, job_key, job)
                if raw is not None:
                    for item in outcome.raw:
                        raw.write(item)
                result.stats["details_failed"] += outcome.details_failed
                pod["details_failed"] += outcome.details_failed
                jobs_count = len(outcome.jobs)
                result.stats["postings_listed"] += outcome.listed
                result.stats["postings_candidates"] += outcome.candidates
                result.stats["postings_known"] += outcome.known
                result.stats["details_fetched"] += outcome.details_fetched
                pod["jobs_new"] += jobs_count
                pod["postings_candidates"] += outcome.candidates
                pod["postings_known"] += outcome.known
                pod["details_fetched"] += outcome.details_fetched
            else:  # skipped_deadline / skipped_rate_limited / skipped_cloudflare
                result.stats["boards_skipped"] += 1
                result.stats[f"boards_{status}"] += 1
                pod["boards_skipped"] += 1
            result.board_records.append(
                {
                    "board": label,
                    "company": board.company,
                    "pod": key,
                    "status": status,
                    "seconds": round(elapsed, 2),
                    "requests": requests,
                    "jobs": jobs_count,
                    "listed": outcome.listed if outcome else 0,
                    "details_fetched": outcome.details_fetched if outcome else 0,
                    "candidates": outcome.candidates if outcome else 0,
                    "known": outcome.known if outcome else 0,
                    "details_failed": outcome.details_failed if outcome else 0,
                    "detail_errors": outcome.detail_errors[:5] if outcome else [],
                    "error": str(error) if error and status == "failed" else None,
                }
            )
        if status == "failed":
            emit(f"ATS board {label} failed: {error}", "WARN")
        elif outcome is not None and outcome.details_failed:
            emit(
                f"ATS board {label}: {outcome.details_failed} job details failed, "
                f"retried next run (first: {outcome.detail_errors[0]})",
                "WARN",
            )
        report_progress()

    def skip_status() -> str:
        if guard.reason == "deadline":
            return "skipped_deadline"
        if guard.reason == "cloudflare":
            return "skipped_cloudflare"
        return "skipped_rate_limited"

    def worker(key: str, queue: deque[Board]) -> None:
        pod_started = clock()
        with lock:
            pod_state[key] = "running"
        client = HttpClient(
            session_factory(),
            pod=key,
            limiter=limiter,
            guard=guard,
            metrics=metrics,
            breaker=breakers[key],
            pod_limiter=pod_limiters[key],
            clock=clock,
            stats=result.stats,
            stats_lock=lock,
            log=emit,
            rng=random.Random(rng.random()),
            events=events,
        )
        deferred: deque[Board] = deque()
        retried: set[Board] = set()
        abandoned_reason: str | None = None
        abandoned_status = "skipped_rate_limited"
        try:
            while True:
                with lock:
                    if queue:
                        board = queue.popleft()
                    elif deferred:
                        board = deferred.popleft()
                        retried.add(board)
                    else:
                        return
                if guard.past_deadline():
                    guard.abort("deadline", "run deadline reached")
                if guard.aborted:
                    record(board, key, skip_status())
                    continue
                if abandoned_reason is not None:
                    record(board, key, abandoned_status)
                    continue
                before = client.requests
                board_started = clock()

                def spent(
                    t0: float = board_started, n0: int = before
                ) -> dict[str, Any]:
                    return {"elapsed": clock() - t0, "requests": client.requests - n0}

                client.reset_board()
                try:
                    outcome = fetch_workday(board, client, seen, full=full)
                except CloudflareChallengeError:
                    record(board, key, "skipped_cloudflare", **spent())
                    continue
                except RateLimitedError as exc:
                    if board in retried:
                        record(board, key, "failed", error=exc, **spent())
                    else:
                        with lock:
                            pod_stats[key]["boards_deferred"] += 1
                        deferred.append(board)
                    continue
                except PodAbandonedError as exc:
                    abandoned_reason = str(exc)
                    if exc.cloudflare:
                        abandoned_status = "skipped_cloudflare"
                    record(board, key, abandoned_status, **spent())
                    continue
                except RunAbortedError:
                    record(board, key, skip_status(), **spent())
                    continue
                except BoardFetchError as exc:
                    record(board, key, "failed", error=exc, **spent())
                    continue
                except PAYLOAD_ERRORS as exc:
                    # Unexpected payload shape or a bug: say where, and log the
                    # traceback once per code location.
                    where = describe_unexpected(exc)
                    with lock:
                        first = where not in tracebacks_logged
                        tracebacks_logged.add(where)
                    if first:
                        emit(
                            f"Unexpected {where} on {board.provider}:{board.token}:\n"
                            + "".join(traceback.format_exception(exc)).rstrip(),
                            "ERROR",
                        )
                    record(board, key, "failed", error=where, **spent())
                    continue
                status = "ok" if outcome.exists else "missing"
                record(board, key, status, outcome=outcome, **spent())
        finally:
            pod_elapsed = round(clock() - pod_started, 2)
            with lock:
                pod_stats[key]["duration_seconds"] = max(
                    pod_stats[key]["duration_seconds"], pod_elapsed
                )
                if abandoned_reason or breakers[key].state == "abandoned":
                    pod_state[key] = "abandoned"
                elif guard.aborted:
                    pod_state[key] = "aborted"
                else:
                    pod_state[key] = "done"
                pod_stats[key]["state"] = pod_state[key]
                pod_stats[key]["breaker_trips"] = breakers[key].trips
                pod_stats[key]["max_consecutive_throttled"] = breakers[
                    key
                ].max_consecutive_429
                pod_stats[key]["pacing"] = pod_limiters[key].snapshot()
                if abandoned_reason:
                    pod_stats[key]["abandon_reason"] = abandoned_reason

    workers = sorted(queues.items(), key=lambda item: len(item[1]), reverse=True)
    concurrency = max(1, min(config.max_concurrent_pods, len(workers)))
    emit(
        f"Pacing: per pod {config.pod_initial_rps or config.pod_max_rps:.2f} req/s at start "
        f"(max {config.pod_max_rps:.2f}, halved per 429, skip after "
        f"{POD_SKIP_CONSECUTIVE_THROTTLED} in a row), total cap {limiter.max_rps:.2f} req/s, "
        f"concurrent_pods={concurrency}, "
        f"user_agent={USER_AGENT!r}"
    )
    with ThreadPoolExecutor(max_workers=concurrency, thread_name_prefix="pod") as pool:
        for future in [pool.submit(worker, key, queue) for key, queue in workers]:
            future.result()

    if guard.aborted and guard.reason != "deadline":
        emit(f"Run aborted: {guard.reason} ({guard.detail})", "ERROR")
    report_progress(force=True)

    result.aborted = guard.reason
    result.abort_detail = guard.detail
    result.jobs = sorted(found.values(), key=lambda job: job.source_fingerprint)
    for key, stats in pod_stats.items():
        stats["boards_polled"] = (
            stats["boards_ok"] + stats["boards_missing"] + stats["boards_failed"]
        )
        stats["http"] = metrics.pod_snapshot(key)
    result.pod_stats = dict(
        sorted(
            pod_stats.items(),
            key=lambda item: item[1]["duration_seconds"],
            reverse=True,
        )
    )
    result.http = metrics.totals()
    result.limiter = {
        "max_rps_total": round(limiter.max_rps, 3),
        "pod_max_rps": round(config.pod_max_rps, 3),
        "pod_initial_rps": round(config.pod_initial_rps or config.pod_max_rps, 3),
        "pod_decreases": sum(p.decreases for p in pod_limiters.values()),
    }
    result.slowest_boards = sorted(
        result.board_records, key=lambda item: item["seconds"], reverse=True
    )[:20]
    return result
