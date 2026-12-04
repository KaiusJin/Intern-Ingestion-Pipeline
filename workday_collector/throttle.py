"""Request pacing, response classification and give-up rules.

Workday career sites sit behind Cloudflare, which throttles per client IP across
*every* tenant and pod. So pacing is global (one budget for the whole process),
not per pod, and a 429 anywhere slows every worker down.

Escalation, from mildest to hardest:

1. A plain 429 retries the same request up to ``RATE_LIMIT_MAX_RETRIES`` (10) times
   on a growing ladder (Retry-After wins) and halves the global request rate.
2. A request that is still throttled after its retries trips its pod's breaker: the
   pod pauses ``POD_COOLDOWN_SECONDS``; on the second trip its remaining boards are
   abandoned for this run.
3. A Cloudflare challenge / block page also retries the request, after a long
   pause; the ``CLOUDFLARE_CHALLENGE_ABORT``-th (10th) one in a run aborts the run.
4. An aborted run writes a backoff state file so the next cron run starts slower
   or, after repeated aborts, skips its turn (see ``history.py``).
"""

from __future__ import annotations

import random
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

RATE_LIMIT_STATUS = {429}
TRANSIENT_STATUS = {500, 502, 503, 504}
# Workday answers a removed career site with 422 instead of 404.
MISSING_STATUS = {404, 410, 422}

TRANSIENT_BACKOFF_SECONDS = (3, 10, 30)
# Pause before retry n of a plain 429 (Retry-After wins); about 27 minutes in total.
RATE_LIMIT_BACKOFF_SECONDS = (15, 30, 60, 90, 120, 180, 240, 300, 300, 300)
# A throttled request (429 or challenge) is retried this many times.
RATE_LIMIT_MAX_RETRIES = 10
# Pause after the n-th Cloudflare challenge of the run.
CLOUDFLARE_BACKOFF_SECONDS = (60, 120, 300, 600, 900)
# Retry-After beyond this means "come back much later": give up on the pod for this run.
RETRY_AFTER_GIVE_UP_SECONDS = 600

# Pod breaker: trips when a request exhausts its retries.
POD_COOLDOWN_SECONDS = 900
POD_MAX_TRIPS = 2

# Run-wide give-up.
CLOUDFLARE_CHALLENGE_ABORT = 10

# Pacing defaults (requests per second, for the whole process).
DEFAULT_MAX_RPS = 2.0
MIN_RPS = 0.2
POD_MIN_INTERVAL_SECONDS = 1.0

_CF_CHALLENGE_MARKERS = (
    "challenge-platform",
    "cf_chl",
    "cf-chl",
    "just a moment",
    "checking your browser",
    "attention required",
)
_CF_BLOCK_MARKERS = (
    "error code: 1015",
    "error code: 1020",
    "error code: 1010",
    "you are being rate limited",
)


class BoardFetchError(RuntimeError):
    """A board could not be fetched; the run continues."""


class RateLimitedError(BoardFetchError):
    """A request stayed rate-limited after its retries; the board can be retried later."""


class PodAbandonedError(BoardFetchError):
    """The pod's breaker gave up; its remaining boards are skipped this run."""


class RunAbortedError(BoardFetchError):
    """The whole run is stopping (Cloudflare challenges or deadline)."""


def classify_response(status: int | None, headers: Any, body_head: str = "") -> str:
    """Return ok / missing / rate_limited / cf_challenge / cf_block / transient / error / network."""
    if status is None:
        return "network"
    mitigated = str((headers or {}).get("cf-mitigated", "")).strip().lower()
    if mitigated == "challenge":
        return "cf_challenge"
    if status in {200, 403, 429, 503}:
        ctype = str((headers or {}).get("Content-Type", "")).lower()
        text = body_head.lower()
        if "html" in ctype or text.lstrip().startswith("<"):
            if any(marker in text for marker in _CF_BLOCK_MARKERS):
                return "cf_block"
            if any(marker in text for marker in _CF_CHALLENGE_MARKERS):
                return "cf_challenge"
    if status in RATE_LIMIT_STATUS:
        return "rate_limited"
    if status in TRANSIENT_STATUS:
        return "transient"
    if status in MISSING_STATUS:
        return "missing"
    if status >= 400:
        return "error"
    return "ok"


def parse_retry_after(value: Any) -> float | None:
    text = str(value or "").strip()
    if not text:
        return None
    if text.isdigit():
        return float(text)
    try:
        from email.utils import parsedate_to_datetime

        when = parsedate_to_datetime(text)
        return max(0.0, when.timestamp() - time.time())
    except (TypeError, ValueError):
        return None


class RunGuard:
    """Run-wide abort switch, deadline, and an interruptible pause."""

    def __init__(
        self,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        deadline_seconds: float | None = None,
    ) -> None:
        self.clock = clock
        self._sleep = sleep
        self._event = threading.Event()
        self._lock = threading.Lock()
        self.reason: str | None = None
        self.detail: str | None = None
        self.started = clock()
        self.deadline = (
            None if not deadline_seconds else self.started + deadline_seconds
        )
        self.cf_challenges = 0
        self.total_throttled = 0

    @property
    def aborted(self) -> bool:
        return self._event.is_set()

    def abort(self, reason: str, detail: str = "") -> bool:
        with self._lock:
            if self._event.is_set():
                return False
            self.reason, self.detail = reason, detail
            self._event.set()
            return True

    def past_deadline(self) -> bool:
        return self.deadline is not None and self.clock() >= self.deadline

    def check(self) -> None:
        if self.past_deadline():
            self.abort("deadline", "run deadline reached")
        if self.aborted:
            raise RunAbortedError(f"run aborted: {self.reason}")

    def pause(self, seconds: float) -> None:
        """Sleep, waking early when the run is aborted."""
        if seconds <= 0:
            return
        if self._sleep is time.sleep:
            self._event.wait(seconds)
        else:
            self._sleep(seconds)

    def observe(self, kind: str) -> int:
        """Feed every completed request; returns the run's challenge count so far.

        The ``CLOUDFLARE_CHALLENGE_ABORT``-th challenge aborts the run.
        """
        with self._lock:
            if kind in {"rate_limited", "cf_block", "cf_challenge"}:
                self.total_throttled += 1
            if kind in {"cf_challenge", "cf_block"}:
                self.cf_challenges += 1
            cf = self.cf_challenges
        if kind in {"cf_challenge", "cf_block"} and cf >= CLOUDFLARE_CHALLENGE_ABORT:
            self.abort("cloudflare", f"{cf} Cloudflare challenge/block responses")
        return cf


class GlobalLimiter:
    """One request budget for the process: jittered spacing plus AIMD on 429s."""

    def __init__(
        self,
        max_rps: float = DEFAULT_MAX_RPS,
        *,
        initial_rps: float | None = None,
        min_rps: float = MIN_RPS,
        clock: Callable[[], float] = time.monotonic,
        rng: random.Random | None = None,
    ) -> None:
        self.max_rps = max(min_rps, max_rps)
        self.min_rps = min_rps
        self.rps = min(self.max_rps, initial_rps or self.max_rps)
        self.clock = clock
        self.rng = rng or random.Random()
        self._lock = threading.Lock()
        self._next = 0.0
        self._successes = 0
        self.decreases = 0

    def reserve(self) -> float:
        """Reserve the next slot; return how long the caller must wait for it."""
        with self._lock:
            now = self.clock()
            slot = max(now, self._next)
            self._next = slot + (1.0 / self.rps) * self.rng.uniform(0.7, 1.4)
            return slot - now

    def on_success(self) -> None:
        with self._lock:
            self._successes += 1
            if self._successes >= 25 and self.rps < self.max_rps:
                self.rps = min(self.max_rps, self.rps * 1.1)
                self._successes = 0

    def on_throttle(self) -> None:
        with self._lock:
            self.rps = max(self.min_rps, self.rps / 2)
            self._successes = 0
            self.decreases += 1
            # Push the next slot out too, so in-flight workers do not stampede.
            self._next = max(self._next, self.clock() + 1.0 / self.rps)


@dataclass
class PodBreaker:
    """Per-pod health: healthy -> throttled -> cooling -> abandoned."""

    consecutive_429: int = 0
    trips: int = 0
    state: str = "healthy"
    cooling_until: float = 0.0

    def on_success(self) -> None:
        self.consecutive_429 = 0
        if self.state in {"throttled", "cooling"}:
            self.state = "healthy"

    def on_throttle(self) -> None:
        self.consecutive_429 += 1
        self.state = "throttled"

    def on_exhausted(self, now: float) -> None:
        """A request used up its retries: pause the pod, or abandon it on the second trip."""
        self.trips += 1
        self.consecutive_429 = 0
        if self.trips >= POD_MAX_TRIPS:
            self.state = "abandoned"
        else:
            self.state = "cooling"
            self.cooling_until = now + POD_COOLDOWN_SECONDS

    def abandon(self) -> None:
        self.state = "abandoned"
