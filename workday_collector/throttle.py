"""Request pacing, response classification and give-up rules.

Cloudflare throttles Workday pods differently (one run saw 15 % 429s on wd12 and
74 % on wd3 at the same time), so each pod has its own adaptive request rate. A
fixed total ceiling (``GlobalLimiter``) only caps the whole process.

Escalation, from mildest to hardest:

1. Every 429 or Cloudflare challenge halves that pod's rate (floor ``POD_MIN_RPS``);
   every success adds ``POD_RECOVER_STEP`` back, up to ``POD_MAX_RPS``. The request is
   retried after a pause: plain 429s up to ``RATE_LIMIT_MAX_RETRIES`` (10) times on a
   growing ladder (Retry-After wins), challenges on the ``CLOUDFLARE_BACKOFF_SECONDS``
   ladder.
2. A board that collects ``CLOUDFLARE_BOARD_MAX_CHALLENGES`` (20) challenges is skipped
   (``skipped_cloudflare``). A plain 429 still there after its retries defers the board
   and pauses the pod ``POD_COOLDOWN_SECONDS``; the second time the pod is abandoned.
3. ``POD_SKIP_CONSECUTIVE_THROTTLED`` (20) 429s / challenges in a row on one pod, with
   no success in between, abandon that pod: its remaining boards are skipped this run.
4. A throttled-out run writes a backoff state file so the next cron run starts its
   pods slower or, after repeated throttled runs, skips one day (see ``history.py``).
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
# Pause after the n-th Cloudflare challenge on a board.
CLOUDFLARE_BACKOFF_SECONDS = (5, 10, 15, 20, 30)
# Retry-After beyond this means "come back much later": give up on the pod for this run.
RETRY_AFTER_GIVE_UP_SECONDS = 600

# Pod breaker: trips when a request exhausts its retries.
POD_COOLDOWN_SECONDS = 900
POD_MAX_TRIPS = 2

# Per-board give-up on Cloudflare challenge / block.
CLOUDFLARE_BOARD_MAX_CHALLENGES = 20

# A pod is abandoned after this many 429s / challenges in a row (no success between).
POD_SKIP_CONSECUTIVE_THROTTLED = 20

# Pacing (requests per second).
DEFAULT_MAX_RPS = 64.0  # fixed ceiling for the whole process (16 pods x 4)
POD_MAX_RPS = 4.0  # one pod at full speed
POD_MIN_RPS = 0.05  # one request every 20 s at worst
POD_RECOVER_STEP = 0.2  # added per success: floor to full speed in ~20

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


class CloudflareChallengeError(BoardFetchError):
    """A board hit too many Cloudflare challenges; skip this board and continue."""


class PodAbandonedError(BoardFetchError):
    """The pod's breaker gave up; its remaining boards are skipped this run."""

    def __init__(self, message: str, *, cloudflare: bool = False) -> None:
        super().__init__(message)
        self.cloudflare = cloudflare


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
        """Feed every completed request; returns the run's challenge count so far."""
        with self._lock:
            if kind in {"rate_limited", "cf_block", "cf_challenge"}:
                self.total_throttled += 1
            if kind in {"cf_challenge", "cf_block"}:
                self.cf_challenges += 1
            return self.cf_challenges


class GlobalLimiter:
    """Fixed ceiling on requests per second for the whole process (jittered spacing)."""

    def __init__(
        self,
        max_rps: float = DEFAULT_MAX_RPS,
        *,
        clock: Callable[[], float] = time.monotonic,
        rng: random.Random | None = None,
    ) -> None:
        self.max_rps = max_rps
        self.clock = clock
        self.rng = rng or random.Random()
        self._lock = threading.Lock()
        self._next = 0.0

    def reserve(self) -> float:
        """Reserve the next slot; return how long the caller must wait for it."""
        with self._lock:
            now = self.clock()
            slot = max(now, self._next)
            self._next = slot + (1.0 / self.max_rps) * self.rng.uniform(0.7, 1.4)
            return slot - now


class PodLimiter:
    """One pod's adaptive rate: halve on every throttle, add a step per success."""

    def __init__(
        self,
        max_rps: float = POD_MAX_RPS,
        *,
        initial_rps: float | None = None,
        min_rps: float = POD_MIN_RPS,
        step: float = POD_RECOVER_STEP,
        clock: Callable[[], float] = time.monotonic,
        rng: random.Random | None = None,
    ) -> None:
        self.max_rps = max(min_rps, max_rps)
        self.min_rps = min_rps
        self.step = step
        self.rps = min(self.max_rps, max(min_rps, initial_rps or self.max_rps))
        self.lowest_rps = self.rps
        self.clock = clock
        self.rng = rng or random.Random()
        self._lock = threading.Lock()
        self._next = 0.0
        self.decreases = 0
        self.increases = 0

    def reserve(self) -> float:
        with self._lock:
            now = self.clock()
            slot = max(now, self._next)
            self._next = slot + (1.0 / self.rps) * self.rng.uniform(0.7, 1.5)
            return slot - now

    def on_success(self) -> None:
        with self._lock:
            if self.rps < self.max_rps:
                self.rps = min(self.max_rps, self.rps + self.step)
                self.increases += 1

    def on_throttle(self) -> None:
        with self._lock:
            self.rps = max(self.min_rps, self.rps / 2)
            self.lowest_rps = min(self.lowest_rps, self.rps)
            self.decreases += 1
            self._next = max(self._next, self.clock() + 1.0 / self.rps)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "rps": round(self.rps, 3),
                "lowest_rps": round(self.lowest_rps, 3),
                "decreases": self.decreases,
                "increases": self.increases,
            }


@dataclass
class PodBreaker:
    """Per-pod health: healthy -> throttled -> cooling -> abandoned."""

    consecutive_429: int = 0
    max_consecutive_429: int = 0
    trips: int = 0
    state: str = "healthy"
    cooling_until: float = 0.0

    def on_success(self) -> None:
        self.consecutive_429 = 0
        if self.state in {"throttled", "cooling"}:
            self.state = "healthy"

    def on_throttle(self) -> None:
        """Count a 429 / challenge; ``POD_SKIP_CONSECUTIVE_THROTTLED`` in a row abandon."""
        self.consecutive_429 += 1
        self.max_consecutive_429 = max(self.max_consecutive_429, self.consecutive_429)
        if self.consecutive_429 >= POD_SKIP_CONSECUTIVE_THROTTLED:
            self.state = "abandoned"
        else:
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
