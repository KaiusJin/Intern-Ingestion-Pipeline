"""Ops telemetry: HTTP metrics per pod, resource usage, network identity, stage timings."""

from __future__ import annotations

import os
import platform
import resource
import socket
import sys
import threading
import time
from collections import Counter, deque
from collections.abc import Callable, Iterable
from typing import Any

_RATE_WINDOW_SECONDS = 300.0


def _percentile(sorted_values: list[float], pct: float) -> float | None:
    if not sorted_values:
        return None
    index = min(
        len(sorted_values) - 1, max(0, round(pct / 100 * (len(sorted_values) - 1)))
    )
    return round(sorted_values[index], 3)


def latency_summary(samples: Iterable[float]) -> dict[str, Any]:
    values = sorted(samples)
    if not values:
        return {"count": 0}
    return {
        "count": len(values),
        "avg": round(sum(values) / len(values), 3),
        "p50": _percentile(values, 50),
        "p90": _percentile(values, 90),
        "p95": _percentile(values, 95),
        "p99": _percentile(values, 99),
        "max": round(values[-1], 3),
    }


class _PodMetrics:
    def __init__(self, started: float) -> None:
        self.requests = 0
        self.status: Counter[str] = Counter()
        self.kinds: Counter[str] = Counter()
        self.timeouts = 0
        self.connection_errors = 0
        self.retries = 0
        self.bytes_in = 0
        self.bytes_out = 0
        self.latencies: list[float] = []
        self.recent: deque[float] = deque()
        self.in_flight = 0
        self.max_in_flight = 0
        self.first_request: float | None = None
        self.last_request: float | None = None
        self.started = started
        self.cf_colos: Counter[str] = Counter()
        self.sample_host: str | None = None
        self.errors: Counter[str] = Counter()


class HttpMetrics:
    """Thread-safe HTTP counters, global and per pod."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self.clock = clock
        self.started = clock()
        self._lock = threading.Lock()
        self._pods: dict[str, _PodMetrics] = {}

    def _pod(self, pod: str) -> _PodMetrics:
        metrics = self._pods.get(pod)
        if metrics is None:
            metrics = self._pods[pod] = _PodMetrics(self.clock())
        return metrics

    def begin(self, pod: str, host: str | None = None) -> None:
        with self._lock:
            metrics = self._pod(pod)
            metrics.in_flight += 1
            metrics.max_in_flight = max(metrics.max_in_flight, metrics.in_flight)
            if host and metrics.sample_host is None:
                metrics.sample_host = host

    def end(
        self,
        pod: str,
        *,
        status: int | None,
        kind: str,
        seconds: float,
        bytes_in: int = 0,
        bytes_out: int = 0,
        error: str | None = None,
        cf_ray: str | None = None,
        retry: bool = False,
    ) -> None:
        now = self.clock()
        with self._lock:
            metrics = self._pod(pod)
            metrics.in_flight = max(0, metrics.in_flight - 1)
            metrics.requests += 1
            metrics.status[str(status) if status is not None else "none"] += 1
            metrics.kinds[kind] += 1
            metrics.latencies.append(seconds)
            metrics.bytes_in += bytes_in
            metrics.bytes_out += bytes_out
            metrics.recent.append(now)
            while metrics.recent and now - metrics.recent[0] > _RATE_WINDOW_SECONDS:
                metrics.recent.popleft()
            metrics.first_request = metrics.first_request or now
            metrics.last_request = now
            if retry:
                metrics.retries += 1
            if error:
                metrics.errors[error] += 1
                if "timeout" in error.lower():
                    metrics.timeouts += 1
                else:
                    metrics.connection_errors += 1
            if cf_ray and "-" in cf_ray:
                metrics.cf_colos[cf_ray.rsplit("-", 1)[-1].upper()] += 1

    def pod_snapshot(self, pod: str) -> dict[str, Any]:
        now = self.clock()
        with self._lock:
            metrics = self._pods.get(pod)
            if metrics is None:
                return {"requests": 0}
            active = (
                (metrics.last_request - metrics.first_request)
                if metrics.first_request and metrics.last_request
                else 0.0
            )
            recent = [t for t in metrics.recent if now - t <= _RATE_WINDOW_SECONDS]
            window = min(
                _RATE_WINDOW_SECONDS, max(1.0, now - (metrics.first_request or now))
            )
            return {
                "requests": metrics.requests,
                "status_counts": dict(sorted(metrics.status.items())),
                "outcomes": dict(sorted(metrics.kinds.items())),
                "timeouts": metrics.timeouts,
                "connection_errors": metrics.connection_errors,
                "network_errors": dict(metrics.errors.most_common(10)),
                "retries": metrics.retries,
                "bytes_in": metrics.bytes_in,
                "bytes_out": metrics.bytes_out,
                "latency_seconds": latency_summary(metrics.latencies),
                "in_flight": metrics.in_flight,
                "max_in_flight": metrics.max_in_flight,
                "rps_avg": round(metrics.requests / max(active, 1.0), 3)
                if metrics.requests
                else None,
                "rps_recent": round(len(recent) / window, 3),
                "rate_limited": metrics.status.get("429", 0),
                "cloudflare_challenges": metrics.kinds.get("cf_challenge", 0)
                + metrics.kinds.get("cf_block", 0),
                "cloudflare_colos": dict(metrics.cf_colos.most_common(5)),
                "sample_host": metrics.sample_host,
            }

    def pods(self) -> list[str]:
        with self._lock:
            return list(self._pods)

    def totals(self) -> dict[str, Any]:
        elapsed = max(1.0, self.clock() - self.started)
        with self._lock:
            pods = list(self._pods.values())
            status: Counter[str] = Counter()
            kinds: Counter[str] = Counter()
            latencies: list[float] = []
            errors: Counter[str] = Counter()
            for metrics in pods:
                status.update(metrics.status)
                kinds.update(metrics.kinds)
                latencies.extend(metrics.latencies)
                errors.update(metrics.errors)
            requests = sum(m.requests for m in pods)
            return {
                "requests": requests,
                "status_counts": dict(sorted(status.items())),
                "outcomes": dict(sorted(kinds.items())),
                "rate_limited": status.get("429", 0),
                "cloudflare_challenges": kinds.get("cf_challenge", 0)
                + kinds.get("cf_block", 0),
                "timeouts": sum(m.timeouts for m in pods),
                "connection_errors": sum(m.connection_errors for m in pods),
                "network_errors": dict(errors.most_common(10)),
                "retries": sum(m.retries for m in pods),
                "bytes_in": sum(m.bytes_in for m in pods),
                "bytes_out": sum(m.bytes_out for m in pods),
                "latency_seconds": latency_summary(latencies),
                "rps_avg": round(requests / elapsed, 3),
                "in_flight": sum(m.in_flight for m in pods),
            }


# --------------------------------------------------------------------------- resources


def _rss_bytes() -> int | None:
    try:
        with open("/proc/self/status", encoding="utf-8") as handle:
            for line in handle:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) * 1024
    except OSError:
        pass
    return None


def _host_net_bytes() -> dict[str, int] | None:
    """Host-wide rx/tx bytes from /proc/net/dev (Linux only, excluding loopback)."""
    try:
        with open("/proc/net/dev", encoding="utf-8") as handle:
            lines = handle.readlines()[2:]
    except OSError:
        return None
    rx = tx = 0
    for line in lines:
        name, _, data = line.partition(":")
        if name.strip() == "lo":
            continue
        fields = data.split()
        if len(fields) >= 9:
            rx += int(fields[0])
            tx += int(fields[8])
    return {"rx": rx, "tx": tx}


def _load_avg() -> list[float] | None:
    try:
        return [round(v, 2) for v in os.getloadavg()]
    except (AttributeError, OSError):
        return None


class ResourceSampler:
    """CPU / memory / network deltas since the sampler was created (or last snapshot)."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self.clock = clock
        self.started = clock()
        usage = resource.getrusage(resource.RUSAGE_SELF)
        self._cpu0 = usage.ru_utime + usage.ru_stime
        self._net0 = _host_net_bytes()
        self._last_t = self.started
        self._last_cpu = self._cpu0
        self.peak_rss = 0

    @staticmethod
    def _maxrss_bytes(usage: Any) -> int:
        # Linux reports KiB, macOS bytes.
        return (
            int(usage.ru_maxrss)
            if sys.platform == "darwin"
            else int(usage.ru_maxrss) * 1024
        )

    def snapshot(self) -> dict[str, Any]:
        now = self.clock()
        usage = resource.getrusage(resource.RUSAGE_SELF)
        cpu = usage.ru_utime + usage.ru_stime
        wall = max(1e-6, now - self.started)
        window = max(1e-6, now - self._last_t)
        recent_pct = (cpu - self._last_cpu) / window * 100
        self._last_t, self._last_cpu = now, cpu
        rss = _rss_bytes()
        maxrss = self._maxrss_bytes(usage)
        self.peak_rss = max(self.peak_rss, maxrss, rss or 0)
        net = _host_net_bytes()
        host_net = None
        if net is not None and self._net0 is not None:
            host_net = {
                "rx_bytes": net["rx"] - self._net0["rx"],
                "tx_bytes": net["tx"] - self._net0["tx"],
                "note": "host-wide, all processes",
            }
        return {
            "cpu_user_seconds": round(usage.ru_utime, 2),
            "cpu_system_seconds": round(usage.ru_stime, 2),
            "cpu_seconds": round(cpu - self._cpu0, 2),
            "cpu_percent_avg": round((cpu - self._cpu0) / wall * 100, 1),
            "cpu_percent_recent": round(recent_pct, 1),
            "rss_bytes": rss,
            "max_rss_bytes": self.peak_rss,
            "threads": threading.active_count(),
            "load_avg": _load_avg(),
            "host_network": host_net,
        }


# --------------------------------------------------------------------------- network identity


def local_ip(probe: str = "1.1.1.1") -> str | None:
    """The source address the OS would use for outbound traffic (no packet is sent)."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect((probe, 80))
        return sock.getsockname()[0]
    except OSError:
        return None
    finally:
        sock.close()


def resolve_ips(host: str, timeout: float = 5.0) -> list[str]:
    result: list[str] = []
    previous = socket.getdefaulttimeout()
    socket.setdefaulttimeout(timeout)
    try:
        for info in socket.getaddrinfo(host, 443, proto=socket.IPPROTO_TCP):
            address = info[4][0]
            if address not in result:
                result.append(address)
    except OSError:
        pass
    finally:
        socket.setdefaulttimeout(previous)
    return result


def network_identity(proxy_env: dict[str, str] | None = None) -> dict[str, Any]:
    env = proxy_env if proxy_env is not None else os.environ
    proxies = {
        key: value
        for key, value in env.items()
        if key.lower() in {"https_proxy", "http_proxy", "all_proxy"} and value
    }
    return {
        "hostname": socket.gethostname(),
        "local_ip": local_ip(),
        "pid": os.getpid(),
        "python": platform.python_version(),
        "platform": platform.platform(),
        "proxy": bool(proxies),
    }


def human_bytes(value: float | None) -> str:
    if value is None:
        return "n/a"
    for unit in ("B", "KB", "MB", "GB"):
        if abs(value) < 1024:
            return f"{value:.0f}{unit}" if unit == "B" else f"{value:.1f}{unit}"
        value /= 1024
    return f"{value:.1f}TB"
