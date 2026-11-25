"""metrics.py — telemetry for traffic_officer.py.

Create one MetricsCollector and pass it into the simulation. It records:

* Request & outcome counters — attempts vs. logical requests, exact status
  codes plus 2xx/3xx/4xx/5xx buckets, timeouts, network client errors,
  retries triggered / exhausted.
* Session counters — started / completed / zero-hit / exceptions.
* Latency per HTTP attempt and per logical visit (time.perf_counter deltas),
  kept in bounded deques so long runs never grow memory; summaries report
  count, mean, min, p50, p95, p99, max (percentiles over retained samples,
  overflow counted in dropped_samples).
* Periodic background snapshots — windowed throughput, error/retry rates,
  window p50/p95.
* Final summary table on shutdown + optional JSON dump.

Dependency-free.
"""

from __future__ import annotations

import asyncio
import collections
import json
import math
import os
import sys
import time


__all__ = ["MetricsCollector", "DEFAULT_SNAPSHOT_INTERVAL"]

# Background snapshot cadence in seconds; override via METRICS_SNAPSHOT_INTERVAL.
DEFAULT_SNAPSHOT_INTERVAL = 15.0

# Outcome strings understood by record_attempt() / record_logical().
OUTCOME_SUCCESS = "success"            # 2xx / 3xx
OUTCOME_RETRY = "retry"                # 5xx / timeout / network error -> retry
OUTCOME_CLIENT_ERROR = "client_error"  # 4xx (no retry)
OUTCOME_EXHAUSTED = "exhausted"        # logical visit still RETRY after retries


def _percentile(sorted_samples, pct):
    """Percentile with linear interpolation over an already-sorted sequence."""
    n = len(sorted_samples)
    if n == 0:
        return None
    if n == 1:
        return sorted_samples[0]
    k = (n - 1) * (pct / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return sorted_samples[int(k)]
    return sorted_samples[f] + (sorted_samples[c] - sorted_samples[f]) * (k - f)


def _fmt_secs(value):
    return "-" if value is None else f"{value:.4f}s"


def _fmt_pct(value):
    return "-" if value is None else f"{value * 100:.2f}%"


class _LatencyStats:
    """Bounded latency recorder.

    Keeps a capped deque of samples (oldest dropped when full) plus running
    count/sum/min/max, so mean/min/max stay exact for the whole run while
    percentiles are computed over the retained samples.
    """

    __slots__ = ("max_samples", "_samples", "_count", "_sum", "_min", "_max", "_dropped")

    def __init__(self, max_samples: int = 65536):
        self.max_samples = max(1, int(max_samples))
        self._samples = collections.deque(maxlen=self.max_samples)
        self._count = 0
        self._sum = 0.0
        self._min = math.inf
        self._max = -math.inf
        self._dropped = 0

    def record(self, seconds: float) -> None:
        if seconds < 0:
            seconds = 0.0
        self._count += 1
        self._sum += seconds
        if seconds < self._min:
            self._min = seconds
        if seconds > self._max:
            self._max = seconds
        if len(self._samples) == self.max_samples:
            self._dropped += 1
        self._samples.append(seconds)

    def summary(self) -> dict:
        if self._count == 0:
            return {"count": 0, "mean": None, "min": None, "p50": None,
                    "p95": None, "p99": None, "max": None, "dropped_samples": 0}
        ordered = sorted(self._samples)
        return {
            "count": self._count,
            "mean": self._sum / self._count,
            "min": self._min,
            "p50": _percentile(ordered, 50),
            "p95": _percentile(ordered, 95),
            "p99": _percentile(ordered, 99),
            "max": self._max,
            "dropped_samples": self._dropped,
        }


class MetricsCollector:
    """Collects counters and latency samples; reports periodically and at exit.

    Usage:
        metrics = MetricsCollector(snapshot_interval=15.0)
        ... pass `metrics` down into the vuser/session/visit call chain ...
        metrics.start_reporter()
        try:
            ... run simulation ...
        finally:
            await metrics.stop_reporter()
            metrics.print_final_summary()
            metrics.dump_json("traffic_metrics.json")   # optional
    """

    def __init__(self, snapshot_interval: float | None = None,
                 max_latency_samples: int = 65536,
                 report_stream=None):
        if snapshot_interval is None:
            snapshot_interval = float(
                os.environ.get("METRICS_SNAPSHOT_INTERVAL", DEFAULT_SNAPSHOT_INTERVAL))
        self.snapshot_interval = float(snapshot_interval)
        self._stream = report_stream if report_stream is not None else sys.stdout
        self._start_time = time.perf_counter()
        self._start_wall = time.time()

        # ---- request & outcome counters ---------------------------------
        self.total_attempts = 0            # every HTTP attempt, incl. retries
        self.unique_logical_requests = 0   # full visits incl. their retries
        self.attempt_successes = 0         # attempts returning 2xx/3xx
        self.attempt_client_errors = 0     # attempts returning 4xx
        self.timeouts = 0                  # asyncio.TimeoutError attempts
        self.net_client_errors = 0         # aiohttp.ClientError attempts
        self.retries_triggered = 0         # attempts that came back RETRY
        self.retries_exhausted = 0         # logical visits still RETRY at the end
        self.logical_successes = 0
        self.logical_client_errors = 0     # logical visits ended by a 4xx

        # ---- status-code breakdown --------------------------------------
        self.status_counts = collections.Counter()   # exact codes: 200, 404, 503, ...

        # ---- per-host tallies & latency ---------------------------------
        self.host_attempts = collections.Counter()
        self.host_failures = collections.Counter()   # non-success outcomes
        self.latency_attempt_overall = _LatencyStats(max_latency_samples)
        self.latency_by_host = collections.defaultdict(
            lambda: _LatencyStats(max_latency_samples))
        self.latency_logical = _LatencyStats(max_latency_samples)

        # ---- session counters -------------------------------------------
        self.sessions_started = 0
        self.sessions_completed = 0
        self.zero_hit_sessions = 0
        self.session_exceptions = 0
        
        # ---- session paths tracking -------------------------------------
        self.session_paths = {}  # Dict mapping user_ip -> list of session journeys
        self._current_session_paths = []
        self._current_session_host = None
        self._current_session_user_ip = None
        
        # ---- user behavior stats (dwell & session gaps) -----------------
        self.dwell_times = _LatencyStats(max_latency_samples)
        self.session_gaps = _LatencyStats(max_latency_samples)

        # ---- window state for periodic snapshots ------------------------
        self._window_t0 = time.perf_counter()
        self._window_attempts = 0
        self._window_retries = 0
        self._window_errors = 0            # 4xx + timeouts + network errors
        self._window_latency = collections.deque(maxlen=max_latency_samples)
        self._reporter_task: asyncio.Task | None = None

    # ------------------------------------------------------------------
    # Recording API (called from the simulation code)
    # ------------------------------------------------------------------
    def record_attempt(self, outcome: str, *, status: int | None = None,
                       elapsed: float | None = None, host: str | None = None,
                       error: str | None = None) -> None:
        """Record one HTTP attempt.

        outcome: "success" (2xx/3xx), "retry" (5xx/timeout/network error)
                 or "client_error" (4xx).
        status:  HTTP status code, None for exceptions.
        elapsed: attempt duration in seconds (time.perf_counter() delta).
        host:    target host (from the Host header) for per-host stats.
        error:   "timeout" or "client_error" for network-level failures.
        """
        self.total_attempts += 1
        if status is not None:
            self.status_counts[int(status)] += 1
        if elapsed is not None:
            self.latency_attempt_overall.record(elapsed)
            self._window_latency.append(elapsed)
            if host:
                self.latency_by_host[host].record(elapsed)
        if host:
            self.host_attempts[host] += 1

        if outcome == OUTCOME_SUCCESS:
            self.attempt_successes += 1
        elif outcome == OUTCOME_RETRY:
            self.retries_triggered += 1
            if host:
                self.host_failures[host] += 1
            if error == "timeout":
                self.timeouts += 1
            elif error == "client_error":
                self.net_client_errors += 1
        elif outcome == OUTCOME_CLIENT_ERROR:
            self.attempt_client_errors += 1
            if host:
                self.host_failures[host] += 1

    def record_logical(self, outcome: str, *, elapsed: float | None = None) -> None:
        """Record one completed logical request (all of its attempts done).

        outcome: "success", "client_error" (ended by 4xx) or "exhausted"
                 (still RETRY after the retry budget was spent). Retried
                 attempts are already counted individually in record_attempt.
        elapsed: optional wall time of the whole visit incl. retries.
        """
        self.unique_logical_requests += 1
        if elapsed is not None:
            self.latency_logical.record(elapsed)
        if outcome == OUTCOME_SUCCESS:
            self.logical_successes += 1
        elif outcome == OUTCOME_CLIENT_ERROR:
            self.logical_client_errors += 1
        elif outcome == OUTCOME_EXHAUSTED:
            self.retries_exhausted += 1

    def record_session_start(self) -> None:
        self.sessions_started += 1

    def record_session_completed(self, hits: int) -> None:
        """A browsing session returned normally; `hits` = successful pages."""
        self.sessions_completed += 1
        if hits == 0:
            self.zero_hit_sessions += 1

    def record_session_exception(self) -> None:
        self.session_exceptions += 1

    def record_dwell(self, seconds: float) -> None:
        """Record the time a user spent on a successfully loaded page."""
        self.dwell_times.record(seconds)

    def record_session_gap(self, seconds: float) -> None:
        """Record the sleep time between two browsing sessions."""
        self.session_gaps.record(seconds)
        
    def start_session_path_tracking(self, host: str, user_ip: str) -> None:
        """Begin tracking the page path for a new browsing session."""
        self._current_session_host = host
        self._current_session_user_ip = user_ip
        self._current_session_paths = []

    def record_successful_page(self, path: str) -> None:
        """Record a successfully loaded page path for the current session."""
        self._current_session_paths.append(path)

    def finalize_session_paths(self) -> None:
        """Save the tracked paths for the current session under the user's IP."""
        if self._current_session_paths:
            user_ip = self._current_session_user_ip
            if user_ip not in self.session_paths:
                self.session_paths[user_ip] = []
            
            self.session_paths[user_ip].append({
                "host": self._current_session_host,
                "path": list(self._current_session_paths)
            })
            
        self._current_session_paths = []
        self._current_session_host = None
        self._current_session_user_ip = None

    # ------------------------------------------------------------------
    # Periodic snapshots (background asyncio task)
    # ------------------------------------------------------------------
    def start_reporter(self) -> asyncio.Task:
        if self._reporter_task is None or self._reporter_task.done():
            self._reporter_task = asyncio.get_running_loop().create_task(
                self._report_loop())
        return self._reporter_task

    async def stop_reporter(self) -> None:
        task, self._reporter_task = self._reporter_task, None
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def _report_loop(self) -> None:
        while True:
            await asyncio.sleep(self.snapshot_interval)
            self.emit_snapshot()

    def _total_errors(self) -> int:
        return self.attempt_client_errors + self.timeouts + self.net_client_errors

    def _reset_window(self) -> None:
        # Window counters are baselines of the cumulative totals at the last
        # snapshot; emit_snapshot() reports totals-minus-baseline.
        self._window_t0 = time.perf_counter()
        self._window_attempts = self.total_attempts
        self._window_retries = self.retries_triggered
        self._window_errors = self._total_errors()
        self._window_latency.clear()

    def emit_snapshot(self) -> None:
        now = time.perf_counter()
        w_dt = max(now - self._window_t0, 1e-9)
        tot_dt = max(now - self._start_time, 1e-9)

        w_attempts = self.total_attempts - self._window_attempts
        w_retries = self.retries_triggered - self._window_retries
        w_errors = self._total_errors() - self._window_errors
        w_ordered = sorted(self._window_latency)
        w_p50 = _percentile(w_ordered, 50)
        w_p95 = _percentile(w_ordered, 95)

        overall = self.latency_attempt_overall.summary()
        err_rate = self._total_errors() / self.total_attempts if self.total_attempts else 0.0
        retry_rate = self.retries_triggered / self.total_attempts if self.total_attempts else 0.0

        lines = [
            f"[metrics @ {time.strftime('%H:%M:%S')}] "
            f"elapsed={now - self._start_time:,.0f}s "
            f"window({w_dt:.0f}s): {w_attempts:,} attempts "
            f"({w_attempts / w_dt:,.1f} req/s), "
            f"retries={w_retries:,} ({w_retries / max(w_attempts, 1) * 100:.1f}%), "
            f"errors={w_errors:,} ({w_errors / max(w_attempts, 1) * 100:.1f}%), "
            f"p50={_fmt_secs(w_p50)} p95={_fmt_secs(w_p95)}",
            f"[metrics]  cumulative: {self.total_attempts:,} attempts "
            f"({self.total_attempts / tot_dt:,.1f} req/s), "
            f"retry rate={_fmt_pct(retry_rate)}, error rate={_fmt_pct(err_rate)}, "
            f"p95={_fmt_secs(overall['p95'])}, "
            f"logical visits={self.unique_logical_requests:,} "
            f"(exhausted={self.retries_exhausted:,})",
        ]
        print("\n".join(lines), file=self._stream, flush=True)
        self._reset_window()

    # ------------------------------------------------------------------
    # Final summary
    # ------------------------------------------------------------------
    def summary(self) -> dict:
        elapsed = time.perf_counter() - self._start_time
        buckets = collections.Counter()
        for code, n in self.status_counts.items():
            if 200 <= code < 300:
                buckets["2xx"] += n
            elif 300 <= code < 400:
                buckets["3xx"] += n
            elif 400 <= code < 500:
                buckets["4xx"] += n
            elif 500 <= code < 600:
                buckets["5xx"] += n
            else:
                buckets["other"] += n
        hosts = {}
        for host in sorted(set(self.host_attempts) | set(self.latency_by_host)):
            h = self.latency_by_host.get(host)
            hosts[host] = {
                "attempts": self.host_attempts.get(host, 0),
                "failures": self.host_failures.get(host, 0),
                "latency": h.summary() if h is not None else _LatencyStats(1).summary(),
            }
        return {
            "started_at": self._start_wall,
            "elapsed_seconds": elapsed,
            "requests": {
                "total_attempts": self.total_attempts,
                "unique_logical_requests": self.unique_logical_requests,
                "attempt_successes": self.attempt_successes,
                "attempt_client_errors_4xx": self.attempt_client_errors,
                "timeouts": self.timeouts,
                "net_client_errors": self.net_client_errors,
                "retries_triggered": self.retries_triggered,
                "retries_exhausted": self.retries_exhausted,
                "logical_successes": self.logical_successes,
                "logical_client_errors": self.logical_client_errors,
                "throughput_attempts_per_sec":
                    self.total_attempts / elapsed if elapsed > 0 else None,
            },
            "status_codes": {
                "exact": dict(sorted(self.status_counts.items())),
                "buckets": dict(buckets),
            },
            "latency_attempts": self.latency_attempt_overall.summary(),
            "latency_logical_visits": self.latency_logical.summary(),
            "per_host": hosts,
            "sessions": {
                "started": self.sessions_started,
                "completed": self.sessions_completed,
                "zero_hit": self.zero_hit_sessions,
                "exceptions": self.session_exceptions,
            },
            "dwell_times": self.dwell_times.summary(),
            "session_gaps": self.session_gaps.summary(),
            "session_paths": self.session_paths,
        }

    def render_final_summary(self) -> str:
        s = self.summary()
        req, ses = s["requests"], s["sessions"]
        lat, llat = s["latency_attempts"], s["latency_logical_visits"]
        codes = s["status_codes"]
        width = 34

        def lat_line(stats):
            return (f"  count={stats['count']:,}  dropped={stats['dropped_samples']:,}\n"
                    f"  mean={_fmt_secs(stats['mean'])}  min={_fmt_secs(stats['min'])}  "
                    f"p50={_fmt_secs(stats['p50'])}  p95={_fmt_secs(stats['p95'])}  "
                    f"p99={_fmt_secs(stats['p99'])}  max={_fmt_secs(stats['max'])}")

        lines = [
            "=" * 62,
            f"FINAL SUMMARY   elapsed {s['elapsed_seconds']:,.1f}s   "
            f"({time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(s['started_at']))})",
            "=" * 62,
            "-- Requests & outcomes " + "-" * (width - 22),
        ]
        rows = [
            ("total_attempts (incl. retries)", f"{req['total_attempts']:,}"),
            ("unique_logical_requests", f"{req['unique_logical_requests']:,}"),
            ("attempt successes (2xx/3xx)", f"{req['attempt_successes']:,}"),
            ("attempt 4xx client errors", f"{req['attempt_client_errors_4xx']:,}"),
            ("timeouts (asyncio.TimeoutError)", f"{req['timeouts']:,}"),
            ("client_errors (aiohttp)", f"{req['net_client_errors']:,}"),
            ("retries_triggered", f"{req['retries_triggered']:,}"),
            ("retries_exhausted", f"{req['retries_exhausted']:,}"),
            ("logical successes", f"{req['logical_successes']:,}"),
            ("logical 4xx endings", f"{req['logical_client_errors']:,}"),
            ("throughput (attempts/s)",
             "-" if req["throughput_attempts_per_sec"] is None
             else f"{req['throughput_attempts_per_sec']:,.2f}"),
        ]
        lines += [f"  {k:<{width}} {v:>14}" for k, v in rows]

        lines.append("-- Status codes " + "-" * (width - 15))
        if codes["exact"]:
            exact = ", ".join(f"{code}={n:,}" for code, n in codes["exact"].items())
            buckets = ", ".join(f"{b}={n:,}" for b, n in sorted(codes["buckets"].items()))
            lines.append(f"  {exact}")
            lines.append(f"  {buckets}")
        else:
            lines.append("  (no HTTP status recorded)")

        lines.append("-- Latency per HTTP attempt " + "-" * (width - 26))
        lines.append(lat_line(lat))
        lines.append("-- Latency per logical visit (incl. retries) " + "-" * 8)
        lines.append(lat_line(llat))

        if s["per_host"]:
            lines.append("-- Per-host breakdown " + "-" * (width - 21))
            for host, h in s["per_host"].items():
                lines.append(
                    f"  {host:<16} attempts={h['attempts']:>9,}  "
                    f"failures={h['failures']:>7,}  p95={_fmt_secs(h['latency']['p95'])}")

        lines.append("-- Sessions " + "-" * (width - 11))
        lines += [
            f"  {'sessions_started':<{width}} {ses['started']:>14,}",
            f"  {'sessions_completed':<{width}} {ses['completed']:>14,}",
            f"  {'zero_hit_sessions':<{width}} {ses['zero_hit']:>14,}",
            f"  {'session_exceptions':<{width}} {ses['exceptions']:>14,}",
        ]
        lines.append("-- Dwell time (time spent on page) " + "-" * (width - 32))
        lines.append(lat_line(s["dwell_times"]))
        lines.append("-- Session gap (time between sessions) " + "-" * 2)
        lines.append(lat_line(s["session_gaps"]))
        
        lines.append("=" * 62)
        return "\n".join(lines)

    def print_final_summary(self) -> None:
        print(self.render_final_summary(), file=self._stream, flush=True)

    # ------------------------------------------------------------------
    # Optional machine-readable dump
    # ------------------------------------------------------------------
    def to_json(self) -> str:
        return json.dumps(self.summary(), indent=2, default=str)

    def dump_json(self, path: str) -> str:
        with open(path, "w", encoding="utf-8") as f:
            f.write(self.to_json())
        return path
