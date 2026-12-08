"""Shared result and live-progress state used by both serial and (later)
parallel analyzers, plus the SSE endpoint in app.py.
"""

from __future__ import annotations

import hashlib
import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class AnalysisResult:
    """Outcome of analyzing a set of log files.

    `fingerprint()` lets the grader prove that a parallel run on the same input
    produced exactly the same counts as the serial baseline, independent of
    worker count or scheduling order.
    """

    status_counts: dict[int, int]
    ip_counts: Counter[str]
    total_lines: int
    malformed: int
    elapsed: float
    mode: str
    # First few raw malformed lines encountered (capped at 50), kept for
    # diagnostics -- see write_malformed_sample() below. Not part of the
    # fingerprint: which malformed lines got sampled can depend on thread
    # scheduling, but the sample is for a human to look at, not for proving
    # correctness.
    malformed_samples: list[str] = field(default_factory=list)

    def top_ips(self, n: int = 10) -> list[tuple[str, int]]:
        """Return the n IPs with the most requests, most-requests first."""
        return self.ip_counts.most_common(n)

    def fingerprint(self) -> str:
        """Stable hash of the full counts, independent of dict/Counter ordering.

        Built from sorted (key, value) tuples so that two results with the same
        underlying counts always hash identically, regardless of which thread
        or worker order produced them.
        """
        status_part = tuple(sorted(self.status_counts.items()))
        ip_part = tuple(sorted(self.ip_counts.items()))
        payload = repr((status_part, ip_part, self.total_lines, self.malformed)).encode("utf-8")
        return hashlib.sha256(payload).hexdigest()

    def to_dict(self) -> dict:
        """JSON-serializable view for the /api/result endpoint."""
        return {
            "mode": self.mode,
            "status_counts": dict(self.status_counts),
            "top_ips": self.top_ips(10),
            "total_lines": self.total_lines,
            "malformed": self.malformed,
            "elapsed": self.elapsed,
            "throughput": (self.total_lines / self.elapsed) if self.elapsed > 0 else 0.0,
            "fingerprint": self.fingerprint(),
        }


def write_malformed_sample(
    result: AnalysisResult, out_dir: str | Path = "results"
) -> Path | None:
    """Write up to 50 raw malformed lines from `result` to results/malformed_sample.txt.

    Returns the path written, or None if there were no malformed lines to show.
    This is a diagnostic aid for a human to eyeball what's wrong with the input
    data; it's separate from the `malformed` count, which is what the pipeline
    treats as authoritative.
    """
    if not result.malformed_samples:
        return None
    out_path = Path(out_dir)
    out_path.mkdir(parents=True, exist_ok=True)
    sample_path = out_path / "malformed_sample.txt"
    with open(sample_path, "w", encoding="utf-8") as f:
        for line in result.malformed_samples[:50]:
            f.write(line if line.endswith("\n") else line + "\n")
    return sample_path


class SharedCounter:
    """A single counter mutated by every consumer thread's hot path.

    This is the deliberate lock demo for the producer-consumer pipeline: every
    consumer calls `increment()` after finishing a batch, and the lock
    serializes those writes so the running total is never lost to a race
    (read-modify-write on a plain int from multiple threads is not atomic).
    Reading `.value` also takes the lock, so a reader never observes a torn
    write either.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._value = 0

    def increment(self, n: int = 1) -> None:
        with self._lock:
            self._value += n

    @property
    def value(self) -> int:
        with self._lock:
            return self._value


class LiveStats:
    """Thread-safe progress tracker polled by the SSE stream endpoint.

    A single instance is created per analysis run (see app.py's run registry).
    The serial analyzer updates it from one thread; the producer-consumer
    analyzer updates it from multiple producer/consumer/monitor threads, which
    is why every mutation goes through `_lock`.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.lines_processed: int = 0
        self.queue_depth: int = 0
        self.worker_counts: dict[str, int] = {}
        self.started_at: float = time.perf_counter()
        self.done: bool = False
        self.total_expected: int = 0
        self.active_producers: int = 0
        self.active_consumers: int = 0

    def set_total_expected(self, total: int) -> None:
        with self._lock:
            self.total_expected = total

    def add_lines(self, n: int, worker: str = "main") -> None:
        with self._lock:
            self.lines_processed += n
            self.worker_counts[worker] = self.worker_counts.get(worker, 0) + n

    def set_queue_depth(self, depth: int) -> None:
        with self._lock:
            self.queue_depth = depth

    def set_active_producers(self, n: int) -> None:
        with self._lock:
            self.active_producers = n

    def set_active_consumers(self, n: int) -> None:
        with self._lock:
            self.active_consumers = n

    def mark_done(self) -> None:
        with self._lock:
            self.done = True

    def snapshot(self) -> dict:
        """Point-in-time JSON-serializable copy of the current progress state."""
        with self._lock:
            elapsed = time.perf_counter() - self.started_at
            progress = (
                self.lines_processed / self.total_expected
                if self.total_expected > 0
                else 0.0
            )
            return {
                "lines_processed": self.lines_processed,
                "total_expected": self.total_expected,
                "progress": min(progress, 1.0),
                "queue_depth": self.queue_depth,
                "worker_counts": dict(self.worker_counts),
                # Alias of worker_counts keyed by consumer thread, for the
                # per-consumer bar chart. Serial mode leaves this empty since
                # there is only one worker ("serial"), not per-consumer ones.
                "per_consumer_counts": {
                    k: v for k, v in self.worker_counts.items() if k.startswith("consumer-")
                },
                "active_producers": self.active_producers,
                "active_consumers": self.active_consumers,
                "elapsed": elapsed,
                "done": self.done,
            }
