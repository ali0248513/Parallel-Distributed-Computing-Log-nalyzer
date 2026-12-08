"""Multithreaded producer-consumer log analyzer.

Pipeline: files -> producer threads -> a BOUNDED shared queue -> consumer
threads (each with its own local Counters) -> a merge step that sums the
per-consumer Counters into the final result. This must produce output
identical to core.serial_analyzer.analyze_serial on the same input -- see
core/compare.py for the correctness check that proves it.

Threads only, no multiprocessing: all threads share one GIL, so the real
speedup here comes from overlapping I/O-bound file reads (producers) with
CPU-bound regex parsing (consumers), not from true parallel execution of
Python bytecode.
"""

from __future__ import annotations

import logging
import os
import queue
import threading
import time
from collections import Counter
from pathlib import Path
from typing import Optional

from core.serial_analyzer import parse_line
from core.stats import AnalysisResult, LiveStats, SharedCounter

logger = logging.getLogger(__name__)

MALFORMED_SAMPLE_CAP = 50

# A consumer's slot in the shared `results` list:
# (status_counts, ip_counts, malformed, lines_handled, malformed_samples).
ConsumerResult = tuple[Counter, Counter, int, int, list[str]]

# Sentinel put on the queue once per consumer to signal "no more work".
_SENTINEL = None


def validate_params(
    num_producers: int, num_consumers: int, queue_size: int
) -> tuple[int, int, int, list[str]]:
    """Clamp invalid pipeline parameters to safe values and collect warnings
    about anything that was clamped or merely suspicious.

    Callers (app.py, cli.py) are expected to call this before analyze_parallel
    and surface the returned warnings to the user (toast/banner on the web UI,
    a stderr line on the CLI) -- analyze_parallel itself assumes valid input.
    """
    warnings: list[str] = []
    cpu_count = os.cpu_count() or 1

    if num_producers < 1:
        warnings.append(f"producers={num_producers} is invalid; clamped to 1")
        num_producers = 1

    if num_consumers < 1:
        warnings.append(f"consumers={num_consumers} is invalid; clamped to 1")
        num_consumers = 1
    elif num_consumers > cpu_count:
        warnings.append(
            f"consumers={num_consumers} exceeds this machine's CPU thread count "
            f"({cpu_count}); threads aren't bound 1:1 to cores so this still runs, "
            "but extra consumers beyond that count are unlikely to add real "
            "throughput under Python's GIL"
        )

    if queue_size < 1:
        warnings.append(f"queue_size={queue_size} is invalid; clamped to 1")
        queue_size = 1

    return num_producers, num_consumers, queue_size, warnings


def _split_round_robin(file_paths: list[Path], num_producers: int) -> list[list[Path]]:
    """Assign files to producers round-robin. A bucket may be empty if there
    are fewer files than producers -- that producer's thread simply does
    nothing and exits immediately (handled in `_producer_worker`)."""
    buckets: list[list[Path]] = [[] for _ in range(num_producers)]
    for idx, path in enumerate(file_paths):
        buckets[idx % num_producers].append(path)
    return buckets


def _producer_worker(
    producer_id: int,
    files: list[Path],
    q: "queue.Queue[Optional[list[str]]]",
    batch_size: int,
) -> None:
    """Read assigned files and push line batches onto the shared queue.

    Lines are batched (default 500/batch) rather than put() one at a time.
    queue.Queue.put()/get() each acquire an internal lock; at 100k+ lines that
    per-call lock overhead would dominate the actual parsing work, so batching
    amortizes it across many lines per lock acquisition. This is a deliberate
    throughput optimisation, not an accident of the implementation.

    q.put() blocks once the bounded queue is full -- that block IS the
    backpressure mechanism: a producer that is faster than the consumers
    simply pauses here instead of growing memory without limit.
    """
    for path in files:
        try:
            with open(path, "r", encoding="utf-8", errors="replace") as f:
                batch: list[str] = []
                for line in f:
                    batch.append(line)
                    if len(batch) >= batch_size:
                        q.put(batch)
                        batch = []
                if batch:  # flush a final partial batch (file didn't end on a boundary)
                    q.put(batch)
        except OSError:
            logger.exception("producer-%d failed to read %s", producer_id, path)


def _consumer_worker(
    consumer_id: int,
    q: "queue.Queue[Optional[list[str]]]",
    shared_counter: Optional[SharedCounter],
    live_stats: Optional[LiveStats],
    results: list[Optional[ConsumerResult]],
) -> None:
    """Parse batches into this consumer's OWN local Counters -- no shared
    counter is touched in the per-line parsing loop. Only the batch-level
    progress update below touches shared state, and that update goes through
    SharedCounter's lock.

    Each consumer writes only to `results[consumer_id]`, its own slot, so no
    lock is needed for that final write even though `results` is a list
    shared across threads.

    A consumer that raises on a batch is caught and logged, not allowed to
    kill the thread: one bad batch must not hang the whole pipeline (the
    sentinel count handed out by the main thread assumes every consumer
    thread is still alive to receive one).
    """
    status_counts: Counter[int] = Counter()
    ip_counts: Counter[str] = Counter()
    malformed = 0
    malformed_samples: list[str] = []
    lines_handled = 0

    while True:
        batch = q.get()
        try:
            if batch is _SENTINEL:
                break  # this consumer's one sentinel: stop, no more work coming
            for raw_line in batch:
                line = raw_line.rstrip("\n")
                if not line:
                    continue
                lines_handled += 1
                parsed = parse_line(line)  # same parser as the serial baseline
                if parsed is None:
                    malformed += 1
                    if len(malformed_samples) < MALFORMED_SAMPLE_CAP:
                        malformed_samples.append(line)
                    continue
                status, ip = parsed
                status_counts[status] += 1
                ip_counts[ip] += 1

            # Lock-protected shared progress update, once per batch (not per
            # line) -- this is the real synchronization point the viva asks
            # about: a plain shared int would race across threads here.
            if shared_counter is not None:
                shared_counter.increment(len(batch))
            if live_stats is not None:
                live_stats.add_lines(len(batch), worker=f"consumer-{consumer_id}")
        except Exception:
            logger.exception("consumer-%d failed on a batch; continuing", consumer_id)
        finally:
            q.task_done()

    results[consumer_id] = (status_counts, ip_counts, malformed, lines_handled, malformed_samples)


def analyze_parallel(
    file_paths: list[str | Path],
    num_producers: int = 2,
    num_consumers: int = 4,
    queue_size: int = 1000,
    live_stats: Optional[LiveStats] = None,
    batch_size: int = 500,
) -> AnalysisResult:
    """Run the producer-consumer pipeline and return an AnalysisResult.

    `live_stats`, if given, is updated throughout: lines processed (via the
    lock-protected SharedCounter), a sampled queue depth, and per-consumer
    line counts, so the dashboard's live charts have something to show.
    """
    start = time.perf_counter()

    paths = [Path(p) for p in file_paths]
    # Bounded on purpose: an unbounded queue would let producers race ahead of
    # consumers with no limit, hiding the backpressure behaviour this pipeline
    # is meant to demonstrate and risking unbounded memory use on large inputs.
    work_queue: "queue.Queue[Optional[list[str]]]" = queue.Queue(maxsize=queue_size)
    shared_counter = SharedCounter()
    results: list[Optional[ConsumerResult]] = [None] * num_consumers

    buckets = _split_round_robin(paths, num_producers)

    # Background thread samples queue depth ~10x/sec. The queue's real depth
    # changes far more often than that; this is purely for a smooth-looking
    # live chart, not for pipeline correctness.
    stop_monitor = threading.Event()

    def _monitor() -> None:
        while not stop_monitor.is_set():
            if live_stats is not None:
                live_stats.set_queue_depth(work_queue.qsize())
            time.sleep(0.1)

    monitor_thread = threading.Thread(target=_monitor, daemon=True)
    monitor_thread.start()

    if live_stats is not None:
        live_stats.set_active_producers(sum(1 for bucket in buckets if bucket))
        live_stats.set_active_consumers(num_consumers)

    consumer_threads = [
        threading.Thread(
            target=_consumer_worker,
            args=(i, work_queue, shared_counter, live_stats, results),
        )
        for i in range(num_consumers)
    ]
    producer_threads = [
        threading.Thread(target=_producer_worker, args=(i, buckets[i], work_queue, batch_size))
        for i in range(num_producers)
    ]

    # Consumers start first so they are ready to drain the queue as soon as
    # producers begin putting batches onto it.
    for c in consumer_threads:
        c.start()
    for p in producer_threads:
        p.start()

    for p in producer_threads:
        p.join()
    if live_stats is not None:
        live_stats.set_active_producers(0)

    # SHUTDOWN: exactly one None sentinel per consumer. Every consumer thread
    # is blocked on queue.get() waiting for work or a sentinel, so each one
    # must receive exactly one to be able to break its loop and terminate --
    # too few would leave a consumer hanging forever; too many is harmless but
    # pointless since no consumer reads twice.
    for _ in range(num_consumers):
        work_queue.put(_SENTINEL)

    for c in consumer_threads:
        c.join()
    if live_stats is not None:
        live_stats.set_active_consumers(0)

    stop_monitor.set()
    monitor_thread.join(timeout=1.0)

    # MERGE: the only point where counts are combined across threads. Each
    # consumer's Counter was entirely local up to this point, so this sum is
    # the single authoritative place that produces the final totals.
    status_counts: Counter[int] = Counter()
    ip_counts: Counter[str] = Counter()
    malformed = 0
    malformed_samples: list[str] = []
    total_lines = 0
    for entry in results:
        if entry is None:
            continue  # a consumer that got 0 batches (e.g. too many consumers for the data)
        c_status, c_ips, c_malformed, c_lines, c_samples = entry
        status_counts.update(c_status)
        ip_counts.update(c_ips)
        malformed += c_malformed
        total_lines += c_lines
        malformed_samples.extend(c_samples)

    elapsed = time.perf_counter() - start

    if live_stats is not None:
        live_stats.mark_done()

    return AnalysisResult(
        status_counts=dict(status_counts),
        ip_counts=ip_counts,
        total_lines=total_lines,
        malformed=malformed,
        elapsed=elapsed,
        mode="parallel",
        malformed_samples=malformed_samples[:MALFORMED_SAMPLE_CAP],
    )
