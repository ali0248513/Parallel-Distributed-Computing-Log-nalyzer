"""Race-condition demonstration: a classic lost-update bug, with and without a lock.

`run_unsafe` and `run_safe` are deliberately near-duplicates: every thread does
the same three-step, non-atomic increment (read, sleep, write). The ONLY
difference between the two functions is that `run_safe` wraps those three
steps in `with lock:`. Diff them side by side -- that's the whole demo.
"""

from __future__ import annotations

import threading
import time
from typing import Callable, Optional

TIMELINE_CAP = 200  # cap recorded events so the response stays small at high increment counts

LiveCallback = Callable[[int, int, int], None]  # (thread_id, read_value, written_value)


def validate_race_params(num_threads: int, increments_per_thread: int) -> tuple[int, int, list[str]]:
    """Clamp invalid race-demo parameters and collect warnings, same pattern as
    core.parallel_analyzer.validate_params."""
    warnings: list[str] = []
    if num_threads < 1:
        warnings.append(f"threads={num_threads} is invalid; clamped to 1")
        num_threads = 1
    if increments_per_thread < 1:
        warnings.append(f"increments={increments_per_thread} is invalid; clamped to 1")
        increments_per_thread = 1
    return num_threads, increments_per_thread, warnings


def run_unsafe(
    num_threads: int = 8,
    increments_per_thread: int = 1000,
    sleep: float = 0.0001,
    live_cb: Optional[LiveCallback] = None,
) -> dict:
    """Increment a shared counter from many threads with NO synchronization.

    Each thread repeats: read the counter, sleep briefly, write back value+1.
    That sleep is what makes the race reproducible on demand -- without it the
    race still exists (two threads can still interleave their read and write),
    but modern CPUs execute the three steps fast enough that the race may not
    actually show up on every run. The sleep widens the window so a lost
    update is reliable enough to demo every time, not a matter of luck.
    """
    shared = [0]  # single-element list: the "shared counter" every thread reads/writes
    timeline: list[dict] = []

    def worker(thread_id: int) -> None:
        for _ in range(increments_per_thread):
            ts = time.perf_counter()
            tmp = shared[0]              # READ
            time.sleep(sleep)            # widen the interleaving window (see docstring)
            shared[0] = tmp + 1          # WRITE -- lost if another thread read the same tmp
            if len(timeline) < TIMELINE_CAP:
                timeline.append(
                    {"timestamp": ts, "thread_id": thread_id, "read_value": tmp, "written_value": tmp + 1}
                )
            if live_cb is not None:
                live_cb(thread_id, tmp, tmp + 1)

    start = time.perf_counter()
    threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.perf_counter() - start

    expected = num_threads * increments_per_thread
    actual = shared[0]
    lost_updates = expected - actual
    return {
        "expected": expected,
        "actual": actual,
        "lost_updates": lost_updates,
        "elapsed": elapsed,
        "correct": lost_updates == 0,
        "timeline": timeline,
    }


def run_safe(
    num_threads: int = 8,
    increments_per_thread: int = 1000,
    sleep: float = 0.0001,
    live_cb: Optional[LiveCallback] = None,
) -> dict:
    """Identical to run_unsafe, except the read-sleep-write is wrapped in
    `with lock:`. That lock is the ONLY difference between this function and
    run_unsafe -- every other line is the same on purpose."""
    shared = [0]
    lock = threading.Lock()
    timeline: list[dict] = []

    def worker(thread_id: int) -> None:
        for _ in range(increments_per_thread):
            with lock:
                ts = time.perf_counter()
                tmp = shared[0]              # READ
                time.sleep(sleep)            # same artificial window as run_unsafe
                shared[0] = tmp + 1          # WRITE
                if len(timeline) < TIMELINE_CAP:
                    timeline.append(
                        {"timestamp": ts, "thread_id": thread_id, "read_value": tmp, "written_value": tmp + 1}
                    )
            if live_cb is not None:
                live_cb(thread_id, tmp, tmp + 1)

    start = time.perf_counter()
    threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.perf_counter() - start

    expected = num_threads * increments_per_thread
    actual = shared[0]
    lost_updates = expected - actual
    return {
        "expected": expected,
        "actual": actual,
        "lost_updates": lost_updates,
        "elapsed": elapsed,
        "correct": lost_updates == 0,
        "timeline": timeline,
    }


def run_unsafe_repeated(
    trials: int = 5,
    num_threads: int = 8,
    increments_per_thread: int = 1000,
    sleep: float = 0.0001,
) -> list[dict]:
    """Run run_unsafe several times to show the wrong answer is different every
    trial (non-determinism) -- unlike run_safe, which is exact every time.

    Timelines are dropped from each trial's result (not needed for the trials
    table and would otherwise multiply response size by `trials`).
    """
    results = []
    for _ in range(trials):
        result = run_unsafe(
            num_threads=num_threads, increments_per_thread=increments_per_thread, sleep=sleep
        )
        result = {k: v for k, v in result.items() if k != "timeline"}
        results.append(result)
    return results
