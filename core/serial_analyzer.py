"""Single-threaded baseline log analyzer.

Reads every file line by line in one thread, with no queue and no locking --
this is the correctness and performance reference that the (future)
producer-consumer version must match exactly.
"""

from __future__ import annotations

import logging
import re
import time
from collections import Counter
from pathlib import Path
from typing import Callable, Optional

from core.stats import AnalysisResult, LiveStats

logger = logging.getLogger(__name__)

MALFORMED_SAMPLE_CAP = 50

# Matches a Common Log Format line, e.g.:
#   192.168.14.7 - - [12/Nov/2026:08:14:22 +0500] "GET /products/42 HTTP/1.1" 200 5123
_LOG_LINE_RE = re.compile(
    r'^(?P<ip>\S+) \S+ \S+ \[(?P<timestamp>[^\]]+)\] '
    r'"(?P<method>\S+) (?P<path>\S+) (?P<protocol>\S+)" '
    r'(?P<status>\d{3}) (?P<size>\S+)$'
)

ProgressCallback = Callable[[int], None]


def parse_line(line: str) -> Optional[tuple[int, str]]:
    """Parse one CLF log line into (status_code, ip), or None if malformed.

    Shared with core/parallel_analyzer.py so that serial and parallel runs use
    byte-identical parsing -- that is what makes their fingerprints comparable.
    """
    match = _LOG_LINE_RE.match(line)
    if match is None:
        return None
    return int(match.group("status")), match.group("ip")


def analyze_serial(
    file_paths: list[str | Path],
    progress_cb: Optional[ProgressCallback] = None,
    live_stats: Optional[LiveStats] = None,
) -> AnalysisResult:
    """Analyze all given log files sequentially in the current thread.

    `progress_cb`, if given, is called with the number of lines processed so
    far (cumulative) after each file. `live_stats`, if given, additionally
    receives per-line progress updates for the SSE stream.

    Malformed lines are counted in `malformed` rather than raising, since a
    few corrupt lines are expected in real server logs and must not crash
    the analysis.
    """
    start = time.perf_counter()

    status_counts: Counter[int] = Counter()
    ip_counts: Counter[str] = Counter()
    total_lines = 0
    malformed = 0
    malformed_samples: list[str] = []
    last_reported = 0  # lines already pushed to live_stats, for batching updates

    for path in file_paths:
        try:
            f = open(path, "r", encoding="utf-8", errors="replace")
        except OSError as exc:
            # File missing/unreadable (e.g. deleted mid-run, permissions) --
            # skip it and keep going rather than crashing the whole analysis.
            logger.warning("skipping unreadable file %s: %s", path, exc)
            continue

        with f:
            for line in f:
                line = line.rstrip("\n")
                if not line:
                    continue
                total_lines += 1
                parsed = parse_line(line)
                if parsed is None:
                    malformed += 1
                    if len(malformed_samples) < MALFORMED_SAMPLE_CAP:
                        malformed_samples.append(line)
                    continue
                status, ip = parsed
                status_counts[status] += 1
                ip_counts[ip] += 1

                if live_stats is not None and total_lines - last_reported >= 200:
                    live_stats.add_lines(total_lines - last_reported, worker="serial")
                    last_reported = total_lines

        if live_stats is not None and total_lines > last_reported:
            live_stats.add_lines(total_lines - last_reported, worker="serial")
            last_reported = total_lines
        if progress_cb is not None:
            progress_cb(total_lines)

    elapsed = time.perf_counter() - start

    return AnalysisResult(
        status_counts=dict(status_counts),
        ip_counts=ip_counts,
        total_lines=total_lines,
        malformed=malformed,
        elapsed=elapsed,
        mode="serial",
        malformed_samples=malformed_samples,
    )
