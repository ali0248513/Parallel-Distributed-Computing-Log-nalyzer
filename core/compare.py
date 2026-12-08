"""Correctness check: prove a parallel run produced the same result as serial.

This is the graded correctness criterion for CLO-5 -- the comparison must be
explicit and honest. Every field that could differ is checked and reported
individually; nothing is inferred from the fingerprint alone, even though the
fingerprint already encodes all of it, so that a mismatch always shows exactly
what differs rather than just "not equal".
"""

from __future__ import annotations

from core.stats import AnalysisResult


def compare_results(serial: AnalysisResult, parallel: AnalysisResult) -> dict:
    """Compare a serial AnalysisResult against a parallel one.

    Returns a dict with an explicit `match` verdict plus every underlying
    check (status-code diffs, how many IPs disagree, whether total line
    counts agree) and the speedup, so a mismatch is always explained rather
    than just flagged.
    """
    fingerprint_serial = serial.fingerprint()
    fingerprint_parallel = parallel.fingerprint()

    status_diff: dict[int, dict[str, int]] = {}
    all_codes = set(serial.status_counts) | set(parallel.status_counts)
    for code in sorted(all_codes):
        s_count = serial.status_counts.get(code, 0)
        p_count = parallel.status_counts.get(code, 0)
        if s_count != p_count:
            status_diff[code] = {"serial": s_count, "parallel": p_count}

    ip_diff_count = 0
    all_ips = set(serial.ip_counts) | set(parallel.ip_counts)
    for ip in all_ips:
        if serial.ip_counts.get(ip, 0) != parallel.ip_counts.get(ip, 0):
            ip_diff_count += 1

    total_lines_match = serial.total_lines == parallel.total_lines
    malformed_match = serial.malformed == parallel.malformed

    match = (
        fingerprint_serial == fingerprint_parallel
        and not status_diff
        and ip_diff_count == 0
        and total_lines_match
        and malformed_match
    )

    speedup = (
        serial.elapsed / parallel.elapsed if parallel.elapsed > 0 else float("inf")
    )

    return {
        "match": match,
        "fingerprint_serial": fingerprint_serial,
        "fingerprint_parallel": fingerprint_parallel,
        "status_diff": status_diff,
        "ip_diff_count": ip_diff_count,
        "total_lines_match": total_lines_match,
        "malformed_match": malformed_match,
        "serial_elapsed": serial.elapsed,
        "parallel_elapsed": parallel.elapsed,
        "speedup": speedup,
    }
