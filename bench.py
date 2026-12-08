"""Automated benchmark runner: serial vs producer-consumer at several consumer
counts, each repeated multiple times, with a correctness check on every single
run and matplotlib plots of the results.

Standalone:
    python bench.py --runs 3 --lines 50000 --files 4 --seed 42

Also importable -- app.py's web "Benchmarks" section runs the same
`run_benchmark()` function in a background thread and streams its progress:
    from bench import run_benchmark
"""

from __future__ import annotations

import argparse
import csv
import statistics
import sys
import threading
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Callable, Optional

import matplotlib

matplotlib.use("Agg")  # headless: write PNGs, never try to open a window
import matplotlib.pyplot as plt

from core.generator import generate_logs
from core.parallel_analyzer import analyze_parallel, validate_params
from core.serial_analyzer import analyze_serial

RESULTS_DIR = Path("results")

# (config_label, run_index, runs_per_config, config_idx, total_configs)
ProgressCallback = Callable[[str, int, int, int, int], None]


class BenchmarkProgress:
    """Thread-safe progress tracker for the web dashboard's Benchmarks section,
    polled by its SSE stream -- the same pattern as core.stats.LiveStats, but
    for "which configuration/run is currently executing" rather than lines
    processed."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.config_label = ""
        self.run_index = 0
        self.runs_per_config = 0
        self.config_idx = 0
        self.total_configs = 0
        self.done = False
        self.error: Optional[str] = None

    def update(self, config_label: str, run_index: int, runs: int, config_idx: int, total_configs: int) -> None:
        with self._lock:
            self.config_label = config_label
            self.run_index = run_index
            self.runs_per_config = runs
            self.config_idx = config_idx
            self.total_configs = total_configs

    def mark_done(self, error: Optional[str] = None) -> None:
        with self._lock:
            self.done = True
            self.error = error

    def snapshot(self) -> dict:
        with self._lock:
            completed = self.config_idx * self.runs_per_config + self.run_index
            total = self.total_configs * self.runs_per_config
            return {
                "config_label": self.config_label,
                "run_index": self.run_index,
                "runs_per_config": self.runs_per_config,
                "config_idx": self.config_idx,
                "total_configs": self.total_configs,
                "progress": (completed / total) if total > 0 else 0.0,
                "done": self.done,
                "error": self.error,
            }


@dataclass
class RunRow:
    """One row of the raw benchmark CSV: a single analysis run."""

    config: str
    consumers: int
    producers: int
    run_index: int
    elapsed_sec: float
    lines: int
    throughput_lps: float
    fingerprint_match: bool
    speedup_vs_serial: float = 0.0  # filled in once the serial baseline mean is known


def _config_matrix(producers: int, consumers_list: list[int]) -> list[tuple[str, int, int]]:
    """(config_label, consumers, producers) for every row of the experiment matrix."""
    matrix = [("serial", 0, 0)]
    for c in consumers_list:
        matrix.append((f"parallel (c={c})", c, producers))
    return matrix


def run_benchmark(
    runs: int = 3,
    lines: int = 50_000,
    files: int = 4,
    seed: int = 42,
    producers: int = 2,
    consumers_list: Optional[list[int]] = None,
    out_dir: str | Path = "data/logs_bench",
    progress_cb: Optional[ProgressCallback] = None,
) -> dict:
    """Run the full serial-vs-parallel experiment matrix and write CSVs + plots.

    The input data is generated once, up front, with the given seed, and every
    configuration and every repeat analyzes that exact same set of files --
    any difference in elapsed time is therefore attributable to the pipeline,
    not to different input. Every run's fingerprint is checked against the
    first serial run's fingerprint; a mismatch is reported immediately and
    excluded from the summary statistics rather than silently averaged in.

    Returns a dict: raw_csv_path, summary_csv_path, plot_paths, raw_rows,
    summary_rows, any_mismatch, total_lines.
    """
    if consumers_list is None:
        consumers_list = [1, 2, 4, 8]

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)

    file_paths = generate_logs(out_dir, files, lines, seed=seed)
    total_lines = files * lines

    matrix = _config_matrix(producers, consumers_list)
    total_configs = len(matrix)

    raw_rows: list[RunRow] = []
    serial_fingerprint: Optional[str] = None
    any_mismatch = False

    for config_idx, (config_label, consumers, prods) in enumerate(matrix):
        for run_index in range(runs):
            if progress_cb is not None:
                progress_cb(config_label, run_index, runs, config_idx, total_configs)

            if config_label == "serial":
                result = analyze_serial(file_paths)
            else:
                p, c, q, _warnings = validate_params(prods, consumers, 1000)
                result = analyze_parallel(file_paths, num_producers=p, num_consumers=c, queue_size=q)

            fingerprint = result.fingerprint()
            if serial_fingerprint is None and config_label == "serial":
                serial_fingerprint = fingerprint  # first serial run defines the baseline

            match = fingerprint == serial_fingerprint
            if not match:
                any_mismatch = True
                print(
                    f"\n*** FINGERPRINT MISMATCH *** config={config_label} run={run_index}: "
                    f"expected {serial_fingerprint}, got {fingerprint} -- this run is EXCLUDED "
                    "from the summary statistics, not averaged in.\n",
                    file=sys.stderr,
                )

            throughput = result.total_lines / result.elapsed if result.elapsed > 0 else 0.0
            raw_rows.append(
                RunRow(
                    config=config_label,
                    consumers=consumers,
                    producers=prods,
                    run_index=run_index,
                    elapsed_sec=result.elapsed,
                    lines=result.total_lines,
                    throughput_lps=throughput,
                    fingerprint_match=match,
                )
            )

    # The serial mean (over fingerprint-matching runs only) is the speedup baseline.
    serial_matched = [r.elapsed_sec for r in raw_rows if r.config == "serial" and r.fingerprint_match]
    serial_mean = statistics.mean(serial_matched) if serial_matched else float("nan")
    for row in raw_rows:
        row.speedup_vs_serial = serial_mean / row.elapsed_sec if row.elapsed_sec > 0 else 0.0

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    raw_csv_path = RESULTS_DIR / f"benchmark_{timestamp}.csv"
    _write_raw_csv(raw_csv_path, raw_rows)

    summary_rows = _summarize(raw_rows)
    summary_csv_path = RESULTS_DIR / "benchmark_summary.csv"
    _write_summary_csv(summary_csv_path, summary_rows)

    plot_paths = _make_plots(summary_rows)

    return {
        "raw_csv_path": raw_csv_path,
        "summary_csv_path": summary_csv_path,
        "plot_paths": plot_paths,
        "raw_rows": raw_rows,
        "summary_rows": summary_rows,
        "any_mismatch": any_mismatch,
        "total_lines": total_lines,
    }


def _write_raw_csv(path: Path, rows: list[RunRow]) -> None:
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "config", "consumers", "producers", "run_index", "elapsed_sec",
                "lines", "throughput_lps", "fingerprint_match", "speedup_vs_serial",
            ]
        )
        for r in rows:
            writer.writerow(
                [
                    r.config, r.consumers, r.producers, r.run_index, f"{r.elapsed_sec:.6f}",
                    r.lines, f"{r.throughput_lps:.2f}", r.fingerprint_match, f"{r.speedup_vs_serial:.4f}",
                ]
            )


def _summarize(rows: list[RunRow]) -> list[dict]:
    """Mean/min/max/stdev per config, computed only from runs whose fingerprint
    matched the serial baseline -- a broken run is never averaged in."""
    by_config: dict[str, list[RunRow]] = {}
    order: list[str] = []
    for r in rows:
        by_config.setdefault(r.config, []).append(r)
        if r.config not in order:
            order.append(r.config)

    summary = []
    for config in order:
        config_rows = by_config[config]
        good = [r for r in config_rows if r.fingerprint_match]
        elapsed = [r.elapsed_sec for r in good]
        throughput = [r.throughput_lps for r in good]
        speedup = [r.speedup_vs_serial for r in good]
        summary.append(
            {
                "config": config,
                "consumers": config_rows[0].consumers,
                "producers": config_rows[0].producers,
                "runs": len(config_rows),
                "broken_runs": len(config_rows) - len(good),
                "mean_elapsed": statistics.mean(elapsed) if elapsed else float("nan"),
                "min_elapsed": min(elapsed) if elapsed else float("nan"),
                "max_elapsed": max(elapsed) if elapsed else float("nan"),
                "stdev_elapsed": statistics.stdev(elapsed) if len(elapsed) > 1 else 0.0,
                "mean_throughput": statistics.mean(throughput) if throughput else float("nan"),
                "mean_speedup": statistics.mean(speedup) if speedup else float("nan"),
                "stdev_speedup": statistics.stdev(speedup) if len(speedup) > 1 else 0.0,
            }
        )
    return summary


def _write_summary_csv(path: Path, summary: list[dict]) -> None:
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "config", "consumers", "producers", "runs", "broken_runs", "mean_elapsed",
                "min_elapsed", "max_elapsed", "stdev_elapsed", "mean_throughput",
                "mean_speedup", "stdev_speedup",
            ]
        )
        for s in summary:
            writer.writerow(
                [
                    s["config"], s["consumers"], s["producers"], s["runs"], s["broken_runs"],
                    f"{s['mean_elapsed']:.6f}", f"{s['min_elapsed']:.6f}", f"{s['max_elapsed']:.6f}",
                    f"{s['stdev_elapsed']:.6f}", f"{s['mean_throughput']:.2f}",
                    f"{s['mean_speedup']:.4f}", f"{s['stdev_speedup']:.4f}",
                ]
            )


def _make_plots(summary: list[dict]) -> dict[str, Path]:
    """Save the three required plots to results/. Returns their paths."""
    parallel_summary = [s for s in summary if s["config"] != "serial"]
    consumers = [s["consumers"] for s in parallel_summary]
    speedups = [s["mean_speedup"] for s in parallel_summary]
    speedup_err = [s["stdev_speedup"] for s in parallel_summary]
    labels = [s["config"] for s in summary]
    paths: dict[str, Path] = {}

    # --- speedup_vs_consumers.png ---
    fig, ax = plt.subplots(figsize=(8, 5.5))
    if consumers:
        ax.errorbar(
            consumers, speedups, yerr=speedup_err, marker="o", capsize=5,
            color="#3fb950", linewidth=2, markersize=8, label="Measured speedup",
        )
        ideal_x = sorted(set([1] + consumers))
        ax.plot(ideal_x, ideal_x, linestyle="--", color="#8b949e", linewidth=1.5, label="Ideal linear speedup")
        ax.set_xticks(consumers)
    ax.axhline(1.0, color="#f85149", linestyle=":", linewidth=1, label="Serial baseline (1.0x)")
    ax.set_xlabel("Consumer threads")
    ax.set_ylabel("Speedup vs serial (x)")
    ax.set_title("Producer-Consumer Speedup vs Consumer Count")
    ax.legend()
    ax.grid(True, alpha=0.3)
    fig.tight_layout()
    p = RESULTS_DIR / "speedup_vs_consumers.png"
    fig.savefig(p, dpi=150)
    plt.close(fig)
    paths["speedup_vs_consumers"] = p

    # --- time_vs_consumers.png ---
    means = [s["mean_elapsed"] for s in summary]
    errs = [s["stdev_elapsed"] for s in summary]
    fig, ax = plt.subplots(figsize=(8, 5.5))
    x = list(range(len(labels)))
    ax.bar(x, means, yerr=errs, capsize=5, color="#58a6ff")
    ax.set_xticks(x)
    ax.set_xticklabels(labels, rotation=20, ha="right")
    ax.set_ylabel("Mean elapsed time (s)")
    ax.set_title("Mean Analysis Time per Configuration")
    ax.grid(True, axis="y", alpha=0.3)
    fig.tight_layout()
    p = RESULTS_DIR / "time_vs_consumers.png"
    fig.savefig(p, dpi=150)
    plt.close(fig)
    paths["time_vs_consumers"] = p

    # --- throughput.png ---
    throughputs = [s["mean_throughput"] for s in summary]
    fig, ax = plt.subplots(figsize=(8, 5.5))
    ax.bar(x, throughputs, color="#d29922")
    ax.set_xticks(x)
    ax.set_xticklabels(labels, rotation=20, ha="right")
    ax.set_ylabel("Throughput (lines/sec)")
    ax.set_title("Throughput per Configuration")
    ax.grid(True, axis="y", alpha=0.3)
    fig.tight_layout()
    p = RESULTS_DIR / "throughput.png"
    fig.savefig(p, dpi=150)
    plt.close(fig)
    paths["throughput"] = p

    return paths


def _print_table(summary: list[dict]) -> None:
    headers = ["config", "runs", "mean(s)", "min(s)", "max(s)", "stdev(s)", "speedup", "throughput(l/s)"]
    rows = [
        [
            s["config"], str(s["runs"]), f"{s['mean_elapsed']:.3f}", f"{s['min_elapsed']:.3f}",
            f"{s['max_elapsed']:.3f}", f"{s['stdev_elapsed']:.3f}", f"{s['mean_speedup']:.2f}x",
            f"{s['mean_throughput']:,.0f}",
        ]
        for s in summary
    ]
    widths = [max(len(h), *(len(r[i]) for r in rows)) if rows else len(h) for i, h in enumerate(headers)]

    def fmt(cells: list[str]) -> str:
        return "  ".join(c.ljust(w) for c, w in zip(cells, widths))

    print(fmt(headers))
    print(fmt(["-" * w for w in widths]))
    for r in rows:
        print(fmt(r))


def _main() -> int:
    parser = argparse.ArgumentParser(
        description="Run the serial-vs-producer-consumer benchmark matrix, check "
        "correctness on every run, and write CSVs + plots to results/."
    )
    parser.add_argument("--runs", type=int, default=3, help="Repeats per configuration (default: 3)")
    parser.add_argument("--lines", type=int, default=50_000, help="Lines per log file (default: 50000)")
    parser.add_argument("--files", type=int, default=4, help="Number of log files (default: 4)")
    parser.add_argument("--seed", type=int, default=42, help="Seed for reproducible input data (default: 42)")
    parser.add_argument("--producers", type=int, default=2, help="Producer threads for every parallel config (default: 2)")
    parser.add_argument("--consumers", default="1,2,4,8", help="Comma-separated consumer counts to test (default: 1,2,4,8)")
    parser.add_argument("--out", default="data/logs_bench", help="Directory to generate benchmark data into")
    args = parser.parse_args()

    consumers_list = [int(c) for c in args.consumers.split(",") if c.strip()]

    def _progress(config_label: str, run_index: int, runs: int, config_idx: int, total_configs: int) -> None:
        print(f"[{config_idx + 1}/{total_configs}] {config_label} -- run {run_index + 1}/{runs}...")

    result = run_benchmark(
        runs=args.runs, lines=args.lines, files=args.files, seed=args.seed,
        producers=args.producers, consumers_list=consumers_list, out_dir=args.out,
        progress_cb=_progress,
    )

    print()
    _print_table(result["summary_rows"])
    print()
    print(f"Raw results : {result['raw_csv_path']}")
    print(f"Summary CSV : {result['summary_csv_path']}")
    for name, path in result["plot_paths"].items():
        print(f"Plot ({name}): {path}")

    if result["any_mismatch"]:
        print("\n*** at least one run's fingerprint did NOT match the serial baseline -- see above ***", file=sys.stderr)
        return 1
    print("\nAll fingerprints matched the serial baseline.")
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())
