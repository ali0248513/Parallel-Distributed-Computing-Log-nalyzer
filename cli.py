#!/usr/bin/env python
"""Headless command-line interface for the PDC Log Analyzer.

Mirrors every operation the web dashboard offers, for running without a
browser (e.g. by a grader's script):

    python cli.py generate --files 4 --lines 50000 --seed 42
    python cli.py serial   --dir data/logs
    python cli.py parallel --dir data/logs --producers 2 --consumers 4 --queue 1000
    python cli.py compare  --dir data/logs --consumers 4
    python cli.py race     --threads 8 --increments 1000 [--safe]

Every subcommand prints clean tables to stdout and never lets an exception
escape as a raw traceback -- see `main()`.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from core.compare import compare_results
from core.generator import generate_logs
from core.parallel_analyzer import analyze_parallel, validate_params
from core.race_demo import run_safe, run_unsafe, validate_race_params
from core.serial_analyzer import analyze_serial
from core.stats import AnalysisResult, write_malformed_sample


def _fmt_bytes(n: int) -> str:
    if n < 1024:
        return f"{n} B"
    if n < 1024 * 1024:
        return f"{n / 1024:.1f} KB"
    return f"{n / (1024 * 1024):.1f} MB"


def _print_table(headers: list[str], rows: list[list[str]]) -> None:
    widths = [
        max(len(str(h)), *(len(str(r[i])) for r in rows)) if rows else len(str(h))
        for i, h in enumerate(headers)
    ]

    def fmt_row(cells: list[str]) -> str:
        return "  ".join(str(c).ljust(w) for c, w in zip(cells, widths))

    print(fmt_row(headers))
    print(fmt_row(["-" * w for w in widths]))
    for row in rows:
        print(fmt_row(row))


def _load_files(dir_path: str) -> list[Path]:
    """Resolve a log directory to its .log files, or exit with a clear
    message (never a traceback) if it's missing or empty."""
    directory = Path(dir_path)
    if not directory.exists() or not directory.is_dir():
        print(f"error: log directory not found: {directory}", file=sys.stderr)
        raise SystemExit(1)
    files = sorted(directory.glob("*.log"))
    if not files:
        print(f"error: no .log files found in {directory}", file=sys.stderr)
        raise SystemExit(1)
    return files


def _print_warnings(warnings: list[str]) -> None:
    for w in warnings:
        print(f"warning: {w}", file=sys.stderr)


def _print_result(label: str, result: AnalysisResult) -> None:
    print(f"=== {label} ===")
    print(f"total_lines : {result.total_lines:,}")
    print(f"malformed   : {result.malformed:,}")
    print(f"elapsed     : {result.elapsed:.3f}s")
    throughput = result.total_lines / result.elapsed if result.elapsed > 0 else 0.0
    print(f"throughput  : {throughput:,.0f} lines/sec")
    print(f"fingerprint : {result.fingerprint()}")

    sample_path = write_malformed_sample(result)
    if sample_path is not None:
        print(f"malformed sample written to: {sample_path}")

    print()
    print("Status codes:")
    _print_table(["Code", "Count"], [[str(k), f"{v:,}"] for k, v in sorted(result.status_counts.items())])
    print()
    print("Top 10 IPs:")
    _print_table(["IP", "Requests"], [[ip, f"{c:,}"] for ip, c in result.top_ips(10)])


def cmd_generate(args: argparse.Namespace) -> None:
    if args.files < 1 or args.lines < 1:
        print("error: --files and --lines must each be at least 1", file=sys.stderr)
        raise SystemExit(1)
    paths = generate_logs(args.out, args.files, args.lines, seed=args.seed)
    print(f"Generated {len(paths)} files, {args.files * args.lines:,} total lines, in {args.out}")
    _print_table(
        ["File", "Size", "Lines"],
        [[p.name, _fmt_bytes(p.stat().st_size), f"{args.lines:,}"] for p in paths],
    )


def cmd_serial(args: argparse.Namespace) -> None:
    files = _load_files(args.dir)
    result = analyze_serial(files)
    _print_result("SERIAL", result)


def cmd_parallel(args: argparse.Namespace) -> None:
    files = _load_files(args.dir)
    producers, consumers, queue_size, warnings = validate_params(args.producers, args.consumers, args.queue)
    _print_warnings(warnings)
    result = analyze_parallel(files, num_producers=producers, num_consumers=consumers, queue_size=queue_size)
    _print_result("PARALLEL", result)


def cmd_compare(args: argparse.Namespace) -> None:
    files = _load_files(args.dir)
    producers, consumers, queue_size, warnings = validate_params(args.producers, args.consumers, args.queue)
    _print_warnings(warnings)

    serial = analyze_serial(files)
    parallel = analyze_parallel(files, num_producers=producers, num_consumers=consumers, queue_size=queue_size)
    cmp = compare_results(serial, parallel)

    print("=== CORRECTNESS CHECK ===")
    print(f"verdict              : {'MATCH' if cmp['match'] else 'MISMATCH'}")
    print(f"fingerprint (serial)  : {cmp['fingerprint_serial']}")
    print(f"fingerprint (parallel): {cmp['fingerprint_parallel']}")
    print(f"total_lines_match     : {cmp['total_lines_match']}")
    print(f"malformed_match       : {cmp['malformed_match']}")
    print(f"ip_diff_count         : {cmp['ip_diff_count']}")
    if cmp["status_diff"]:
        print("status_diff:")
        _print_table(
            ["Code", "Serial", "Parallel"],
            [[str(code), str(d["serial"]), str(d["parallel"])] for code, d in cmp["status_diff"].items()],
        )
    print(f"serial_elapsed        : {cmp['serial_elapsed']:.3f}s")
    print(f"parallel_elapsed      : {cmp['parallel_elapsed']:.3f}s")
    print(f"speedup               : {cmp['speedup']:.2f}x")


def cmd_race(args: argparse.Namespace) -> None:
    threads, increments, warnings = validate_race_params(args.threads, args.increments)
    _print_warnings(warnings)

    fn = run_safe if args.safe else run_unsafe
    label = "SAFE (locked)" if args.safe else "UNSAFE (no lock)"
    result = fn(num_threads=threads, increments_per_thread=increments)

    print(f"=== RACE DEMO: {label} ===")
    print(f"expected     : {result['expected']:,}")
    print(f"actual       : {result['actual']:,}")
    print(f"lost_updates : {result['lost_updates']:,}")
    print(f"elapsed      : {result['elapsed']:.3f}s")
    print(f"verdict      : {'CORRECT' if result['correct'] else 'WRONG'}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="cli.py",
        description=(
            "PDC Log Analyzer command-line interface. Generate synthetic logs, run "
            "the serial or producer-consumer analyzer, verify they agree, or run the "
            "race-condition demo -- headless, no browser needed."
        ),
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_gen = sub.add_parser("generate", help="Generate synthetic CLF log files")
    p_gen.add_argument("--out", default="data/logs", help="Output directory (default: data/logs)")
    p_gen.add_argument("--files", type=int, default=4, help="Number of log files (default: 4)")
    p_gen.add_argument("--lines", type=int, default=30000, help="Lines per file (default: 30000)")
    p_gen.add_argument("--seed", type=int, default=None, help="Random seed for reproducible output")
    p_gen.set_defaults(func=cmd_generate)

    p_serial = sub.add_parser("serial", help="Run the single-threaded baseline analyzer")
    p_serial.add_argument("--dir", default="data/logs", help="Directory of .log files (default: data/logs)")
    p_serial.set_defaults(func=cmd_serial)

    p_par = sub.add_parser("parallel", help="Run the producer-consumer analyzer")
    p_par.add_argument("--dir", default="data/logs", help="Directory of .log files (default: data/logs)")
    p_par.add_argument("--producers", type=int, default=2, help="Number of producer threads (default: 2)")
    p_par.add_argument("--consumers", type=int, default=4, help="Number of consumer threads (default: 4)")
    p_par.add_argument("--queue", type=int, default=1000, help="Bounded queue size (default: 1000)")
    p_par.set_defaults(func=cmd_parallel)

    p_cmp = sub.add_parser(
        "compare", help="Run serial and parallel on the same files and verify they produce identical output"
    )
    p_cmp.add_argument("--dir", default="data/logs", help="Directory of .log files (default: data/logs)")
    p_cmp.add_argument("--producers", type=int, default=2, help="Number of producer threads (default: 2)")
    p_cmp.add_argument("--consumers", type=int, default=4, help="Number of consumer threads (default: 4)")
    p_cmp.add_argument("--queue", type=int, default=1000, help="Bounded queue size (default: 1000)")
    p_cmp.set_defaults(func=cmd_compare)

    p_race = sub.add_parser("race", help="Run the race-condition demo (lost-update bug, with or without a lock)")
    p_race.add_argument("--threads", type=int, default=8, help="Number of worker threads (default: 8)")
    p_race.add_argument("--increments", type=int, default=1000, help="Increments per thread (default: 1000)")
    p_race.add_argument(
        "--safe", action="store_true", help="Use the locked (safe) version instead of the unsafe one"
    )
    p_race.set_defaults(func=cmd_race)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        args.func(args)
    except SystemExit:
        raise
    except Exception as exc:  # noqa: BLE001 - CLI boundary: never show a raw traceback
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
