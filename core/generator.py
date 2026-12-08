"""Synthetic web-server log generator.

Produces files in Common Log Format (CLF), e.g.:
    192.168.14.7 - - [12/Nov/2026:08:14:22 +0500] "GET /products/42 HTTP/1.1" 200 5123

Generation is seeded so that a serial run and a parallel run performed later on
files produced with the SAME seed operate on identical data -- this is required
to prove the two analyses produce identical results (see core/stats.py).
"""

from __future__ import annotations

import argparse
import random
from datetime import datetime, timedelta
from pathlib import Path

# Paths a typical small e-commerce / content site would serve.
_PATHS: list[str] = [
    "/",
    "/index.html",
    "/products",
    "/products/{}".format,
    "/cart",
    "/checkout",
    "/login",
    "/logout",
    "/api/users",
    "/api/orders",
    "/api/orders/{}".format,
    "/static/css/style.css",
    "/static/js/app.js",
    "/images/logo.png",
    "/about",
    "/contact",
    "/search",
]

_METHODS: list[str] = ["GET", "GET", "GET", "GET", "POST", "POST", "PUT"]

# Status codes with realistic weights: mostly 200s, a handful of redirects,
# a meaningful slice of 404s, and some server errors.
_STATUS_WEIGHTS: list[tuple[int, float]] = [
    (200, 0.70),
    (301, 0.04),
    (302, 0.04),
    (404, 0.15),
    (500, 0.07),
]

_MONTHS = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun",
    "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
]


def _weighted_hot_ips(rng: random.Random, pool_size: int = 200, hot_count: int = 8) -> list[str]:
    """Build a fresh IP pool for this generation run and a weighted sampling list.

    A few "hot" IPs are included many extra times so they dominate the
    top-10-by-requests ranking, mirroring real traffic patterns.
    """
    pool = [
        f"10.{rng.randint(0, 255)}.{rng.randint(0, 255)}.{rng.randint(1, 254)}"
        for _ in range(pool_size)
    ]
    hot = rng.sample(pool, hot_count)
    # Weighted list: hot IPs appear ~15x as often as a normal pool entry.
    weighted = list(pool) + hot * 15
    return weighted


def _random_status(rng: random.Random) -> int:
    codes, weights = zip(*_STATUS_WEIGHTS)
    return rng.choices(codes, weights=weights, k=1)[0]


def _random_path(rng: random.Random) -> str:
    choice = rng.choice(_PATHS)
    if callable(choice):
        return choice(rng.randint(1, 9999))
    return choice


def _format_timestamp(base: datetime, offset_seconds: int) -> str:
    ts = base + timedelta(seconds=offset_seconds)
    return (
        f"{ts.day:02d}/{_MONTHS[ts.month - 1]}/{ts.year}:"
        f"{ts.hour:02d}:{ts.minute:02d}:{ts.second:02d} +0500"
    )


def _generate_line(rng: random.Random, weighted_ips: list[str], base_time: datetime, offset: int) -> str:
    ip = rng.choice(weighted_ips)
    timestamp = _format_timestamp(base_time, offset)
    method = rng.choice(_METHODS)
    path = _random_path(rng)
    status = _random_status(rng)
    size = rng.randint(200, 50_000)
    return f'{ip} - - [{timestamp}] "{method} {path} HTTP/1.1" {status} {size}\n'


def generate_logs(
    out_dir: str | Path,
    num_files: int,
    lines_per_file: int,
    seed: int | None = None,
) -> list[Path]:
    """Generate `num_files` CLF log files of `lines_per_file` lines each into `out_dir`.

    Returns the list of file paths written, in generation order. Passing the
    same `seed` always reproduces byte-identical output, which lets the serial
    and parallel analyzers be compared on exactly the same data.
    """
    out_path = Path(out_dir)
    out_path.mkdir(parents=True, exist_ok=True)

    rng = random.Random(seed)
    weighted_ips = _weighted_hot_ips(rng)
    base_time = datetime(2026, 11, 12, 8, 0, 0)

    written: list[Path] = []
    offset = 0
    for file_idx in range(num_files):
        file_path = out_path / f"access_{file_idx:03d}.log"
        # Buffered writer: build lines in a list and write once per file for speed
        # at 100k+ line scale, rather than many small write() calls.
        lines = [
            _generate_line(rng, weighted_ips, base_time, offset + i)
            for i in range(lines_per_file)
        ]
        with open(file_path, "w", encoding="utf-8", buffering=1024 * 1024) as f:
            f.writelines(lines)
        offset += lines_per_file
        written.append(file_path)

    return written


def _main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic CLF log files.")
    parser.add_argument("--out", default="data/logs", help="Output directory")
    parser.add_argument("--files", type=int, default=4, help="Number of log files")
    parser.add_argument("--lines", type=int, default=50_000, help="Lines per file")
    parser.add_argument("--seed", type=int, default=None, help="Random seed for reproducibility")
    args = parser.parse_args()

    paths = generate_logs(args.out, args.files, args.lines, seed=args.seed)
    total = args.files * args.lines
    print(f"Generated {len(paths)} files, {total} total lines, in {args.out}")
    for p in paths:
        print(f"  {p} ({p.stat().st_size:,} bytes)")


if __name__ == "__main__":
    _main()
