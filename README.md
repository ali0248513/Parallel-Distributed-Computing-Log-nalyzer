# PDC Log Analyzer — Producer–Consumer Log Analyzer

A web-based dashboard for CS-426L (Parallel & Distributed Computing, Air University)
that turns synthetic web-server log files into status-code and per-IP request
statistics, comparing a single-threaded baseline against a multithreaded
producer–consumer implementation.

## CLO-5 mapping

> "Apply distributed systems frameworks to handle data processing tasks."

- **Framework:** Python `threading` + a shared `queue.Queue` (producer–consumer
  pattern) + `threading.Lock` for shared-counter protection.
- **Data task:** parse Common Log Format (CLF) web-server logs into status-code
  counts and per-IP request counts.
- **Correctness criterion:** the parallel result must be provably identical to the
  serial baseline on the same input. Every `AnalysisResult` carries a
  `fingerprint()` — a stable hash of its full counts — so the grader can diff a
  serial run against a parallel run on the same seeded data and confirm they match.
- **Performance criterion:** every run records wall-clock `elapsed` time and
  throughput (lines/sec), to be compared across modes in later weeks.

## Project structure

```
pdc-log-analyzer/
  app.py                  # Flask routes + SSE only, no analysis logic here
  bench.py                 # benchmark matrix runner: serial + parallel(c=1,2,4,8), CSVs + plots
  cli.py                  # headless CLI -- mirrors every web operation
  core/
    generator.py          # synthetic log file generator (seeded, reproducible)
    serial_analyzer.py     # single-threaded baseline analyzer + shared parse_line()
    parallel_analyzer.py   # producer-consumer pipeline (threads + bounded queue)
    compare.py             # serial-vs-parallel correctness check
    race_demo.py           # race-condition demo: run_unsafe vs run_safe
    stats.py               # AnalysisResult, SharedCounter, thread-safe LiveStats
  data/logs/               # generated .log files (gitignored, .gitkeep only)
  docs/
    REPORT_NOTES.md         # architecture + benchmark results + GIL argument (raw notes, not the report)
    DEMO_SCRIPT.md           # minute-by-minute live demo walkthrough (<=15 min) + cli.py fallback
  static/{css,js}/         # dashboard frontend (vanilla JS + Chart.js + plain canvas)
  templates/index.html     # single-page dashboard
  results/                 # timing-run CSVs, benchmark CSVs/plots, malformed_sample.txt
```

## Producer–consumer architecture

```
                         round-robin split
  data/logs/*.log  ───────────────────────────┐
                                               │
                              ┌────────────────┴────────────────┐
                              ▼                                 ▼
                        ┌───────────┐                     ┌───────────┐
                        │ Producer  │   ...                │ Producer  │   (1-4 threads)
                        │  thread 0 │                      │  thread N │
                        └─────┬─────┘                      └─────┬─────┘
                              │  put(batch of `batch_size` lines)  │
                              │     -- batched to amortise the     │
                              │        queue's internal lock       │
                              ▼                                    ▼
                        ┌─────────────────────────────────────────────┐
                        │        queue.Queue(maxsize=queue_size)       │
                        │   BOUNDED -- put() blocks when full, giving  │
                        │   backpressure instead of unbounded memory   │
                        └───────┬───────────────────┬──────────────┬──┘
                      get()     │          get()     │        get() │
                                ▼                     ▼              ▼
                        ┌───────────┐         ┌───────────┐   ┌───────────┐
                        │ Consumer  │   ...    │ Consumer  │    │ Consumer  │  (1-8 threads)
                        │  thread 0 │          │  thread k │    │  thread N │
                        │ local     │          │ local     │    │ local     │
                        │ Counters  │          │ Counters  │    │ Counters  │
                        └─────┬─────┘          └─────┬─────┘   └─────┬─────┘
                              │                       │               │
                              │   SharedCounter.increment(n)           │
                              │   -- the ONE lock-protected write in   │
                              │      the hot path (progress tracking)  │
                              │                       │               │
                              └──────────┬────────────┴───────┬───────┘
                                         ▼                    ▼
                              one None sentinel per consumer thread
                              (shutdown signal, exactly N of them)
                                         │
                                         ▼
                              ┌───────────────────────┐
                              │   MERGE (main thread)  │
                              │  sum all local Counters │
                              │  -- only place counts   │
                              │     are combined         │
                              └───────────┬────────────┘
                                          ▼
                                 AnalysisResult(mode="parallel")
                                          │
                                          ▼
                         compare_results(serial, parallel) -> verdict
```

Threads only, no multiprocessing: every thread shares one GIL, so the pipeline's
speedup comes from overlapping producers' file I/O with consumers' regex parsing,
not from true parallel bytecode execution — worth stating explicitly for the viva.

## Setup & run

```bash
cd pdc-log-analyzer
python -m venv venv
venv\Scripts\activate        # Windows
pip install -r requirements.txt
python app.py
```

Then open http://127.0.0.1:5000 in a browser.

### Headless CLI (no browser needed)

Every operation the dashboard offers is also available from `cli.py`, so a
grader can run the whole pipeline from a script:

```bash
python cli.py generate --files 4 --lines 50000 --seed 42
python cli.py serial   --dir data/logs
python cli.py parallel --dir data/logs --producers 2 --consumers 4 --queue 1000
python cli.py compare  --dir data/logs --producers 2 --consumers 4 --queue 1000
python cli.py race     --threads 8 --increments 1000 [--safe]
```

### Benchmarking (`bench.py`)

Runs the full matrix -- serial baseline, then parallel at consumers = 1, 2,
4, 8 (producers fixed) -- repeated `--runs` times each on the *same*
generated data, and asserts every single run's fingerprint matches the
serial baseline (fails loudly on any mismatch instead of silently
averaging a broken run in):

```bash
python bench.py --runs 3 --lines 50000 --files 4 --seed 42
```

Writes `results/benchmark_<timestamp>.csv` (one row per run) and
`results/benchmark_summary.csv` (mean/min/max/stdev per config), prints a
formatted table to stdout, and saves three plots to `results/`:
`speedup_vs_consumers.png`, `time_vs_consumers.png`, `throughput.png`.
The same matrix is also runnable from the dashboard's **"7. Benchmarks"**
section. See `docs/REPORT_NOTES.md` for the committed sample results and
why the measured speedup is what it is.

Run `python cli.py --help` or `python cli.py <command> --help` for the full
flag list. All flags, by command:

| Command    | Flag            | Default      | Meaning |
|------------|-----------------|--------------|---------|
| `generate` | `--out`         | `data/logs`  | Output directory |
|            | `--files`       | `4`          | Number of log files |
|            | `--lines`       | `30000`      | Lines per file |
|            | `--seed`        | *(random)*   | Seed for reproducible output |
| `serial`   | `--dir`         | `data/logs`  | Directory of `.log` files to analyze |
| `parallel` | `--dir`         | `data/logs`  | Directory of `.log` files to analyze |
|            | `--producers`   | `2`          | Producer threads (clamped to ≥1) |
|            | `--consumers`   | `4`          | Consumer threads (clamped to ≥1; warned if > CPU thread count) |
|            | `--queue`       | `1000`       | Bounded queue size (clamped to ≥1) |
| `compare`  | `--dir`         | `data/logs`  | Directory of `.log` files to analyze |
|            | `--producers`, `--consumers`, `--queue` | *(as above)* | Parallel-run parameters |
| `race`     | `--threads`     | `8`          | Worker threads incrementing the shared counter |
|            | `--increments`  | `1000`       | Increments per thread |
|            | `--safe`        | off          | Use the locked version instead of the unsafe one |

Every subcommand prints clean tables, never a raw Python traceback -- a
missing/empty log directory, an invalid parameter, or an unreadable file all
produce a one-line `error:`/`warning:` message on stderr and exit cleanly.

## Using the dashboard

1. **Generate Data** — choose file count, lines per file, and a seed (same seed =
   same data, needed to compare runs fairly), then click Generate.
2. **Run Analysis** — pick *Serial* or *Producer–Consumer*. In Producer–Consumer
   mode, three extra controls appear: **Producers** (1-4 threads), **Consumers**
   (1-8 threads) and **Queue size** (100-5000, the bounded queue capacity). Click
   Run. Only one analysis may run at a time -- starting a second one while the
   first is in flight is rejected with a clear message.
3. **Live Progress** — lines-processed counter, progress bar, and elapsed timer
   update live over Server-Sent Events. In Producer–Consumer mode two extra
   live charts appear: queue depth over time, and lines handled per consumer
   thread.
4. **Results** — status-code bar chart, top-10-IPs chart, a stats strip (total
   lines, malformed lines, elapsed time, throughput), and the result's
   fingerprint hash. If any lines were malformed, the first 50 raw lines are
   written to `results/malformed_sample.txt` for inspection.
5. **Correctness Check** — "Run Both & Compare" runs serial then
   producer–consumer on the same files and shows a verdict: identical output
   (green) or a mismatch with the exact diff (red), plus both run times and
   the speedup.
6. **Race Condition Demo** — set **Threads** (1-32) and **Increments / thread**
   (10-100000), then:
   - **Run Unsafe vs Safe** runs the same counter-increment workload once with
     no lock and once with a lock, showing both side by side (expected vs
     actual vs lost updates, ✓/✗ verdict), plus a thread-interleaving
     visualization of the unsafe run (one dot per read; red dots mark reads
     that collided and caused a lost update).
   - **Run 5 Trials Unsafe** repeats the unsafe run 5 times to show the wrong
     answer is different every time (non-determinism), while the safe version
     is always exact.

   Any invalid or out-of-range input (e.g. consumers > CPU thread count,
   queue size < 1) is clamped automatically and surfaced as an amber warning
   banner, not an error. Any server-side failure surfaces as a red error
   banner, never a blank page or raw traceback.
7. **Benchmarks** — set runs/lines/files/seed/producers/consumers and click
   **Run Benchmark Suite** to run the same matrix `bench.py` runs, in a
   background thread, with live SSE progress ("Running parallel (c=8) --
   3/3 (config 5/5)"). Results land in a table (config, mean time, speedup,
   fingerprint ✓/✗) and a live Chart.js speedup chart with the ideal-linear
   line overlaid, plus download links for the CSVs and PNGs in `results/`.

## Error handling

The following are handled explicitly, with a clear message and no traceback,
both in the CLI and as a toast/banner in the web UI:

- Missing or empty log directory.
- A file that isn't readable as text, or uses a different encoding (read with
  `errors="replace"` so invalid bytes never crash parsing).
- Malformed log lines -- counted (`malformed`) and the first 50 raw lines
  written to `results/malformed_sample.txt`.
- Invalid pipeline parameters (`consumers` > CPU thread count, `consumers=0`,
  `queue_size < 1`, etc.) -- validated and clamped to a safe value, with a
  warning.
- A log file deleted mid-run -- the producer thread reading it catches the
  error, logs it, and continues with its remaining files.
- Two analyses started at once -- the second request is rejected with a
  message naming the run already in progress.

## Project roadmap

- **Week 10:** synthetic log generator, serial baseline analyzer, Flask + SSE
  dashboard, status-code and top-IP charts, fingerprinting for correctness
  checks. ✅
- **Week 11:** producer–consumer analyzer — bounded `queue.Queue`, producer
  threads reading batched lines, consumer threads parsing into local
  `Counter`s, a `Lock`-protected `SharedCounter` for live progress, one
  shutdown sentinel per consumer, and a merge step; `/api/compare` for an
  explicit correctness verdict; live queue-depth and per-consumer charts on
  the dashboard. ✅
- **Week 12 (this delivery):** race-condition demo (`run_unsafe`/`run_safe`,
  differing only by one `with lock:`), thread-interleaving visualization,
  5-trial non-determinism table; `cli.py` headless interface mirroring every
  web operation; explicit error handling and validation throughout (missing/
  empty log dirs, unreadable files, malformed-line sampling, parameter
  clamping, mid-run file deletion, concurrent-run rejection), surfaced as
  toast banners in the web UI and clean stderr messages on the CLI. ✅
- **Week 13 (this delivery):** `bench.py` automated benchmark matrix (serial +
  parallel at consumers=1,2,4,8, repeated runs, fingerprint-checked), raw +
  summary CSVs, three matplotlib plots, a "7. Benchmarks" dashboard section
  with live progress and a Chart.js speedup chart, `docs/REPORT_NOTES.md` and
  `docs/DEMO_SCRIPT.md`. ✅
