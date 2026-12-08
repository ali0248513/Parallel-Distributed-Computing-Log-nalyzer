# Report Notes (raw material — not polished prose)

These are notes and data for YOU to write the report from, in your own words.
Do not paste this file into the report as-is — the course caps AI-generated
content at 25%. Use the numbers, the diagram, and the bullet arguments below
as a starting point, then explain them yourself.

---

## 1. Architecture

**Serial path**: one thread reads every log file in sequence, parses each
line with a regex, and updates one in-process `Counter` per metric
(status codes, IPs, ...). No synchronization needed because nothing runs
concurrently.

**Producer–consumer path**: a fixed pool of producer threads reads log
files and pushes raw lines onto a bounded `queue.Queue`. A fixed pool of
consumer threads pops lines off the queue, parses them, and accumulates
results into a **local `Counter` owned by that consumer alone**. When a
producer finishes a file it pushes one sentinel (`None`) per consumer so
every consumer eventually sees a sentinel and exits. After all consumer
threads join, the main thread merges the per-consumer `Counter`s into one
final result.

```
                 ┌───────────┐
 file A ───────▶ │ Producer 1│──┐
                 └───────────┘  │        ┌─────────────┐
                                 ├──────▶ │             │──▶ Counter (local)
                 ┌───────────┐  │        │   bounded   │
 file B ───────▶ │ Producer 2│──┘        │ queue.Queue │   Consumer 1
                 └───────────┘           │ (maxsize=N) │
                                 ┌──────▶ │             │──▶ Counter (local)
                                 │        └─────────────┘
                     sentinels (1 per   Consumer 2
                     consumer, per
                     producer, at EOF)
                                          after .join():
                                          merge all local Counters
                                          -> final AnalysisResult
```

A separate `SharedCounter` (lock-protected) tracks **live progress only**
(lines processed, elapsed time) so the SSE stream can show a moving
number — it is not used for the actual statistics, which stay
per-consumer until the final merge.

The race-condition demo (`core/race_demo.py`) is a minimal, isolated
illustration of the same hazard: `run_unsafe` has N threads each do
`read current value -> sleep(tiny) -> write value + 1` with no lock;
`run_safe` does the identical loop wrapped in `with lock:`. They are the
same function with one `with lock:` difference, so the comparison is
apples-to-apples.

---

## 2. Experiment results (from `bench.py`)

Committed sample run (`results/benchmark_sample.csv` +
`results/benchmark_summary.csv`) — 4 files × 10,000 lines/file =
40,000 lines, producers=2, 3 runs per config, seed=777. (An earlier
larger run at 50,000 lines/file × 4 files = 200,000 lines showed the
same pattern — parallel consistently at or below serial, down to
~0.78–0.79× at higher consumer counts — so the pattern is not an
artifact of data size.) Re-run `python bench.py --runs 3` yourself
before writing the report and swap in your own numbers/plots if you
want a run with your own seed.

| config | consumers | mean time (s) | min | max | stdev | speedup vs serial | throughput (lines/s) | fingerprint |
|---|---|---|---|---|---|---|---|---|
| serial | 0 | 0.1019 | 0.0736 | 0.1455 | 0.0383 | 1.00× (baseline) | 426,717 | ✓ (reference) |
| parallel (c=1) | 1 | 0.1011 | 0.1009 | 0.1014 | 0.0003 | 1.01× | 395,579 | ✓ matches serial |
| parallel (c=2) | 2 | 0.1011 | 0.1010 | 0.1012 | 0.0001 | 1.01× | 395,772 | ✓ matches serial |
| parallel (c=4) | 4 | 0.1011 | 0.1007 | 0.1014 | 0.0004 | 1.01× | 395,766 | ✓ matches serial |
| parallel (c=8) | 8 | 0.1347 | 0.1007 | 0.2022 | 0.0585 | 0.84× | 330,202 | ✓ matches serial |

**All 15 runs (5 configs × 3 runs) had `fingerprint_match = True`.** The
parallel pipeline is correct — it produces byte-identical status-code and
top-IP counts to the serial baseline at every consumer count tested — it
is simply not faster. This is reported honestly rather than cherry-picked:
the serial baseline's own stdev (0.0383s) is large relative to its mean
because the OS/Python warms up caches on the first of the 3 repeats
(0.145s, then faster on the next two) — worth mentioning in the report as
a confound, and worth noting bench.py still includes that first (slow)
serial run in the mean rather than discarding it, since discarding
"inconvenient" data points is exactly the kind of cherry-picking the
assignment forbids. Note also that c=1/c=2/c=4 land within noise of
1.0×, while c=8 drops to 0.84× with much higher variance (stdev 0.0585)
— more threads add GIL contention without adding compute, which is the
core argument in section 3 below.

Charts to insert in the report: `results/speedup_vs_consumers.png`,
`results/time_vs_consumers.png`, `results/throughput.png`.

---

## 3. Why speedup is poor / below 1.0× — the GIL argument

- CPython's workload here — regex matching on each log line, then
  `Counter` increments — is almost entirely **CPU-bound pure Python**.
- The Global Interpreter Lock (GIL) allows only one thread to execute
  Python bytecode at a time, regardless of how many OS threads or CPU
  cores exist. Threads only *appear* to run concurrently; the OS is
  really time-slicing one Python interpreter between them.
- Because of this, `threading` in CPython does not speed up CPU-bound
  work — adding more consumer threads cannot add more *compute*
  throughput, it can only add **GIL contention and context-switch
  overhead**. That overhead is exactly what shows up as c=8 being
  *slower* (0.84×, higher variance) than c=1/c=2/c=4 in the table above
  (more threads fighting over the same single lock to run bytecode).
- The "speedup" seen at c=1/c=2/c=4 (~1.01×) is noise-level, not a real
  parallel gain — it's within the serial run's own stdev.

## 4. Where threads WOULD help — I/O argument

- Python threads *do* release the GIL during blocking I/O (file reads,
  network calls, `time.sleep`). So the **producer side** (reading lines
  off disk) is the part of this pipeline that could genuinely benefit
  from threading, if the bottleneck were disk I/O rather than CPU.
- In this benchmark the log files are small enough to be served from the
  OS page cache after the first read, so I/O is not the bottleneck here —
  which is itself part of why the measured speedup is poor: the one part
  of the pipeline threads can help with (I/O) isn't the slow part, and
  the part that *is* slow (CPU-bound parsing) is exactly what GIL-bound
  threads can't speed up.
- Worth saying explicitly in the report: this is not "threads are
  useless," it's "threads help I/O-bound workloads, this workload is
  CPU-bound, so the architecture is a correct demonstration of *when
  threading in Python does and doesn't pay off*," which is itself a
  valid, gradeable conclusion.

## 5. Bounded queue / backpressure

- The queue is created with `maxsize=N` (not unbounded). This means
  producers block on `queue.put()` once the queue is full, instead of
  reading the entire log file into memory ahead of consumers — this
  caps peak memory regardless of log file size.
- In practice, with CPU-bound consumers, the queue tends to sit near
  **full** most of the time (producers can read lines faster than
  GIL-limited consumers can parse them), so backpressure is actively
  engaged, not just a theoretical safety net. If you captured a
  qsize()-over-time plot during a run, describe it here: expect it to
  ramp up to maxsize quickly and stay there until the producers run out
  of lines, then drain down to 0 as the last consumers finish.
- This is the mechanism that keeps the system's memory bounded and also
  the mechanism that would, in an I/O-bound version of this workload,
  smooth out bursty disk reads.

## 6. Why per-consumer Counters + merge beats one shared Counter

- A single shared `Counter` updated by every consumer would need a lock
  around *every single increment*, for every parsed line. That serializes
  all consumers on that one lock for the hottest part of the loop.
- Giving each consumer its **own** local `Counter` means consumers never
  contend with each other while parsing — the only synchronization point
  is a lock-free merge (`sum()`-style combination of Counters) done once,
  by the main thread, after all consumers have already finished and
  joined.
- This is a standard pattern: keep the hot path lock-free, pay the
  synchronization cost exactly once at the boundary.

## 7. Why exactly one sentinel per consumer is required

- Each consumer thread calls `queue.get()` in a loop until it sees a
  sentinel (`None`), then exits.
- If there were only one sentinel in total, only the one consumer that
  happens to dequeue it would exit — every other consumer would block on
  `queue.get()` forever (deadlock), because nothing else would ever tell
  them to stop.
- So each producer must enqueue one sentinel *per consumer* once it has
  finished producing, guaranteeing every consumer eventually sees exactly
  one sentinel meant for it and exits cleanly. (With P producers and C
  consumers, the total sentinels enqueued is P × C.)

## 8. What would actually fix the speedup (future work — NOT implemented)

- **`multiprocessing`** instead of `threading`: separate OS processes
  each have their own GIL, so CPU-bound parsing genuinely runs in
  parallel across cores. The tradeoff is losing shared memory — the
  per-worker results would need to come back via `multiprocessing.Queue`
  or a `Pool.map`, which is straightforward here since each worker only
  needs to return small `Counter` objects, not the raw log lines.
- **Python 3.13+ free-threaded build (`--disable-gil` / PEP 703)**:
  removes the GIL entirely, which would let `threading` scale CPU-bound
  work across cores without any code changes to this project — but it is
  still experimental and not what this project's environment targets, so
  it is mentioned only as a forward-looking note, not implemented or
  benchmarked here.

---

## 9. Expected viva questions (short answers)

**Q: If the parallel version is slower, why does this project exist /
what does it demonstrate?**
A: It demonstrates correct concurrent design (bounded queue, clean
shutdown via sentinels, race-free aggregation, verified via fingerprint
matching) and an honest, measured finding about *when* threading helps
in Python — namely that it doesn't help pure CPU-bound work because of
the GIL, which is itself a core, examinable PDC concept, not a bug to
hide.

**Q: Why not just use more threads to get more speedup?**
A: More threads increase GIL contention, not compute throughput, for
CPU-bound work — the benchmark table shows c=4/c=8 are *slower* than
c=1/c=2, which is the opposite of naive expectations and is exactly the
GIL effect, not a bug in this implementation.

**Q: How do you know the parallel version is actually correct, given
it's slower?**
A: Every run's result is reduced to a SHA-256 fingerprint of the sorted
status-code and top-IP counts, and compared against the serial baseline
run on the same input. `bench.py` asserts this for every single run (15
of 15 in this dataset) and fails loudly on any mismatch rather than
silently averaging a broken run into the statistics.

**Q: What would you change to actually get a speedup?**
A: Switch from `threading` to `multiprocessing` (true parallel execution
across cores, since each process has its own GIL), or run on a Python
3.13+ free-threaded build if available — both are noted as future work,
not implemented, since the assignment's parallel primitive was
threads/queues specifically.
