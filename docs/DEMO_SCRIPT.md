# Live Demo Script (≤ 15 minutes)

Run `python app.py` before class starts and have `http://127.0.0.1:5000`
open in the browser already. If anything in the browser misbehaves
during the demo, every step below has a `cli.py` fallback — just switch
to the terminal and keep talking.

| Time | Step | What to do (web) | `cli.py` fallback |
|---|---|---|---|
| 0:00–0:30 | Intro | State the goal: compare a serial log analyzer to a producer-consumer threaded one, prove they agree, then show *why* the threaded one isn't faster (GIL), live. | — |
| 0:30–2:00 | **1. Generate fresh data** | In section **"1. Generate Data"**, pick a seed you haven't used before (e.g. type `777`), set Files=4, Lines/file=30000, click **Generate**. Point out the file list populating with sizes. | `python cli.py generate --files 4 --lines 30000 --seed 777` |
| 2:00–4:00 | **2. Serial run** | In section **"2. Run Analysis"**, select **Serial**, click **Run**. Watch section 3 "Live Progress" counters move, then section 4 "Results" populate (status code chart, top IPs, fingerprint hash). Call out the fingerprint hash on screen — say "we'll compare this exact hash to the parallel run." | `python cli.py serial --dir data/logs` |
| 4:00–6:00 | **3. Parallel run** | Select **Producer–Consumer**, click **Run**. Narrate the architecture while it runs: producer threads reading files → bounded queue → consumer threads with their own local counters → merge at the end. Point at the live per-consumer / queue-depth chart if visible. | `python cli.py parallel --dir data/logs --producers 2 --consumers 4` |
| 6:00–7:30 | **4. Correctness verdict** | Section **"5. Correctness Check"**, click **Run Both & Compare**. Point at the verdict banner — fingerprints match → counts are byte-identical between serial and parallel despite the threading. This is the correctness claim, proven live, not asserted. | `python cli.py compare --dir data/logs` |
| 7:30–10:30 | **5. Race condition demo** | Section **"6. Race Condition Demo"**: set Threads=8, Increments/thread=1000. Click **Run Unsafe vs Safe**. Point at the red "WITHOUT LOCK" panel — Expected vs Actual mismatch, "Lost updates" count > 0 — then the green "WITH LOCK" panel showing Actual == Expected. Then click **Run 5 Trials Unsafe** to show the *same* unsafe code gives a *different* wrong answer each time (nondeterminism), while the safe version is always correct. Optionally point at the thread-interleaving canvas: red dots = colliding reads that caused a lost update. | `python cli.py race --threads 8 --increments 1000` (run twice to show two different wrong totals) |
| 10:30–13:30 | **6. Benchmark chart** | Section **"7. Benchmarks"**: either point at the pre-generated `results/speedup_vs_consumers.png` (recommended if time is short — open it directly), or click **Run Benchmark Suite** with small params (lines=10000) to regenerate live. Explain the chart: green "measured speedup" line sits near/below 1.0× while the gray dashed "ideal linear speedup" line climbs — say explicitly "parallel is not faster here, and here's why: the GIL means Python threads can't run CPU-bound bytecode on more than one core at once, so adding consumer threads only adds contention, not compute." Point at the fingerprint ✓ column in the results table — still correct, just not faster. | `python bench.py --runs 3 --lines 10000 --files 4 --seed 777` then open `results/speedup_vs_consumers.png` |
| 13:30–14:30 | **7. Wrap-up** | One sentence each: (1) the system is provably correct (fingerprint matching across every run), (2) the bounded queue + per-consumer counters + one-sentinel-per-consumer give clean, deterministic shutdown with no shared-state races, (3) the honest finding is that Python threading doesn't speed up CPU-bound work because of the GIL — multiprocessing or a free-threaded Python build would, and that's noted as future work. | — |
| 14:30–15:00 | Buffer / questions | Leave the last 30s free for one question. | — |

## Notes for presenters

- Use a **new seed** for the live demo data (don't reuse a seed already
  shown in screenshots elsewhere) so it's visibly live, not replayed.
- If the browser hangs or a request errors mid-demo, say "let's confirm
  from the CLI" and run the matching `cli.py` command above — it hits
  the exact same `core/` modules, so the result is identical and the
  demo keeps moving.
- Keep `results/speedup_vs_consumers.png` already generated and on disk
  before class as a fallback in case a live benchmark run is too slow
  for the 15-minute window — opening the pre-made PNG is instant.
- If asked "why not fix the slowdown for the demo," the answer is in
  `docs/REPORT_NOTES.md` section 8 — multiprocessing / free-threaded
  Python, explicitly out of scope, not implemented.
