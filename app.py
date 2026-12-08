"""Flask application: routes and SSE streaming only.

All analysis logic lives in core/; this file is a thin HTTP layer over it.
"""

from __future__ import annotations

import functools
import json
import logging
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Optional

from flask import Flask, Response, jsonify, render_template, request, send_from_directory

from bench import RESULTS_DIR as BENCH_RESULTS_DIR
from bench import BenchmarkProgress, run_benchmark
from core.compare import compare_results
from core.generator import generate_logs
from core.parallel_analyzer import analyze_parallel, validate_params
from core.race_demo import run_safe, run_unsafe, run_unsafe_repeated, validate_race_params
from core.serial_analyzer import analyze_serial
from core.stats import AnalysisResult, LiveStats, write_malformed_sample

logger = logging.getLogger(__name__)

app = Flask(__name__)

LOGS_DIR = Path("data/logs")
LOGS_DIR.mkdir(parents=True, exist_ok=True)

# In-memory registry of analysis runs:
#   run_id -> {"live": LiveStats, "result": dict|None, "result_obj": AnalysisResult|None,
#              "error": str|None}
# "result" is the JSON-ready view (/api/result); "result_obj" is the raw
# AnalysisResult kept around so /api/compare can call compare_results() on two
# runs without re-parsing JSON. No database is used; runs only need to live
# for the lifetime of the Flask process.
_runs: dict[str, dict[str, Any]] = {}
_runs_lock = threading.Lock()

# Only one analysis (serial or parallel) may run at a time -- a second request
# while one is in flight is rejected with a clear message rather than being
# silently queued or allowed to contend for the same log files.
_active_run_lock = threading.Lock()
_active_run_id: Optional[str] = None

# Separate registry for benchmark runs (bench.run_benchmark), same pattern as
# _runs above but keyed by its own id space -- a benchmark and a regular
# analysis run are independent resources, so one doesn't block the other.
_bench_runs: dict[str, dict[str, Any]] = {}
_bench_runs_lock = threading.Lock()
_active_bench_lock = threading.Lock()
_active_bench_id: Optional[str] = None


def _api_errors(view):
    """Guarantee every /api/* route returns JSON, even on an unexpected
    exception -- never Flask's default HTML error page."""

    @functools.wraps(view)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        try:
            return view(*args, **kwargs)
        except Exception as exc:  # noqa: BLE001 - intentionally broad: last line of defense
            logger.exception("API error in %s", view.__name__)
            return jsonify({"error": str(exc)}), 500

    return wrapper


@app.route("/")
def index() -> str:
    return render_template("index.html")


@app.route("/api/generate", methods=["POST"])
@_api_errors
def api_generate() -> Response:
    """Generate synthetic log files. Body: {files, lines, seed}."""
    body = request.get_json(force=True) or {}
    num_files = int(body.get("files", 4))
    lines_per_file = int(body.get("lines", 10_000))
    seed = body.get("seed")
    seed = int(seed) if seed not in (None, "") else None

    if num_files < 1 or lines_per_file < 1:
        return jsonify({"error": "files and lines must each be at least 1"}), 400

    paths = generate_logs(LOGS_DIR, num_files, lines_per_file, seed=seed)

    files_info = [
        {"name": p.name, "size": p.stat().st_size, "lines": lines_per_file}
        for p in paths
    ]
    return jsonify(
        {
            "files": files_info,
            "total_lines": num_files * lines_per_file,
        }
    )


@app.route("/api/files", methods=["GET"])
@_api_errors
def api_files() -> Response:
    """List currently generated log files with sizes and line counts.

    A file that disappears or fails to read between the glob and the open
    (e.g. deleted by another process) is skipped rather than crashing the
    whole listing.
    """
    files_info = []
    for p in sorted(LOGS_DIR.glob("*.log")):
        try:
            with open(p, "r", encoding="utf-8", errors="replace") as f:
                line_count = sum(1 for _ in f)
            size = p.stat().st_size
        except OSError:
            logger.warning("skipping unreadable file %s", p)
            continue
        files_info.append({"name": p.name, "size": size, "lines": line_count})
    return jsonify({"files": files_info})


def _count_total_lines(file_paths: list[Path]) -> int:
    total = 0
    for p in file_paths:
        with open(p, "r", encoding="utf-8", errors="replace") as f:
            total += sum(1 for _ in f)
    return total


def _store_result(run_id: str, result: AnalysisResult) -> None:
    write_malformed_sample(result)
    with _runs_lock:
        _runs[run_id]["result"] = result.to_dict()
        _runs[run_id]["result_obj"] = result


def _release_active_run(run_id: str) -> None:
    global _active_run_id
    with _active_run_lock:
        if _active_run_id == run_id:
            _active_run_id = None


def _run_serial_analysis(run_id: str, file_paths: list[Path]) -> None:
    """Background-thread target: run the serial analyzer and store its result.

    Always marks the run done and releases the active-run slot, even if the
    analysis raises -- otherwise a crash would leave the SSE stream hanging
    forever and block every future analysis.
    """
    live = _runs[run_id]["live"]
    try:
        live.set_total_expected(_count_total_lines(file_paths))
        result = analyze_serial(file_paths, live_stats=live)
        _store_result(run_id, result)
    except Exception as exc:  # noqa: BLE001
        logger.exception("serial analysis run %s failed", run_id)
        with _runs_lock:
            _runs[run_id]["error"] = str(exc)
    finally:
        live.mark_done()
        _release_active_run(run_id)


def _run_parallel_analysis(
    run_id: str,
    file_paths: list[Path],
    num_producers: int,
    num_consumers: int,
    queue_size: int,
) -> None:
    """Background-thread target: run the producer-consumer analyzer."""
    live = _runs[run_id]["live"]
    try:
        live.set_total_expected(_count_total_lines(file_paths))
        result = analyze_parallel(
            file_paths,
            num_producers=num_producers,
            num_consumers=num_consumers,
            queue_size=queue_size,
            live_stats=live,
        )
        _store_result(run_id, result)
    except Exception as exc:  # noqa: BLE001
        logger.exception("parallel analysis run %s failed", run_id)
        with _runs_lock:
            _runs[run_id]["error"] = str(exc)
    finally:
        live.mark_done()
        _release_active_run(run_id)


@app.route("/api/analyze", methods=["POST"])
@_api_errors
def api_analyze() -> Response:
    """Start an analysis run in a background thread.

    Body: {mode: "serial"} or {mode: "parallel", producers, consumers, queue_size}.
    Rejects the request if another analysis is already running.
    """
    global _active_run_id

    body = request.get_json(force=True) or {}
    mode = body.get("mode", "serial")

    file_paths = sorted(LOGS_DIR.glob("*.log"))
    if not file_paths:
        return jsonify({"error": "No log files found. Generate data first."}), 400

    if mode not in ("serial", "parallel"):
        return jsonify({"error": f"Mode '{mode}' is not available yet."}), 400

    run_id = uuid.uuid4().hex
    with _active_run_lock:
        if _active_run_id is not None:
            return (
                jsonify(
                    {
                        "error": (
                            f"An analysis is already running (run_id={_active_run_id}). "
                            "Wait for it to finish before starting another."
                        )
                    }
                ),
                409,
            )
        _active_run_id = run_id

    warnings: list[str] = []
    with _runs_lock:
        _runs[run_id] = {"live": LiveStats(), "result": None, "result_obj": None, "error": None}

    if mode == "serial":
        thread = threading.Thread(
            target=_run_serial_analysis, args=(run_id, file_paths), daemon=True
        )
    else:
        num_producers, num_consumers, queue_size, warnings = validate_params(
            int(body.get("producers", 2)),
            int(body.get("consumers", 4)),
            int(body.get("queue_size", 1000)),
        )
        thread = threading.Thread(
            target=_run_parallel_analysis,
            args=(run_id, file_paths, num_producers, num_consumers, queue_size),
            daemon=True,
        )

    thread.start()

    return jsonify({"run_id": run_id, "warnings": warnings})


@app.route("/api/stream/<run_id>")
@_api_errors
def api_stream(run_id: str) -> Response:
    """Server-Sent Events stream of LiveStats snapshots, ~5x/sec until done."""
    if run_id not in _runs:
        return jsonify({"error": "Unknown run_id"}), 404

    def event_stream():
        live: LiveStats = _runs[run_id]["live"]
        while True:
            snapshot = live.snapshot()
            yield f"data: {json.dumps(snapshot)}\n\n"
            if snapshot["done"]:
                break
            time.sleep(0.2)

    return Response(event_stream(), mimetype="text/event-stream")


@app.route("/api/result/<run_id>")
@_api_errors
def api_result(run_id: str) -> Response:
    """Final AnalysisResult as JSON, including the fingerprint.

    If the background analysis thread raised, that is surfaced here as a
    clean JSON error instead of the client waiting on a result that never
    arrives.
    """
    run = _runs.get(run_id)
    if run is None:
        return jsonify({"error": "Unknown run_id"}), 404
    if run.get("error"):
        return jsonify({"error": run["error"]}), 500
    if run["result"] is None:
        return jsonify({"error": "Run not finished yet"}), 409
    return jsonify(run["result"])


@app.route("/api/compare", methods=["POST"])
@_api_errors
def api_compare() -> Response:
    """Compare a finished serial run against a finished parallel run.

    Body: {serial_run_id, parallel_run_id}. Returns compare_results() output.
    """
    body = request.get_json(force=True) or {}
    serial_run_id = body.get("serial_run_id")
    parallel_run_id = body.get("parallel_run_id")

    serial_run = _runs.get(serial_run_id)
    parallel_run = _runs.get(parallel_run_id)
    if serial_run is None or parallel_run is None:
        return jsonify({"error": "Unknown run_id"}), 404
    if serial_run["result_obj"] is None or parallel_run["result_obj"] is None:
        return jsonify({"error": "Both runs must be finished before comparing"}), 409

    comparison = compare_results(serial_run["result_obj"], parallel_run["result_obj"])
    return jsonify(comparison)


@app.route("/api/race", methods=["POST"])
@_api_errors
def api_race() -> Response:
    """Run the race-condition demo once. Body: {mode: "unsafe"|"safe", threads, increments}."""
    body = request.get_json(force=True) or {}
    mode = body.get("mode", "unsafe")
    if mode not in ("unsafe", "safe"):
        return jsonify({"error": f"mode must be 'unsafe' or 'safe', got '{mode}'"}), 400

    threads, increments, warnings = validate_race_params(
        int(body.get("threads", 8)), int(body.get("increments", 1000))
    )
    fn = run_safe if mode == "safe" else run_unsafe
    result = fn(num_threads=threads, increments_per_thread=increments)
    result["warnings"] = warnings
    return jsonify(result)


@app.route("/api/race/trials", methods=["POST"])
@_api_errors
def api_race_trials() -> Response:
    """Run the unsafe race demo several times. Body: {trials, threads, increments}."""
    body = request.get_json(force=True) or {}
    threads, increments, warnings = validate_race_params(
        int(body.get("threads", 8)), int(body.get("increments", 1000))
    )
    trials = max(1, int(body.get("trials", 5)))
    results = run_unsafe_repeated(trials=trials, num_threads=threads, increments_per_thread=increments)
    return jsonify({"trials": results, "warnings": warnings})


def _release_active_bench(run_id: str) -> None:
    global _active_bench_id
    with _active_bench_lock:
        if _active_bench_id == run_id:
            _active_bench_id = None


def _run_benchmark_background(run_id: str, kwargs: dict) -> None:
    """Background-thread target: run the full benchmark matrix."""
    progress: BenchmarkProgress = _bench_runs[run_id]["progress"]
    try:
        result = run_benchmark(progress_cb=progress.update, **kwargs)
        with _bench_runs_lock:
            _bench_runs[run_id]["result"] = result
        progress.mark_done()
    except Exception as exc:  # noqa: BLE001
        logger.exception("benchmark run %s failed", run_id)
        with _bench_runs_lock:
            _bench_runs[run_id]["error"] = str(exc)
        progress.mark_done(error=str(exc))
    finally:
        _release_active_bench(run_id)


@app.route("/api/benchmark", methods=["POST"])
@_api_errors
def api_benchmark() -> Response:
    """Start the full benchmark matrix in a background thread.

    Body: {runs, lines, files, seed, producers, consumers} (all optional,
    same defaults as bench.py's CLI). Only one benchmark runs at a time.
    """
    global _active_bench_id

    body = request.get_json(force=True) or {}
    consumers_raw = body.get("consumers", "1,2,4,8")
    if isinstance(consumers_raw, str):
        consumers_list = [int(c) for c in consumers_raw.split(",") if c.strip()]
    else:
        consumers_list = [int(c) for c in consumers_raw]

    kwargs = {
        "runs": int(body.get("runs", 3)),
        "lines": int(body.get("lines", 50_000)),
        "files": int(body.get("files", 4)),
        "seed": int(body.get("seed", 42)),
        "producers": int(body.get("producers", 2)),
        "consumers_list": consumers_list,
    }

    run_id = uuid.uuid4().hex
    with _active_bench_lock:
        if _active_bench_id is not None:
            return (
                jsonify(
                    {
                        "error": (
                            f"A benchmark is already running (run_id={_active_bench_id}). "
                            "Wait for it to finish before starting another."
                        )
                    }
                ),
                409,
            )
        _active_bench_id = run_id

    with _bench_runs_lock:
        _bench_runs[run_id] = {"progress": BenchmarkProgress(), "result": None, "error": None}

    thread = threading.Thread(target=_run_benchmark_background, args=(run_id, kwargs), daemon=True)
    thread.start()

    return jsonify({"run_id": run_id})


@app.route("/api/benchmark/stream/<run_id>")
@_api_errors
def api_benchmark_stream(run_id: str) -> Response:
    """SSE stream of benchmark progress until done."""
    if run_id not in _bench_runs:
        return jsonify({"error": "Unknown run_id"}), 404

    def event_stream():
        progress: BenchmarkProgress = _bench_runs[run_id]["progress"]
        while True:
            snapshot = progress.snapshot()
            yield f"data: {json.dumps(snapshot)}\n\n"
            if snapshot["done"]:
                break
            time.sleep(0.2)

    return Response(event_stream(), mimetype="text/event-stream")


@app.route("/api/benchmark/result/<run_id>")
@_api_errors
def api_benchmark_result(run_id: str) -> Response:
    """Final benchmark summary as JSON, with download links for the CSVs/plots."""
    run = _bench_runs.get(run_id)
    if run is None:
        return jsonify({"error": "Unknown run_id"}), 404
    if run.get("error"):
        return jsonify({"error": run["error"]}), 500
    if run["result"] is None:
        return jsonify({"error": "Benchmark not finished yet"}), 409

    result = run["result"]
    return jsonify(
        {
            "summary_rows": result["summary_rows"],
            "any_mismatch": result["any_mismatch"],
            "raw_csv": result["raw_csv_path"].name,
            "summary_csv": result["summary_csv_path"].name,
            "plots": {name: path.name for name, path in result["plot_paths"].items()},
        }
    )


@app.route("/results/<path:filename>")
@_api_errors
def download_result(filename: str) -> Response:
    """Serve a file from results/ (CSV or PNG) for the "Download CSV" links."""
    return send_from_directory(BENCH_RESULTS_DIR, filename, as_attachment=False)


if __name__ == "__main__":
    app.run(debug=True, threaded=True)
