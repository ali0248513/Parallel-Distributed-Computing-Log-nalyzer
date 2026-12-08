// Dashboard orchestration: generate -> analyze -> stream progress -> show results.

document.addEventListener("DOMContentLoaded", () => {
  initCharts();
  initLiveCharts();

  document.getElementById("btn-generate").addEventListener("click", onGenerate);
  document.getElementById("btn-analyze").addEventListener("click", onAnalyze);
  document.getElementById("btn-compare").addEventListener("click", onCompare);

  for (const radio of document.querySelectorAll('input[name="mode"]')) {
    radio.addEventListener("change", onModeChange);
  }
  onModeChange();

  // Populate the file table on load in case logs already exist on disk.
  refreshFileTable();
});

function onModeChange() {
  const mode = document.querySelector('input[name="mode"]:checked').value;
  document.getElementById("parallel-params").style.display = mode === "parallel" ? "flex" : "none";
  document.getElementById("pc-live-charts").style.display = mode === "parallel" ? "grid" : "none";
}

async function onGenerate() {
  const files = parseInt(document.getElementById("gen-files").value, 10);
  const lines = parseInt(document.getElementById("gen-lines").value, 10);
  const seedRaw = document.getElementById("gen-seed").value;
  const seed = seedRaw === "" ? null : parseInt(seedRaw, 10);

  const btn = document.getElementById("btn-generate");
  btn.disabled = true;
  btn.textContent = "Generating...";

  try {
    const resp = await fetch("/api/generate", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ files, lines, seed }),
    });
    const data = await resp.json();
    renderFileTable(data.files);
  } finally {
    btn.disabled = false;
    btn.textContent = "Generate";
  }
}

async function refreshFileTable() {
  const resp = await fetch("/api/files");
  const data = await resp.json();
  renderFileTable(data.files);
}

function renderFileTable(files) {
  const tbody = document.querySelector("#files-table tbody");
  tbody.innerHTML = "";
  for (const f of files) {
    const tr = document.createElement("tr");
    tr.innerHTML = `<td>${f.name}</td><td>${formatBytes(f.size)}</td><td>${f.lines.toLocaleString()}</td>`;
    tbody.appendChild(tr);
  }
}

function formatBytes(n) {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / (1024 * 1024)).toFixed(1)} MB`;
}

function buildAnalyzeBody(mode) {
  if (mode === "parallel") {
    return {
      mode,
      producers: parseInt(document.getElementById("pc-producers").value, 10),
      consumers: parseInt(document.getElementById("pc-consumers").value, 10),
      queue_size: parseInt(document.getElementById("pc-queue-size").value, 10),
    };
  }
  return { mode };
}

/** Start an analysis run and resolve with its final result once done.
 * `onSnapshot`, if given, is called with each SSE snapshot for live UI updates. */
async function runAnalysis(mode, onSnapshot) {
  const resp = await fetch("/api/analyze", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(buildAnalyzeBody(mode)),
  });
  const data = await resp.json();
  if (data.error) {
    throw new Error(data.error);
  }
  for (const w of data.warnings || []) {
    showToast(w, "warning");
  }
  const runId = data.run_id;

  await new Promise((resolve, reject) => {
    const es = new EventSource(`/api/stream/${runId}`);
    es.onmessage = (event) => {
      const snapshot = JSON.parse(event.data);
      if (onSnapshot) onSnapshot(snapshot);
      if (snapshot.done) {
        es.close();
        resolve();
      }
    };
    es.onerror = () => {
      es.close();
      reject(new Error("Stream connection lost"));
    };
  });

  const resultResp = await fetch(`/api/result/${runId}`);
  const result = await resultResp.json();
  return { runId, result };
}

async function onAnalyze() {
  const mode = document.querySelector('input[name="mode"]:checked').value;
  const btn = document.getElementById("btn-analyze");
  btn.disabled = true;
  btn.textContent = "Running...";
  resetProgress();

  try {
    const { result } = await runAnalysis(mode, renderProgressSnapshot);
    renderResult(result);
  } catch (err) {
    showToast(err.message, "error");
  } finally {
    btn.disabled = false;
    btn.textContent = "Run";
  }
}

function resetProgress() {
  document.getElementById("prog-lines").textContent = "0";
  document.getElementById("prog-elapsed").textContent = "0.0s";
  document.getElementById("prog-queue").textContent = "—";
  document.getElementById("progress-bar").style.width = "0%";
  resetLiveCharts();
}

function renderProgressSnapshot(snapshot) {
  document.getElementById("prog-lines").textContent = snapshot.lines_processed.toLocaleString();
  document.getElementById("prog-elapsed").textContent = `${snapshot.elapsed.toFixed(1)}s`;
  document.getElementById("prog-queue").textContent =
    snapshot.active_consumers > 0 ? snapshot.queue_depth : "—";
  document.getElementById("progress-bar").style.width = `${(snapshot.progress * 100).toFixed(0)}%`;

  if (snapshot.active_consumers > 0) {
    pushQueueDepthSample(snapshot.queue_depth);
    updateConsumerChart(snapshot.per_consumer_counts);
  }
}

function renderResult(result) {
  document.getElementById("res-total").textContent = result.total_lines.toLocaleString();
  document.getElementById("res-malformed").textContent = result.malformed.toLocaleString();
  document.getElementById("res-elapsed").textContent = result.elapsed.toFixed(3);
  document.getElementById("res-throughput").textContent = Math.round(result.throughput).toLocaleString();
  document.getElementById("res-fingerprint").textContent = result.fingerprint;
  updateCharts(result);
}

async function onCompare() {
  const btn = document.getElementById("btn-compare");
  const statusEl = document.getElementById("compare-status");
  const verdictBox = document.getElementById("compare-verdict");
  verdictBox.style.display = "none";
  btn.disabled = true;

  try {
    statusEl.textContent = "Running serial baseline...";
    resetProgress();
    const serialRun = await runAnalysis("serial", renderProgressSnapshot);
    renderResult(serialRun.result);

    statusEl.textContent = "Running producer-consumer pipeline on the same files...";
    resetProgress();
    const parallelRun = await runAnalysis("parallel", renderProgressSnapshot);
    renderResult(parallelRun.result);

    statusEl.textContent = "Comparing...";
    const cmpResp = await fetch("/api/compare", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        serial_run_id: serialRun.runId,
        parallel_run_id: parallelRun.runId,
      }),
    });
    const comparison = await cmpResp.json();
    if (comparison.error) {
      throw new Error(comparison.error);
    }
    renderVerdict(comparison);
    statusEl.textContent = "";
  } catch (err) {
    statusEl.textContent = "";
    showToast(err.message, "error");
  } finally {
    btn.disabled = false;
  }
}

function renderVerdict(cmp) {
  const headline = document.getElementById("verdict-headline");
  const verdictBox = document.getElementById("compare-verdict");
  const diffBox = document.getElementById("cmp-diff-box");
  const diffText = document.getElementById("cmp-diff-text");

  verdictBox.style.display = "block";

  if (cmp.match) {
    headline.textContent = "✓ OUTPUT IDENTICAL";
    headline.className = "verdict-headline match";
    diffBox.style.display = "none";
  } else {
    headline.textContent = "✗ MISMATCH";
    headline.className = "verdict-headline mismatch";
    diffBox.style.display = "block";
    diffText.textContent = JSON.stringify(
      {
        status_diff: cmp.status_diff,
        ip_diff_count: cmp.ip_diff_count,
        total_lines_match: cmp.total_lines_match,
        malformed_match: cmp.malformed_match,
      },
      null,
      2
    );
  }

  document.getElementById("cmp-serial-time").textContent = cmp.serial_elapsed.toFixed(3);
  document.getElementById("cmp-parallel-time").textContent = cmp.parallel_elapsed.toFixed(3);
  document.getElementById("cmp-speedup").textContent = `${cmp.speedup.toFixed(2)}×`;
}
