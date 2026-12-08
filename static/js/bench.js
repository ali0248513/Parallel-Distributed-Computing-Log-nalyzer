// Benchmarks section: runs the serial-vs-parallel experiment matrix in the
// background, streams progress over SSE, then renders a results table, a
// live Chart.js speedup chart with an ideal-linear reference line, and
// download links for the CSVs/plots bench.py wrote to results/.

let benchSpeedupChart = null;

document.addEventListener("DOMContentLoaded", () => {
  document.getElementById("btn-benchmark").addEventListener("click", onRunBenchmark);
  initBenchChart();
});

function initBenchChart() {
  const ctx = document.getElementById("chart-bench-speedup").getContext("2d");
  benchSpeedupChart = new Chart(ctx, {
    type: "line",
    data: {
      labels: [],
      datasets: [
        {
          label: "Measured speedup",
          data: [],
          borderColor: "#3fb950",
          backgroundColor: "#3fb950",
          pointRadius: 5,
          tension: 0,
        },
        {
          label: "Ideal linear speedup",
          data: [],
          borderColor: "#8b949e",
          borderDash: [6, 4],
          pointRadius: 0,
          tension: 0,
        },
      ],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      plugins: {
        legend: { labels: { color: "#e6edf3" } },
        title: { display: true, text: "Speedup vs Consumer Count", color: "#e6edf3" },
      },
      scales: {
        x: { title: { display: true, text: "Consumer threads", color: "#8b949e" }, ticks: { color: "#8b949e" }, grid: { color: "#30363d" } },
        y: { title: { display: true, text: "Speedup (x)", color: "#8b949e" }, ticks: { color: "#8b949e" }, grid: { color: "#30363d" } },
      },
    },
  });
}

function updateBenchChart(summaryRows) {
  const parallelRows = summaryRows.filter((r) => r.config !== "serial");
  const consumers = parallelRows.map((r) => r.consumers);
  const speedups = parallelRows.map((r) => r.mean_speedup);

  benchSpeedupChart.data.labels = consumers;
  benchSpeedupChart.data.datasets[0].data = speedups;
  benchSpeedupChart.data.datasets[1].data = consumers; // ideal: speedup == consumer count
  benchSpeedupChart.update();
}

async function onRunBenchmark() {
  const btn = document.getElementById("btn-benchmark");
  const statusEl = document.getElementById("bench-status");
  const progressBar = document.getElementById("bench-progress-bar");
  btn.disabled = true;
  btn.textContent = "Running...";
  statusEl.textContent = "Starting benchmark suite...";
  progressBar.style.width = "0%";
  document.getElementById("bench-downloads").style.display = "none";

  const body = {
    runs: parseInt(document.getElementById("bench-runs").value, 10),
    lines: parseInt(document.getElementById("bench-lines").value, 10),
    files: parseInt(document.getElementById("bench-files").value, 10),
    seed: parseInt(document.getElementById("bench-seed").value, 10),
  };

  try {
    const resp = await fetch("/api/benchmark", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    const data = await resp.json();
    if (data.error) throw new Error(data.error);

    await streamBenchProgress(data.run_id, statusEl, progressBar);

    const resultResp = await fetch(`/api/benchmark/result/${data.run_id}`);
    const result = await resultResp.json();
    if (result.error) throw new Error(result.error);

    renderBenchTable(result.summary_rows);
    updateBenchChart(result.summary_rows);
    renderBenchDownloads(result);

    if (result.any_mismatch) {
      showToast("At least one run's fingerprint did NOT match the serial baseline -- see the CSV for details.", "error");
    }
    statusEl.textContent = "Done.";
  } catch (err) {
    showToast(err.message, "error");
    statusEl.textContent = "";
  } finally {
    btn.disabled = false;
    btn.textContent = "Run Benchmark Suite";
  }
}

function streamBenchProgress(runId, statusEl, progressBar) {
  return new Promise((resolve, reject) => {
    const es = new EventSource(`/api/benchmark/stream/${runId}`);
    es.onmessage = (event) => {
      const snapshot = JSON.parse(event.data);
      if (snapshot.config_label) {
        statusEl.textContent = `Running ${snapshot.config_label} -- ${snapshot.run_index + 1}/${snapshot.runs_per_config} ` +
          `(config ${snapshot.config_idx + 1}/${snapshot.total_configs})`;
      }
      progressBar.style.width = `${(snapshot.progress * 100).toFixed(0)}%`;
      if (snapshot.done) {
        es.close();
        if (snapshot.error) {
          reject(new Error(snapshot.error));
        } else {
          resolve();
        }
      }
    };
    es.onerror = () => {
      es.close();
      reject(new Error("Benchmark stream connection lost"));
    };
  });
}

function renderBenchTable(summaryRows) {
  const tbody = document.querySelector("#bench-table tbody");
  tbody.innerHTML = "";
  for (const row of summaryRows) {
    const tr = document.createElement("tr");
    const fpOk = row.broken_runs === 0;
    tr.innerHTML =
      `<td>${row.config}</td>` +
      `<td>${row.mean_elapsed.toFixed(3)}</td>` +
      `<td>${row.mean_speedup.toFixed(2)}×</td>` +
      `<td style="color:${fpOk ? "#3fb950" : "#f85149"}">${fpOk ? "✓" : `✗ (${row.broken_runs} broken)`}</td>`;
    tbody.appendChild(tr);
  }
}

function renderBenchDownloads(result) {
  const box = document.getElementById("bench-downloads");
  const links = document.getElementById("bench-download-links");
  const files = [result.raw_csv, result.summary_csv, ...Object.values(result.plots)];
  links.innerHTML = files
    .map((name) => `<a href="/results/${name}" download style="color:#58a6ff; margin-right:12px;">${name}</a>`)
    .join("");
  box.style.display = "block";
}
