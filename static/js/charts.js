// Chart.js setup and update helpers for the status-code and top-IPs charts.
// Kept separate from app.js so app.js only deals with fetch/SSE orchestration.

let statusChart = null;
let ipsChart = null;
let queueDepthChart = null;
let consumerChart = null;

const QUEUE_DEPTH_MAX_SAMPLES = 60;

const CHART_COLORS = {
  200: "#3fb950",
  301: "#58a6ff",
  302: "#58a6ff",
  404: "#d29922",
  500: "#f85149",
};

function colorForStatus(code) {
  return CHART_COLORS[code] || "#8b949e";
}

function initCharts() {
  const statusCtx = document.getElementById("chart-status").getContext("2d");
  statusChart = new Chart(statusCtx, {
    type: "bar",
    data: { labels: [], datasets: [{ label: "Requests", data: [], backgroundColor: [] }] },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      plugins: {
        legend: { display: false },
        title: { display: true, text: "Status Codes", color: "#e6edf3" },
      },
      scales: {
        x: { ticks: { color: "#8b949e" }, grid: { color: "#30363d" } },
        y: { ticks: { color: "#8b949e" }, grid: { color: "#30363d" } },
      },
    },
  });

  const ipsCtx = document.getElementById("chart-ips").getContext("2d");
  ipsChart = new Chart(ipsCtx, {
    type: "bar",
    data: { labels: [], datasets: [{ label: "Requests", data: [], backgroundColor: "#58a6ff" }] },
    options: {
      indexAxis: "y",
      responsive: true,
      maintainAspectRatio: false,
      plugins: {
        legend: { display: false },
        title: { display: true, text: "Top 10 IPs", color: "#e6edf3" },
      },
      scales: {
        x: { ticks: { color: "#8b949e" }, grid: { color: "#30363d" } },
        y: { ticks: { color: "#8b949e" }, grid: { color: "#30363d" } },
      },
    },
  });
}

function initLiveCharts() {
  const queueCtx = document.getElementById("chart-queue-depth").getContext("2d");
  queueDepthChart = new Chart(queueCtx, {
    type: "line",
    data: {
      labels: [],
      datasets: [{
        label: "Queue depth",
        data: [],
        borderColor: "#58a6ff",
        backgroundColor: "rgba(88, 166, 255, 0.15)",
        fill: true,
        tension: 0.3,
        pointRadius: 0,
      }],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      animation: { duration: 150 },
      plugins: {
        legend: { display: false },
        title: { display: true, text: "Queue Depth (live)", color: "#e6edf3" },
      },
      scales: {
        x: { ticks: { display: false }, grid: { color: "#30363d" } },
        y: { beginAtZero: true, ticks: { color: "#8b949e" }, grid: { color: "#30363d" } },
      },
    },
  });

  const consumerCtx = document.getElementById("chart-consumers").getContext("2d");
  consumerChart = new Chart(consumerCtx, {
    type: "bar",
    data: { labels: [], datasets: [{ label: "Lines handled", data: [], backgroundColor: "#3fb950" }] },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      animation: { duration: 150 },
      plugins: {
        legend: { display: false },
        title: { display: true, text: "Lines per Consumer (live)", color: "#e6edf3" },
      },
      scales: {
        x: { ticks: { color: "#8b949e" }, grid: { color: "#30363d" } },
        y: { beginAtZero: true, ticks: { color: "#8b949e" }, grid: { color: "#30363d" } },
      },
    },
  });
}

function resetLiveCharts() {
  if (!queueDepthChart || !consumerChart) return;
  queueDepthChart.data.labels = [];
  queueDepthChart.data.datasets[0].data = [];
  queueDepthChart.update();
  consumerChart.data.labels = [];
  consumerChart.data.datasets[0].data = [];
  consumerChart.update();
}

function pushQueueDepthSample(depth) {
  if (!queueDepthChart) return;
  const labels = queueDepthChart.data.labels;
  const data = queueDepthChart.data.datasets[0].data;
  labels.push("");
  data.push(depth);
  if (data.length > QUEUE_DEPTH_MAX_SAMPLES) {
    labels.shift();
    data.shift();
  }
  queueDepthChart.update("none");
}

function updateConsumerChart(perConsumerCounts) {
  if (!consumerChart) return;
  const entries = Object.entries(perConsumerCounts).sort((a, b) => a[0].localeCompare(b[0], undefined, { numeric: true }));
  consumerChart.data.labels = entries.map(([id]) => id.replace("consumer-", "C"));
  consumerChart.data.datasets[0].data = entries.map(([, count]) => count);
  consumerChart.update("none");
}

function updateCharts(result) {
  const statusEntries = Object.entries(result.status_counts).sort((a, b) => a[0] - b[0]);
  statusChart.data.labels = statusEntries.map(([code]) => code);
  statusChart.data.datasets[0].data = statusEntries.map(([, count]) => count);
  statusChart.data.datasets[0].backgroundColor = statusEntries.map(([code]) => colorForStatus(code));
  statusChart.update();

  const topIps = result.top_ips; // list of [ip, count]
  ipsChart.data.labels = topIps.map(([ip]) => ip);
  ipsChart.data.datasets[0].data = topIps.map(([, count]) => count);
  ipsChart.update();
}
