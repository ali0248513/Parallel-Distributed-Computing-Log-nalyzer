// Race Condition Demo frontend: unsafe-vs-safe panels, a 5-trial table proving
// the unsafe run is non-deterministic, and a from-scratch canvas visualization
// of thread interleaving (no charting library -- plain 2D canvas drawing).

document.addEventListener("DOMContentLoaded", () => {
  document.getElementById("btn-race-run").addEventListener("click", onRaceRun);
  document.getElementById("btn-race-trials").addEventListener("click", onRaceTrials);
});

function raceParams() {
  return {
    threads: parseInt(document.getElementById("race-threads").value, 10),
    increments: parseInt(document.getElementById("race-increments").value, 10),
  };
}

async function fetchRace(mode, params) {
  const resp = await fetch("/api/race", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ mode, threads: params.threads, increments: params.increments }),
  });
  const data = await resp.json();
  if (data.error) throw new Error(data.error);
  for (const w of data.warnings || []) {
    showToast(w, "warning");
  }
  return data;
}

async function onRaceRun() {
  const btn = document.getElementById("btn-race-run");
  btn.disabled = true;
  btn.textContent = "Running...";
  try {
    const params = raceParams();
    // Run sequentially, not in parallel: both hit the same Flask dev server,
    // and running them concurrently would muddy the elapsed-time comparison.
    const unsafeResult = await fetchRace("unsafe", params);
    renderRacePanel("unsafe", unsafeResult);
    const safeResult = await fetchRace("safe", params);
    renderRacePanel("safe", safeResult);

    // The unsafe run is the one with interesting (lossy) overlaps to show.
    drawRaceTimeline(unsafeResult.timeline, params.threads);
  } catch (err) {
    showToast(err.message, "error");
  } finally {
    btn.disabled = false;
    btn.textContent = "Run Unsafe vs Safe";
  }
}

function renderRacePanel(prefix, result) {
  document.getElementById(`${prefix}-expected`).textContent = result.expected.toLocaleString();
  document.getElementById(`${prefix}-actual`).textContent = result.actual.toLocaleString();
  document.getElementById(`${prefix}-lost`).textContent = result.lost_updates.toLocaleString();
  const verdict = document.getElementById(`${prefix}-verdict`);
  verdict.textContent = result.correct ? "✓ CORRECT" : "✗ WRONG";
  verdict.className = `race-verdict ${result.correct ? "correct" : "wrong"}`;
}

async function onRaceTrials() {
  const btn = document.getElementById("btn-race-trials");
  btn.disabled = true;
  btn.textContent = "Running...";
  try {
    const params = raceParams();
    const resp = await fetch("/api/race/trials", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ trials: 5, threads: params.threads, increments: params.increments }),
    });
    const data = await resp.json();
    if (data.error) throw new Error(data.error);
    for (const w of data.warnings || []) {
      showToast(w, "warning");
    }
    renderTrialsTable(data.trials);
  } catch (err) {
    showToast(err.message, "error");
  } finally {
    btn.disabled = false;
    btn.textContent = "Run 5 Trials Unsafe";
  }
}

function renderTrialsTable(trials) {
  const tbody = document.querySelector("#race-trials-table tbody");
  tbody.innerHTML = "";
  trials.forEach((t, i) => {
    const tr = document.createElement("tr");
    tr.innerHTML = `<td>${i + 1}</td><td>${t.expected.toLocaleString()}</td><td>${t.actual.toLocaleString()}</td><td>${t.lost_updates.toLocaleString()}</td>`;
    tbody.appendChild(tr);
  });
}

function drawRaceTimeline(timeline, numThreads) {
  const canvas = document.getElementById("race-timeline-canvas");
  const box = document.getElementById("race-timeline-box");
  const width = box.clientWidth || 900;
  const laneHeight = 28;
  const topMargin = 10;
  const height = topMargin * 2 + laneHeight * numThreads;
  canvas.width = width;
  canvas.height = height;
  const ctx = canvas.getContext("2d");
  ctx.clearRect(0, 0, width, height);

  if (!timeline.length) return;

  const timestamps = timeline.map((e) => e.timestamp);
  const tMin = Math.min(...timestamps);
  const tMax = Math.max(...timestamps);
  const span = tMax - tMin || 1;
  const xPad = 24;
  const xFor = (t) => xPad + ((t - tMin) / span) * (width - 2 * xPad);

  // Lane backgrounds + labels.
  ctx.font = "11px sans-serif";
  for (let i = 0; i < numThreads; i++) {
    const y = topMargin + i * laneHeight + laneHeight / 2;
    ctx.strokeStyle = "#30363d";
    ctx.beginPath();
    ctx.moveTo(0, y);
    ctx.lineTo(width, y);
    ctx.stroke();
    ctx.fillStyle = "#8b949e";
    ctx.fillText(`T${i}`, 2, y - 4);
  }

  // Group events by the counter value they read. A group with 2+ events means
  // that many threads read the SAME value before any of them wrote it back --
  // that's the actual lost-update race, not just "threads ran close together".
  const byReadValue = new Map();
  for (const e of timeline) {
    if (!byReadValue.has(e.read_value)) byReadValue.set(e.read_value, []);
    byReadValue.get(e.read_value).push(e);
  }

  // Highlight each overlapping group's time span first so markers draw on top.
  for (const group of byReadValue.values()) {
    if (group.length < 2) continue;
    const xs = group.map((e) => xFor(e.timestamp));
    const xStart = Math.min(...xs) - 5;
    const xEnd = Math.max(...xs) + 5;
    ctx.fillStyle = "rgba(248, 81, 73, 0.18)";
    ctx.fillRect(xStart, 0, xEnd - xStart, height);
  }

  // One dot per event: red if it was part of a lost-update overlap, blue otherwise.
  for (const e of timeline) {
    const y = topMargin + e.thread_id * laneHeight + laneHeight / 2;
    const x = xFor(e.timestamp);
    const isLost = byReadValue.get(e.read_value).length > 1;
    ctx.fillStyle = isLost ? "#f85149" : "#58a6ff";
    ctx.beginPath();
    ctx.arc(x, y, 4, 0, Math.PI * 2);
    ctx.fill();
  }

  ctx.fillStyle = "#8b949e";
  ctx.font = "11px sans-serif";
  ctx.fillText("each dot = one read; red = part of a lost-update overlap", xPad, height - 2);
}
