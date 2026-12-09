const $ = (id) => document.getElementById(id);
const fmt = (v, d = 1) => (v === null || v === undefined || Number.isNaN(Number(v)) ? "—" : Number(v).toFixed(d));
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

function renderTrend(timeline) {
  const pts = timeline.filter((e) => e.metrics && (e.metrics.be_cpu !== undefined || e.metrics.w_p99 !== undefined));
  $("timelineCount").textContent = `${pts.length} points`;
  if (!pts.length) {
    $("trendChart").innerHTML = '<p class="empty-inline">Waiting for the first checkpoint or verdict.</p>';
    return;
  }
  const W = Math.max(640, pts.length * 44), H = 200, pad = 32;
  const x = (i) => pad + (pts.length === 1 ? (W - 2 * pad) / 2 : (i * (W - 2 * pad)) / (pts.length - 1));
  const yCpu = (v) => H - pad - (Math.min(100, Math.max(0, Number(v) || 0)) / 100) * (H - 2 * pad);
  const maxP99 = Math.max(120, ...pts.map((p) => Number(p.metrics.w_p99) || 0));
  const yP99 = (v) => H - pad - (Math.max(0, Number(v) || 0) / maxP99) * (H - 2 * pad);
  const poly = (fn) => pts.map((p, i) => `${x(i).toFixed(1)},${fn(p).toFixed(1)}`).join(" ");

  $("trendChart").innerHTML = `
    <svg width="${W}" height="${H}" viewBox="0 0 ${W} ${H}" role="img" aria-label="CPU and p99 trend">
      <line x1="${pad}" y1="${yCpu(80)}" x2="${W - pad}" y2="${yCpu(80)}" stroke="#d97706" stroke-dasharray="4 4" stroke-opacity="0.5"/>
      <polyline fill="none" stroke="#2563eb" stroke-width="2" points="${poly((p) => yCpu(p.metrics.be_cpu))}"/>
      <polyline fill="none" stroke="#16a34a" stroke-width="2" points="${poly((p) => yCpu(p.metrics.db_cpu))}"/>
      <polyline fill="none" stroke="#dc2626" stroke-width="2" stroke-dasharray="5 3" points="${poly((p) => yP99(p.metrics.w_p99))}"/>
      ${pts.map((p, i) => `<circle cx="${x(i).toFixed(1)}" cy="${yCpu(p.metrics.be_cpu).toFixed(1)}" r="3" fill="#2563eb"><title>${esc(p.test_id || p.kind)} @ ${esc(p.ts_utc)} | BE ${fmt(p.metrics.be_cpu)}% | DB ${fmt(p.metrics.db_cpu)}% | p99 ${fmt(p.metrics.w_p99)}ms</title></circle>`).join("")}
      <text x="${pad}" y="14" font-size="11" fill="#2563eb">■ BE CPU%</text>
      <text x="${pad + 80}" y="14" font-size="11" fill="#16a34a">■ DB CPU%</text>
      <text x="${pad + 160}" y="14" font-size="11" fill="#dc2626">┅ Write p99 (max ${fmt(maxP99, 0)} ms)</text>
      <text x="${pad + 340}" y="14" font-size="11" fill="#d97706">┄ 80% CPU threshold</text>
    </svg>`;
}

function render(data) {
  const latest = data.latest || {};
  const timeline = data.timeline || [];
  const st = latest.state || {};
  const live = latest.live || {};
  const status = latest.status || "IDLE";

  $("campaignStatus").textContent = status;
  $("statusChipText").textContent = status;
  $("statusChip").dataset.status = status === "RUNNING" ? "ok" : status === "HARD_FAIL" ? "error" : "unknown";
  $("lastSync").textContent = latest.updated_at ? `Updated ${latest.updated_at.replace("T", " ").slice(0, 19)} UTC` : "No updates yet";
  if (latest.failsafe_epoch) {
    const mins = Math.max(0, Math.round((latest.failsafe_epoch - Date.now() / 1000) / 60));
    $("failsafeNote").textContent = `Failsafe: ~${mins} min left`;
  }
  const act = latest.active;
  $("activeLine").textContent = act
    ? `Suite ${act.suite || "—"} · Active: ${act.test_id || "—"} ${act.note ? "· " + act.note : ""}`
    : "No active test running.";

  $("kpiCap").textContent = st.N_CAP ? `${st.N_CAP} ten` : "—";
  $("kpiCapFoot").textContent = st.R_CAP ? `${st.R_CAP} req/s · limit: ${st.limiting_criterion || "—"}` : "Pending Suite B";
  $("kpiCeil").textContent = st.C ? fmt(st.C, 1) : "—";
  $("kpiCeilFoot").textContent = st.R_HIGH ? `R_HIGH=${st.R_HIGH} · R_LOW=${st.R_LOW}` : "Ref: 7,094.2 req/s";
  $("kpiCpu").textContent = live.be_cpu !== undefined ? `${fmt(live.be_cpu, 0)}% / ${fmt(live.db_cpu, 0)}%` : "—";
  $("kpiCpuFoot").textContent = `LG CPU: ${fmt(live.lg_cpu, 0)}% · PgB wait: ${fmt(live.pgb_wait, 1)}`;
  $("kpiOutbox").textContent = live.outbox_pending !== undefined ? String(live.outbox_pending) : "—";
  $("kpiOutboxFoot").textContent = `Oldest age: ${fmt(live.outbox_age_s, 1)} s`;

  renderTrend(timeline);

  const verdicts = Object.values(latest.verdicts || {}).sort((a, b) => String(a.id).localeCompare(String(b.id)));
  $("verdictCount").textContent = `${verdicts.length} tests`;
  $("verdictsBody").innerHTML = verdicts.length
    ? verdicts.map((v) => {
        const w = v.aggregate_write || {}, r = v.aggregate_read || {}, s = v.samplers || {};
        const note = (v.failed_criteria || []).slice(0, 2).join("; ") || (v.invalid_reasons || []).join("; ") || (v.calibration ? `c128=${fmt(v.calibration.c128_rps, 1)}` : "ok");
        return `<tr>
          <td class="mono">${esc(v.id)}</td><td>${esc(v.profile || "—")}</td>
          <td><strong>${esc(v.verdict)}</strong></td>
          <td class="mono">${fmt(w.rps, 1)}</td><td class="mono">${fmt(w.p99, 2)}</td><td class="mono">${fmt(r.p99, 2)}</td>
          <td class="mono">${fmt(s.backend_cpu_mean, 1)}</td><td class="mono">${fmt(s.db_cpu_mean, 1)}</td>
          <td class="mono">${fmt(s.disk_iops_p95, 0)}</td><td class="mono">${fmt(s.pgb_cl_waiting_mean, 1)}</td>
          <td class="mono">${esc(note)}</td>
        </tr>`;
      }).join("")
    : '<tr><td colspan="11" class="empty-inline">No completed tests yet.</td></tr>';

  const recent = timeline.slice(-40).reverse();
  $("checkpointsBody").innerHTML = recent.length
    ? recent.map((e) => {
        const m = e.metrics || {};
        return `<tr>
          <td class="mono">${esc(String(e.ts_utc || "").slice(11, 19))}</td>
          <td>${esc(e.kind)}</td><td class="mono">${esc(e.test_id || "—")}</td>
          <td class="mono">${fmt(m.be_cpu, 0)} / ${fmt(m.db_cpu, 0)} / ${fmt(m.lg_cpu, 0)}</td>
          <td class="mono">${fmt(m.go_rss_mib, 0)}MiB / ${fmt(m.goroutines, 0)}</td>
          <td class="mono">${fmt(m.disk_iops, 0)} / ${fmt(m.pgb_wait, 1)}</td>
          <td class="mono">${m.outbox_pending ?? "—"} / ${fmt(m.outbox_age_s, 1)}s</td>
          <td>${esc(e.verdict || e.note || "")}</td>
        </tr>`;
      }).join("")
    : '<tr><td colspan="8" class="empty-inline">No checkpoints received yet.</td></tr>';
}

async function load() {
  try {
    const r = await fetch("/api/tenancy/summary", { cache: "no-store" });
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    render(await r.json());
  } catch (err) {
    $("lastSync").textContent = `Fetch error: ${err.message}`;
  }
}

$("refreshBtn").addEventListener("click", load);
load();
setInterval(() => { if ($("autoRefresh").checked) load(); }, 60000);
