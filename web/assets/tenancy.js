const $ = (id) => document.getElementById(id);
const isNum = (v) => v !== null && v !== undefined && v !== "" && !Number.isNaN(Number(v));
const fmt = (v, d = 1) => (isNum(v) ? Number(v).toFixed(d) : "—");
const fmtInt = (v) => (isNum(v) ? Math.round(Number(v)).toLocaleString() : "—");
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

let activeFilter = "ALL";
let lastData = null;

function applyTheme(next) {
  const theme = next || localStorage.getItem("argus.theme") || "light";
  document.documentElement.dataset.theme = theme;
  localStorage.setItem("argus.theme", theme);
}

function fmtLocalTime(iso) {
  if (!iso) return "—";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return String(iso).slice(11, 19) || "—";
  return d.toLocaleTimeString([], { hour12: false, hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

function fmtAgo(iso) {
  if (!iso) return "";
  const ms = Date.now() - new Date(iso).getTime();
  if (!Number.isFinite(ms) || ms < 0) return "";
  const s = Math.round(ms / 1000);
  if (s < 60) return `${s}s ago`;
  const m = Math.round(s / 60);
  if (m < 90) return `${m}m ago`;
  return `${(m / 60).toFixed(1)}h ago`;
}

function verdictPill(v) {
  const s = String(v || "—").toUpperCase();
  const cls = s === "PASS" ? "pill-ok" : s === "FAIL" || s === "HARD_FAIL" ? "pill-bad" : s === "INVALID" ? "pill-warn" : "pill-muted";
  return `<span class="pill ${cls}">${esc(s)}</span>`;
}

function kindPill(k) {
  const s = String(k || "—");
  const cls = s === "checkpoint" ? "pill-ok" : s === "verdict" ? "pill-info" : s === "teardown" || s === "final_bundle" ? "pill-warn" : "pill-muted";
  return `<span class="pill ${cls}">${esc(s)}</span>`;
}

function suiteOf(id) {
  const s = String(id || "").toUpperCase();
  if (s.startsWith("A") || s.startsWith("E1")) return "A";
  if (s.startsWith("E2")) return "B";
  if (s.startsWith("E3") || s.startsWith("E4")) return "C";
  if (s.startsWith("E5") || s.startsWith("E7")) return "D";
  if (s.startsWith("E6")) return "E";
  return "";
}

function renderTrend(timeline) {
  const pts = timeline.filter((e) => e.metrics && (isNum(e.metrics.be_cpu) || isNum(e.metrics.db_cpu) || isNum(e.metrics.w_p99)));
  $("timelineCount").textContent = `${pts.length} point${pts.length === 1 ? "" : "s"}`;
  if (!pts.length) {
    $("trendChart").innerHTML = '<p class="empty-inline">Waiting for the first sampler-backed checkpoint or test verdict (A03+).</p>';
    return;
  }

  const W = 880, H = 228, padL = 42, padR = 54, padT = 26, padB = 30;
  const plotW = W - padL - padR, plotH = H - padT - padB;
  const x = (i) => padL + (pts.length === 1 ? plotW / 2 : (i * plotW) / (pts.length - 1));
  const yCpu = (v) => padT + (1 - Math.min(100, Math.max(0, Number(v) || 0)) / 100) * plotH;
  const maxP99 = Math.max(100, Math.ceil(Math.max(...pts.map((p) => Number(p.metrics.w_p99) || 0)) / 20) * 20);
  const yP99 = (v) => padT + (1 - Math.min(maxP99, Math.max(0, Number(v) || 0)) / maxP99) * plotH;
  const poly = (fn) => pts.map((p, i) => `${x(i).toFixed(1)},${fn(p).toFixed(1)}`).join(" ");

  const gridPcts = [0, 25, 50, 80, 100];
  const gridLines = gridPcts.map((pct) => {
    const y = yCpu(pct).toFixed(1);
    const isThresh = pct === 80;
    const p99Val = Math.round((pct / 100) * maxP99);
    return `
      <line x1="${padL}" y1="${y}" x2="${W - padR}" y2="${y}" stroke="${isThresh ? "#d97706" : "var(--line)"}" stroke-dasharray="${isThresh ? "5 4" : "2 4"}" stroke-opacity="${isThresh ? "0.7" : "0.9"}"/>
      <text x="${padL - 6}" y="${Number(y) + 3}" text-anchor="end" font-size="10" font-family="var(--mono)" fill="${isThresh ? "#d97706" : "var(--muted)"}">${pct}%</text>
      <text x="${W - padR + 6}" y="${Number(y) + 3}" text-anchor="start" font-size="10" font-family="var(--mono)" fill="var(--muted)">${p99Val}ms</text>`;
  }).join("");

  const labelStep = Math.max(1, Math.ceil(pts.length / 8));
  const xLabels = pts.map((p, i) => {
    if (i !== 0 && i !== pts.length - 1 && i % labelStep !== 0) return "";
    return `<text x="${x(i).toFixed(1)}" y="${H - 8}" text-anchor="middle" font-size="10" font-family="var(--mono)" fill="var(--muted)">${esc(p.test_id || fmtLocalTime(p.ts_utc))}</text>`;
  }).join("");

  $("trendChart").innerHTML = `
    <svg viewBox="0 0 ${W} ${H}" role="img" aria-label="CPU and Write p99 trend">
      ${gridLines}
      <polyline fill="none" stroke="var(--blue)" stroke-width="2" points="${poly((p) => yCpu(p.metrics.be_cpu))}"/>
      <polyline fill="none" stroke="var(--green)" stroke-width="2" points="${poly((p) => yCpu(p.metrics.db_cpu))}"/>
      <polyline fill="none" stroke="var(--red)" stroke-width="2" stroke-dasharray="5 3" points="${poly((p) => yP99(p.metrics.w_p99))}"/>
      ${pts.map((p, i) => {
        const cx = x(i).toFixed(1);
        const tip = `${esc(p.test_id || p.kind)} @ ${fmtLocalTime(p.ts_utc)} | BE ${fmt(p.metrics.be_cpu)}% | DB ${fmt(p.metrics.db_cpu)}% | W p99 ${fmt(p.metrics.w_p99)}ms`;
        return `
          <circle cx="${cx}" cy="${yCpu(p.metrics.be_cpu).toFixed(1)}" r="3.5" fill="var(--blue)"><title>${tip}</title></circle>
          <circle cx="${cx}" cy="${yCpu(p.metrics.db_cpu).toFixed(1)}" r="3.5" fill="var(--green)"><title>${tip}</title></circle>
          <circle cx="${cx}" cy="${yP99(p.metrics.w_p99).toFixed(1)}" r="3.5" fill="var(--red)"><title>${tip}</title></circle>`;
      }).join("")}
      ${xLabels}
      <text x="${padL}" y="14" font-size="11" font-family="var(--mono)" fill="var(--blue)">■ BE CPU%</text>
      <text x="${padL + 95}" y="14" font-size="11" font-family="var(--mono)" fill="var(--green)">■ DB CPU%</text>
      <text x="${padL + 190}" y="14" font-size="11" font-family="var(--mono)" fill="var(--red)">┅ Write p99 (0–${maxP99} ms)</text>
      <text x="${padL + 385}" y="14" font-size="11" font-family="var(--mono)" fill="#d97706">┄ 80% CPU threshold</text>
    </svg>`;
}

function render(data) {
  lastData = data;
  const latest = data.latest || {};
  const timeline = data.timeline || [];
  const st = latest.state || {};
  const live = latest.live || {};
  const status = latest.status || "IDLE";

  const chipState = status === "RUNNING" || status === "COMPLETED" ? "healthy"
    : status === "PARTIAL_SPEND_LIMIT" ? "degraded"
    : status === "HARD_FAIL" || status === "FAILED" ? "unreachable" : "unknown";
  $("campaignStatus").textContent = status;
  $("statusChipText").textContent = status;
  $("statusChip").dataset.status = chipState;
  if ($("statusDot")) $("statusDot").dataset.status = chipState;

  if (latest.updated_at) {
    const ago = fmtAgo(latest.updated_at);
    $("lastSync").textContent = `Updated ${fmtLocalTime(latest.updated_at)}${ago ? ` (${ago})` : ""}`;
    $("lastSync").title = `UTC: ${latest.updated_at}`;
  } else {
    $("lastSync").textContent = "No updates yet";
  }

  if (latest.failsafe_epoch) {
    const mins = Math.max(0, Math.round((latest.failsafe_epoch - Date.now() / 1000) / 60));
    $("failsafeNote").textContent = `Failsafe: ~${mins} min left`;
  }

  const act = latest.active;
  $("activeLine").textContent = act
    ? `Suite ${act.suite || "—"} · Last completed: ${act.test_id || "—"} (${act.last_verdict || act.note || "running"})${st.current_profile ? ` · Profile ${st.current_profile}/${st.current_image || ""}` : ""}`
    : "No active test running.";

  $("kpiCap").textContent = st.N_CAP ? `${st.N_CAP} ten` : "—";
  $("kpiCapFoot").textContent = st.R_CAP ? `${fmtInt(st.R_CAP)} req/s · limit: ${st.limiting_criterion || "—"}` : "Pending Suite B";
  $("kpiCeil").textContent = isNum(st.C) ? Number(st.C).toLocaleString(undefined, { maximumFractionDigits: 1 }) : "—";
  $("kpiCeilFoot").textContent = st.R_HIGH ? `R_HIGH=${fmtInt(st.R_HIGH)} · R_LOW=${fmtInt(st.R_LOW)}` : "Ref: 7,094.2 req/s";
  $("kpiCpu").textContent = isNum(live.be_cpu) || isNum(live.db_cpu) ? `${fmt(live.be_cpu, 0)}% / ${fmt(live.db_cpu, 0)}%` : "—";
  $("kpiCpuFoot").textContent = `LG CPU: ${fmt(live.lg_cpu, 0)}% · PgB wait: ${fmt(live.pgb_wait, 1)}`;
  $("kpiOutbox").textContent = isNum(live.outbox_pending) ? fmtInt(live.outbox_pending) : "—";
  $("kpiOutboxFoot").textContent = isNum(live.outbox_age_s) ? `Oldest age: ${fmt(live.outbox_age_s, 1)} s` : "Oldest age: —";

  renderTrend(timeline);

  const allVerdicts = Object.values(latest.verdicts || {});
  const orderIndex = new Map();
  timeline.forEach((e, idx) => { if (e.kind === "verdict" && e.test_id) orderIndex.set(e.test_id, idx); });
  allVerdicts.sort((a, b) => (orderIndex.get(a.id) ?? 9999) - (orderIndex.get(b.id) ?? 9999) || String(a.id).localeCompare(String(b.id)));

  const filtered = allVerdicts.filter((v) => {
    if (activeFilter === "ALL") return true;
    if (activeFilter === "ISSUES") return v.verdict !== "PASS";
    return suiteOf(v.id) === activeFilter;
  });

  const passCount = allVerdicts.filter((v) => v.verdict === "PASS").length;
  $("verdictCount").textContent = `${filtered.length} shown (${passCount}/${allVerdicts.length} PASS)`;
  $("verdictsBody").innerHTML = filtered.length
    ? filtered.map((v) => {
        const w = v.aggregate_write || {}, r = v.aggregate_read || {}, s = v.samplers || {};
        const note = (v.failed_criteria || []).slice(0, 2).join("; ")
          || (v.invalid_reasons || []).join("; ")
          || (v.calibration ? `c128 = ${fmt(v.calibration.c128_rps, 1)} req/s` : "ok");
        return `<tr>
          <td class="mono"><strong>${esc(v.id)}</strong></td>
          <td>${v.profile ? `<span class="pill pill-info">${esc(v.profile)}</span>` : "—"}</td>
          <td>${verdictPill(v.verdict)}</td>
          <td class="num">${isNum(w.rps) ? fmt(w.rps, 1) : "—"}</td>
          <td class="num">${isNum(w.p99) ? `${fmt(w.p99, 2)} ms` : "—"}</td>
          <td class="num">${isNum(r.p99) ? `${fmt(r.p99, 2)} ms` : "—"}</td>
          <td class="num">${isNum(s.backend_cpu_mean) ? `${fmt(s.backend_cpu_mean, 1)}%` : "—"}</td>
          <td class="num">${isNum(s.db_cpu_mean) ? `${fmt(s.db_cpu_mean, 1)}%` : "—"}</td>
          <td class="num">${fmtInt(s.disk_iops_p95)}</td>
          <td class="num">${fmt(s.pgb_cl_waiting_mean, 1)}</td>
          <td class="mono notes-cell">${esc(note)}</td>
        </tr>`;
      }).join("")
    : '<tr><td colspan="11" class="empty-inline">No matching test verdicts.</td></tr>';

  const recent = timeline.slice(-60).reverse();
  if ($("eventsCount")) $("eventsCount").textContent = `${timeline.length} total`;
  $("checkpointsBody").innerHTML = recent.length
    ? recent.map((e) => {
        const m = e.metrics || {};
        const cpuStr = isNum(m.be_cpu) || isNum(m.db_cpu) ? `${fmt(m.be_cpu, 0)}% / ${fmt(m.db_cpu, 0)}% / ${fmt(m.lg_cpu, 0)}%` : "—";
        const goStr = isNum(m.go_rss_mib) ? `${fmt(m.go_rss_mib, 0)} MiB / ${fmtInt(m.goroutines)}` : "—";
        const dbStr = isNum(m.disk_iops) ? `${fmtInt(m.disk_iops)} / ${fmt(m.pgb_wait, 1)}` : "—";
        const obStr = isNum(m.outbox_pending) ? `${fmtInt(m.outbox_pending)} / ${fmt(m.outbox_age_s, 1)}s` : "—";
        const detail = e.verdict ? verdictPill(e.verdict) : esc(e.note || "—");
        return `<tr>
          <td class="mono" title="UTC ${esc(e.ts_utc)}">${fmtLocalTime(e.ts_utc)}</td>
          <td>${kindPill(e.kind)}</td>
          <td class="mono"><strong>${esc(e.test_id || "—")}</strong></td>
          <td class="num">${cpuStr}</td>
          <td class="num">${goStr}</td>
          <td class="num">${dbStr}</td>
          <td class="num">${obStr}</td>
          <td>${detail}</td>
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

applyTheme();
$("themeBtn")?.addEventListener("click", () => {
  applyTheme(document.documentElement.dataset.theme === "dark" ? "light" : "dark");
});
$("verdictFilters")?.addEventListener("click", (ev) => {
  const btn = ev.target.closest("button[data-filter]");
  if (!btn) return;
  activeFilter = btn.dataset.filter;
  document.querySelectorAll("#verdictFilters button").forEach((b) => b.classList.toggle("is-active", b === btn));
  if (lastData) render(lastData);
});
$("refreshBtn").addEventListener("click", load);
load();
setInterval(() => { if ($("autoRefresh").checked) load(); }, 60000);
