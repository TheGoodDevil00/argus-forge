import { escapeHtml } from "./format.js";
import { barChart, segmentedBar, timeSeriesChart } from "./charts.js";

const $ = (id) => document.getElementById(id);
const isNum = (v) => v !== null && v !== undefined && v !== "" && !Number.isNaN(Number(v));
const numOrNull = (v) => (isNum(v) ? Number(v) : null);
const fmt = (v, d = 1) => (isNum(v) ? Number(v).toFixed(d) : "—");
const fmtInt = (v) => (isNum(v) ? Math.round(Number(v)).toLocaleString() : "—");

const FAULT_TTR_BUDGET_S = {
  "E8-F2-PGKILL": 60,
  "E8-F9-CPU": 15,
};

let activeTab = "overview";
let activeFilter = "ALL";
let searchQuery = "";
let k6Op = "write";
let k6ShowRps = true;
let k6ShowMax = false;
let k6LogScale = false;
let lastData = null;
let finalBundle = null;
let pollTimer = null;
let demoMode = false;

function applyTheme(next) {
  const theme = next || localStorage.getItem("argus.theme") || "light";
  document.documentElement.dataset.theme = theme;
  document.documentElement.style.colorScheme = theme;
  localStorage.setItem("argus.theme", theme);
}

function setActiveTab(tab) {
  const valid = ["overview", "cluster", "verdicts"];
  activeTab = valid.includes(tab) ? tab : "overview";
  document.querySelectorAll(".gf-panel[data-panel]").forEach((panel) => {
    panel.hidden = panel.dataset.panel !== activeTab;
  });
  document.querySelectorAll("#viewTabs [data-tab]").forEach((btn) => {
    const active = btn.dataset.tab === activeTab;
    btn.classList.toggle("is-active", active);
    btn.setAttribute("aria-selected", String(active));
  });
  document.querySelectorAll("#railTabs [data-tab]").forEach((link) => {
    link.classList.toggle("is-active", link.dataset.tab === activeTab);
  });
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

function verdictTone(v) {
  const s = String(v || "").toUpperCase();
  if (s === "PASS") return "ok";
  if (s === "FAIL" || s === "HARD_FAIL") return "bad";
  if (s === "INVALID") return "warn";
  return "muted";
}

function verdictPill(v) {
  const s = String(v || "—").toUpperCase();
  return `<span class="pill pill-${verdictTone(s)}">${escapeHtml(s)}</span>`;
}

function kindPill(k) {
  const s = String(k || "—");
  const cls = s === "checkpoint" ? "pill-ok" : s === "verdict" ? "pill-info" : s === "teardown" || s === "final_bundle" ? "pill-warn" : "pill-muted";
  return `<span class="pill ${cls}">${escapeHtml(s)}</span>`;
}

function suiteOf(id) {
  const s = String(id || "").toUpperCase();
  if (s.startsWith("A") || s.startsWith("E1")) return "A";
  if (s.startsWith("E2")) return "B";
  if (s.startsWith("E3") || s.startsWith("E4") || s.startsWith("E5")) return "C";
  if (s.startsWith("E7") || s.startsWith("E8")) return "D";
  if (s.startsWith("E6")) return "E";
  return "";
}

function orderedVerdicts(latest, timeline) {
  const all = Object.values(latest.verdicts || {});
  const orderIndex = new Map();
  timeline.forEach((e, idx) => {
    if (e.kind === "verdict" && e.test_id) orderIndex.set(e.test_id, idx);
  });
  return all.sort(
    (a, b) => (orderIndex.get(a.id) ?? 9999) - (orderIndex.get(b.id) ?? 9999) || String(a.id).localeCompare(String(b.id))
  );
}

function filterVerdicts(verdicts) {
  const q = searchQuery.trim().toLowerCase();
  return verdicts.filter((v) => {
    if (activeFilter === "ISSUES" && v.verdict === "PASS") return false;
    if (activeFilter !== "ALL" && activeFilter !== "ISSUES" && suiteOf(v.id) !== activeFilter) return false;
    if (!q) return true;
    const hay = [v.id, v.profile, v.ruleset, v.verdict, ...(v.failed_criteria || []), ...(v.invalid_reasons || [])]
      .join(" ")
      .toLowerCase();
    return hay.includes(q);
  });
}

function renderKpis(latest, allVerdicts) {
  const st = latest.state || {};
  const live = latest.live || {};

  let pass = 0, fail = 0, invalid = 0, isoBreach = 0;
  let totalReqs = 0, totalFails = 0, totalEmails = 0;
  for (const v of allVerdicts) {
    if (v.verdict === "PASS") pass += 1;
    else if (v.verdict === "FAIL" || v.hard_fail) fail += 1;
    else if (v.verdict === "INVALID") invalid += 1;
    isoBreach += Number(v.isolation_breach) || 0;
    const w = v.aggregate_write || {};
    const r = v.aggregate_read || {};
    totalReqs += (Number(w.n) || 0) + (Number(r.n) || 0);
    totalFails += (Number(w.fail) || 0) + (Number(r.fail) || 0);
    totalEmails += Number(v.samplers?.mailpit_accepted_delta) || 0;
  }

  $("kpiPass").textContent = allVerdicts.length ? `${pass}/${allVerdicts.length}` : "—";
  $("kpiPassBar").innerHTML = segmentedBar(
    [
      { label: "PASS", value: pass, tone: "ok" },
      { label: "FAIL", value: fail, tone: "bad" },
      { label: "INVALID", value: invalid, tone: "warn" },
    ],
    { showLegend: false }
  );
  $("kpiPassFoot").textContent = allVerdicts.length
    ? `${fail} fail · ${invalid} invalid${isoBreach ? ` · ${isoBreach} iso breach` : ""}`
    : "Waiting for verdicts";

  $("kpiCeil").textContent = isNum(st.C) ? Number(st.C).toLocaleString(undefined, { maximumFractionDigits: 1 }) : "—";
  if (st.N_CAP) {
    $("kpiCeilFoot").textContent = `N_CAP ${st.N_CAP} ten @ ${fmtInt(st.R_CAP)} rps`;
  } else if (st.R_HIGH) {
    $("kpiCeilFoot").textContent = `R_HIGH ${fmtInt(st.R_HIGH)} · R_LOW ${fmtInt(st.R_LOW)} rps`;
  } else {
    $("kpiCeilFoot").textContent = "Pending calibration";
  }

  $("kpiK6Reqs").textContent = totalReqs
    ? (totalReqs >= 1e6 ? `${(totalReqs / 1e6).toFixed(2)}M` : fmtInt(totalReqs))
    : "—";
  const errPct = totalReqs ? ((totalFails / totalReqs) * 100).toFixed(3) : "0.000";
  $("kpiK6Foot").textContent = totalReqs
    ? `${fmtInt(totalFails)} err (${errPct}%) · ${fmtInt(totalEmails)} emails`
    : "0 failures · 0 emails";

  $("kpiCpu").textContent = isNum(live.be_cpu) || isNum(live.db_cpu)
    ? `${fmt(live.be_cpu, 0)}% / ${fmt(live.db_cpu, 0)}%`
    : "—";
  const outboxTxt = isNum(live.outbox_pending) ? fmtInt(live.outbox_pending) : "—";
  $("kpiCpuFoot").textContent = `Outbox: ${outboxTxt} · PgB wait: ${fmt(live.pgb_wait, 1)}`;
}

function renderK6Panels(filtered) {
  const withOp = filtered.filter((v) => {
    const agg = k6Op === "read" ? v.aggregate_read : v.aggregate_write;
    return agg && isNum(agg.p99);
  });

  const labels = withOp.map((v) => v.id);
  const tooltips = withOp.map((v) => {
    const a = k6Op === "read" ? v.aggregate_read : v.aggregate_write;
    const statuses = Object.entries(a.statuses || {}).map(([k, val]) => `${k}:${val}`).join(" ");
    return `${v.id} [${v.verdict}] · ${fmtInt(a.n)} reqs @ ${fmt(a.rps, 1)} rps · fail=${fmtInt(a.fail)} · p50=${fmt(a.p50, 2)} p95=${fmt(a.p95, 2)} p99=${fmt(a.p99, 2)} max=${fmt(a.max, 1)} ms${statuses ? ` · ${statuses}` : ""}`;
  });

  const toneColor = (idx) => {
    const vd = withOp[idx]?.verdict;
    return vd === "FAIL" ? "var(--red)" : vd === "INVALID" ? "var(--amber)" : "var(--green)";
  };

  const series = [
    { name: "p50 (ms)", color: "var(--green)", values: withOp.map((v) => numOrNull((k6Op === "read" ? v.aggregate_read : v.aggregate_write)?.p50)), width: 1.8 },
    { name: "p95 (ms)", color: "var(--blue)", values: withOp.map((v) => numOrNull((k6Op === "read" ? v.aggregate_read : v.aggregate_write)?.p95)), width: 1.8 },
    { name: "p99 (ms)", color: "var(--red)", values: withOp.map((v) => numOrNull((k6Op === "read" ? v.aggregate_read : v.aggregate_write)?.p99)), width: 2.2, pointColor: toneColor },
  ];
  if (k6ShowMax) {
    series.push({ name: "max (ms)", color: "var(--amber)", dashed: true, values: withOp.map((v) => numOrNull((k6Op === "read" ? v.aggregate_read : v.aggregate_write)?.max)), width: 1.4 });
  }
  if (k6ShowRps) {
    series.push({ name: "RPS (right)", color: "var(--accent)", axis: "right", dashed: true, values: withOp.map((v) => numOrNull((k6Op === "read" ? v.aggregate_read : v.aggregate_write)?.rps)), width: 1.6 });
  }

  $("k6LatencyChart").innerHTML = timeSeriesChart({
    labels,
    tooltips,
    leftAxis: { min: k6LogScale ? 0.5 : 0, unit: "ms", log: k6LogScale },
    rightAxis: k6ShowRps ? { min: 0, unit: " rps" } : null,
    thresholds: [{ value: k6Op === "read" ? 50 : 100, label: `SLO p99 (${k6Op === "read" ? 50 : 100}ms)`, color: "var(--red)" }],
    series,
    emptyText: `No ${k6Op} k6 percentile samples match the active filter.`,
  });

  $("scorecardMeta").textContent = `${filtered.length} test${filtered.length === 1 ? "" : "s"}`;
  const suites = ["A", "B", "C", "D", "E"];
  const suiteItems = suites
    .map((s) => {
      const list = filtered.filter((v) => suiteOf(v.id) === s);
      if (!list.length) return null;
      const p = list.filter((v) => v.verdict === "PASS").length;
      const f = list.filter((v) => v.verdict === "FAIL" || v.hard_fail).length;
      const inv = list.filter((v) => v.verdict === "INVALID").length;
      return {
        label: `Suite ${s}`,
        value: p,
        limit: list.length,
        tone: f > 0 ? "amber" : inv > 0 ? "info" : "green",
        display: `${p}/${list.length} PASS`,
        tip: `Suite ${s}: ${p} PASS, ${f} FAIL, ${inv} INVALID (${list.length} total)`,
      };
    })
    .filter(Boolean);

  $("suiteScorecard").innerHTML = barChart({
    items: suiteItems,
    max: Math.max(1, ...suiteItems.map((it) => it.limit)),
    emptyText: "No suite verdicts in current filter.",
  });

  const statusTotals = { ok2xx: 0, rate429: 0, err4xx5xx: 0, net0: 0 };
  for (const v of filtered) {
    for (const agg of [v.aggregate_write, v.aggregate_read]) {
      if (!agg || !agg.statuses) continue;
      for (const [code, cnt] of Object.entries(agg.statuses)) {
        const n = Number(cnt) || 0;
        const c = Number(code);
        if (code === "0" || !Number.isFinite(c)) statusTotals.net0 += n;
        else if (c >= 200 && c < 300) statusTotals.ok2xx += n;
        else if (c === 429) statusTotals.rate429 += n;
        else statusTotals.err4xx5xx += n;
      }
    }
  }

  $("statusMixBar").innerHTML = segmentedBar([
    { label: "2xx OK", value: statusTotals.ok2xx, tone: "ok" },
    { label: "429 Limit", value: statusTotals.rate429, tone: "warn" },
    { label: "4xx/5xx", value: statusTotals.err4xx5xx, tone: "bad" },
    { label: "Net/0", value: statusTotals.net0, tone: "bad" },
  ]);
}

function renderResourceAndFaultPanels(filtered) {
  const withSamp = filtered.filter((v) => v.samplers && isNum(v.samplers.db_cpu_mean));
  const labels = withSamp.map((v) => v.id);
  const cpuTips = withSamp.map((v) => {
    const s = v.samplers;
    return `${v.id} · BE ${fmt(s.backend_cpu_mean)}% · DB ${fmt(s.db_cpu_mean)}% · IOwait ${fmt(s.db_iowait_mean)}% · Disk util ${fmt(s.disk_util_mean)}% · LG ${fmt(s.loadgen_cpu_mean)}%`;
  });

  $("clusterCpuChart").innerHTML = timeSeriesChart({
    labels,
    tooltips: cpuTips,
    leftAxis: { min: 0, max: 100, unit: "%" },
    thresholds: [
      { value: 80, label: "CPU 80%", color: "var(--amber)" },
      { value: 15, label: "IOwait 15%", color: "var(--red)" },
    ],
    series: [
      { name: "BE CPU%", color: "var(--blue)", values: withSamp.map((v) => numOrNull(v.samplers.backend_cpu_mean)), width: 1.9 },
      { name: "DB CPU%", color: "var(--green)", values: withSamp.map((v) => numOrNull(v.samplers.db_cpu_mean)), width: 2.0 },
      { name: "DB IOwait%", color: "var(--red)", values: withSamp.map((v) => numOrNull(v.samplers.db_iowait_mean)), width: 1.8 },
    ],
    emptyText: "Waiting for sampler-backed test verdicts.",
  });

  const rtTips = withSamp.map((v) => {
    const s = v.samplers;
    return `${v.id} · RSS ${fmt(s.backend_rss_mib_first)} -> ${fmt(s.backend_rss_mib_last)} (max ${fmt(s.backend_rss_mib_max)}) MiB · GR ${fmtInt(s.goroutines_first)} -> ${fmtInt(s.goroutines_last)} · FDs ${fmtInt(s.fds_max)}`;
  });

  $("runtimeChart").innerHTML = timeSeriesChart({
    labels,
    tooltips: rtTips,
    leftAxis: { min: 0, unit: "M" },
    rightAxis: { min: 0, unit: "" },
    series: [
      { name: "RSS Max (MiB)", color: "var(--accent)", fill: true, values: withSamp.map((v) => numOrNull(v.samplers.backend_rss_mib_max)), width: 2.0 },
      { name: "Goroutines (right)", color: "var(--blue)", axis: "right", values: withSamp.map((v) => numOrNull(v.samplers.goroutines_last)), width: 1.8 },
    ],
    emptyText: "Waiting for Go runtime sampler metrics.",
  });

  const stTips = withSamp.map((v) => {
    const s = v.samplers;
    return `${v.id} · IOPS p95=${fmtInt(s.disk_iops_p95)} · Outbox end=${fmtInt(s.outbox_pending_end)} · PgB wait=${fmt(s.pgb_cl_waiting_mean, 2)}`;
  });

  $("storageChart").innerHTML = timeSeriesChart({
    labels,
    tooltips: stTips,
    leftAxis: { min: 0, unit: "" },
    rightAxis: { min: 0, unit: "" },
    thresholds: [{ value: 2400, label: "IOPS p95 SLO (2.4k)", color: "var(--amber)" }],
    series: [
      { name: "Disk IOPS p95", color: "var(--blue)", values: withSamp.map((v) => numOrNull(v.samplers.disk_iops_p95)), width: 2.0 },
      { name: "Outbox End (right)", color: "var(--red)", axis: "right", values: withSamp.map((v) => numOrNull(v.samplers.outbox_pending_end)), width: 1.8 },
      { name: "PgB Wait (right)", color: "var(--green)", axis: "right", dashed: true, values: withSamp.map((v) => numOrNull(v.samplers.pgb_cl_waiting_mean)), width: 1.6 },
    ],
    emptyText: "Waiting for Postgres & disk sampler metrics.",
  });

  const faultRuns = filtered.filter((v) => String(v.id || "").startsWith("E8-") || v.extra?.recovery);
  $("faultMeta").textContent = `${faultRuns.length} fault run${faultRuns.length === 1 ? "" : "s"}`;
  const faultItems = faultRuns.map((v) => {
    const ttr = Number(v.extra?.recovery?.ttr_s);
    const budget = FAULT_TTR_BUDGET_S[v.id] ?? 30;
    const fails = Number(v.aggregate_write?.fail) || 0;
    const validTtr = Number.isFinite(ttr);
    return {
      label: v.id,
      value: validTtr ? ttr : 0,
      limit: budget,
      tone: v.verdict === "PASS" ? "green" : "red",
      display: validTtr ? `${ttr.toFixed(1)}s / ${budget}s` : v.verdict,
      tip: `${v.id} [${v.verdict}] · TTR=${validTtr ? `${ttr}s` : "—"} (SLO <= ${budget}s) · failed reqs=${fails} · p99=${fmt(v.aggregate_write?.p99, 2)}ms`,
    };
  });

  $("faultTtrChart").innerHTML = barChart({
    items: faultItems,
    unit: "s",
    emptyText: "Pending Suite D fault-injection runs (E8-*).",
  });
}

function renderTrend(timeline) {
  const pts = timeline.filter((e) => e.metrics && (isNum(e.metrics.be_cpu) || isNum(e.metrics.db_cpu) || isNum(e.metrics.w_p99)));
  $("timelineCount").textContent = `${pts.length} point${pts.length === 1 ? "" : "s"}`;
  $("trendChart").innerHTML = timeSeriesChart({
    labels: pts.map((p) => p.test_id || fmtLocalTime(p.ts_utc)),
    tooltips: pts.map((p) => `${p.test_id || p.kind} @ ${fmtLocalTime(p.ts_utc)} · BE ${fmt(p.metrics.be_cpu)}% · DB ${fmt(p.metrics.db_cpu)}% · LG ${fmt(p.metrics.lg_cpu)}% · W p99 ${fmt(p.metrics.w_p99)}ms`),
    leftAxis: { min: 0, max: 100, unit: "%" },
    rightAxis: { min: 0, unit: "ms" },
    thresholds: [{ value: 80, label: "80% CPU", color: "var(--amber)" }],
    series: [
      { name: "BE CPU%", color: "var(--blue)", values: pts.map((p) => numOrNull(p.metrics.be_cpu)), width: 2 },
      { name: "DB CPU%", color: "var(--green)", values: pts.map((p) => numOrNull(p.metrics.db_cpu)), width: 2 },
      { name: "Write p99 (right)", color: "var(--red)", axis: "right", dashed: true, values: pts.map((p) => numOrNull(p.metrics.w_p99)), width: 1.8 },
    ],
    emptyText: "Waiting for the first sampler-backed checkpoint or test verdict (A03+).",
  });
}

function openVerdictInspector(v) {
  if (!v) return;
  const w = v.aggregate_write || {};
  const r = v.aggregate_read || {};
  const s = v.samplers || {};
  const rec = v.extra?.recovery;
  $("testDetailEyebrow").textContent = `${v.ruleset || "test"} · Profile ${v.profile || "—"}`;
  $("testDetailTitle").textContent = `${v.id} (${v.verdict})`;
  $("testDetailBody").innerHTML = `
    <div class="detail-grid">
      <div><span>Write RPS / Reqs</span><strong>${fmt(w.rps, 1)} rps · ${fmtInt(w.n)}</strong></div>
      <div><span>Write Fail / Isol</span><strong>${fmtInt(w.fail)} fail · ${fmtInt(v.isolation_breach)} breach</strong></div>
      <div><span>Write p50 / p95 / p99</span><strong>${fmt(w.p50, 2)} / ${fmt(w.p95, 2)} / ${fmt(w.p99, 2)} ms</strong></div>
      <div><span>Write p999 / Max</span><strong>${fmt(w.p999, 2)} / ${fmt(w.max, 2)} ms</strong></div>
      <div><span>Read p99 / RPS</span><strong>${isNum(r.p99) ? `${fmt(r.p99, 2)} ms · ${fmt(r.rps, 1)} rps` : "—"}</strong></div>
      <div><span>CPU (BE / DB / LG)</span><strong>${fmt(s.backend_cpu_mean)}% / ${fmt(s.db_cpu_mean)}% / ${fmt(s.loadgen_cpu_mean)}%</strong></div>
      <div><span>DB IOwait / Disk Util</span><strong>${fmt(s.db_iowait_mean)}% / ${fmt(s.disk_util_mean)}%</strong></div>
      <div><span>Disk IOPS p95 / w_await</span><strong>${fmtInt(s.disk_iops_p95)} / ${fmt(s.disk_w_await_mean, 2)} ms</strong></div>
      <div><span>Go RSS (first -> last / max)</span><strong>${fmt(s.backend_rss_mib_first)} -> ${fmt(s.backend_rss_mib_last)} (max ${fmt(s.backend_rss_mib_max)}) MiB</strong></div>
      <div><span>Goroutines / FDs Max</span><strong>${fmtInt(s.goroutines_first)} -> ${fmtInt(s.goroutines_last)} · ${fmtInt(s.fds_max)} FDs</strong></div>
      <div><span>Outbox (Start -> End)</span><strong>${fmtInt(s.outbox_pending_start)} -> ${fmtInt(s.outbox_pending_end)} (${fmtInt(s.mailpit_accepted_delta)} mail)</strong></div>
      <div><span>PgB Wait / Recovery TTR</span><strong>${fmt(s.pgb_cl_waiting_mean, 2)} · ${rec?.ttr_s != null ? `${rec.ttr_s}s` : "—"}</strong></div>
    </div>
    ${(v.failed_criteria?.length || v.invalid_reasons?.length)
      ? `<p class="hint" style="color:var(--red)"><strong>Issues:</strong> ${escapeHtml([...(v.failed_criteria || []), ...(v.invalid_reasons || [])].join(" | "))}</p>`
      : ""}
    <p class="detail-subhead">Raw verdict JSON</p>
    <pre class="detail-json">${escapeHtml(JSON.stringify(v, null, 2))}</pre>`;
  const dlg = $("testDetailDialog");
  if (typeof dlg.showModal === "function") dlg.showModal();
  else dlg.setAttribute("open", "");
}

function render(data) {
  lastData = data;
  const latest = data.latest || {};
  const timeline = data.timeline || [];
  const st = latest.state || {};
  const status = latest.status || "IDLE";

  const chipState = status === "RUNNING" || status === "COMPLETED" ? "healthy"
    : status === "PARTIAL_SPEND_LIMIT" ? "degraded"
    : status === "HARD_FAIL" || status === "FAILED" ? "unreachable" : "unknown";
  $("campaignStatus").textContent = st.stack ? `${status} · ${st.stack}` : status;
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

  if (latest.final_ready && $("finalBundleBtn")) {
    $("finalBundleBtn").hidden = false;
  }

  const act = latest.active;
  $("activeLine").textContent = act
    ? `Suite ${act.suite || "—"} · Last completed: ${act.test_id || "—"} (${act.last_verdict || act.note || "running"})${st.current_profile ? ` · Profile ${st.current_profile}` : ""}`
    : "No active test running.";

  const allVerdicts = orderedVerdicts(latest, timeline);
  const filtered = filterVerdicts(allVerdicts);

  if ($("verdictsTabBadge")) $("verdictsTabBadge").textContent = String(filtered.length);

  renderKpis(latest, allVerdicts);
  renderK6Panels(filtered);
  renderResourceAndFaultPanels(filtered);
  renderTrend(timeline);

  const passCount = filtered.filter((v) => v.verdict === "PASS").length;
  $("verdictCount").textContent = `${filtered.length} shown · ${passCount}/${allVerdicts.length} PASS`;
  $("verdictsBody").innerHTML = filtered.length
    ? filtered.map((v) => {
        const w = v.aggregate_write || {}, r = v.aggregate_read || {}, s = v.samplers || {};
        const note = (v.failed_criteria || []).slice(0, 2).join("; ")
          || (v.invalid_reasons || []).join("; ")
          || (v.extra?.recovery?.ttr_s != null ? `TTR ${v.extra.recovery.ttr_s}s` : "")
          || (v.calibration ? `c128 ${fmt(v.calibration.c128_rps, 1)} rps` : "ok");
        const latCell = isNum(w.p50) || isNum(w.p99) ? `${fmt(w.p50, 1)} / ${fmt(w.p99, 1)} ms` : "—";
        const cpuCell = isNum(s.backend_cpu_mean) ? `${fmt(s.backend_cpu_mean, 0)}% / ${fmt(s.db_cpu_mean, 0)}%` : "—";
        return `<tr class="gf-clickable-row" data-test-id="${escapeHtml(v.id)}">
          <td class="mono"><strong>${escapeHtml(v.id)}</strong></td>
          <td>${v.profile ? `<span class="pill pill-info">${escapeHtml(v.profile)}</span>` : "—"}</td>
          <td>${verdictPill(v.verdict)}</td>
          <td class="num">${isNum(w.rps) ? fmt(w.rps, 1) : "—"}</td>
          <td class="num">${latCell}</td>
          <td class="num">${isNum(r.p99) ? `${fmt(r.p99, 1)} ms` : "—"}</td>
          <td class="num">${cpuCell}</td>
          <td class="mono notes-cell">${escapeHtml(note)}</td>
        </tr>`;
      }).join("")
    : '<tr><td colspan="8" class="empty-inline">No matching test verdicts.</td></tr>';

  const recent = timeline.slice(-60).reverse();
  if ($("eventsCount")) $("eventsCount").textContent = `${timeline.length} total`;
  $("checkpointsBody").innerHTML = recent.length
    ? recent.map((e) => {
        const m = e.metrics || {};
        const cpuStr = isNum(m.be_cpu) || isNum(m.db_cpu) ? `${fmt(m.be_cpu, 0)}% / ${fmt(m.db_cpu, 0)}%` : "—";
        const sysStr = isNum(m.go_rss_mib) || isNum(m.disk_iops)
          ? `${fmt(m.go_rss_mib, 0)}M / ${fmtInt(m.disk_iops)}`
          : "—";
        const outboxPart = isNum(m.outbox_pending) ? `Outbox ${fmtInt(m.outbox_pending)}` : "";
        const detail = e.verdict
          ? `${verdictPill(e.verdict)}${outboxPart ? ` <span class="muted mono">${escapeHtml(outboxPart)}</span>` : ""}`
          : escapeHtml([outboxPart, e.note].filter(Boolean).join(" · ") || "—");
        return `<tr>
          <td class="mono" title="UTC ${escapeHtml(e.ts_utc)}">${fmtLocalTime(e.ts_utc)}</td>
          <td>${kindPill(e.kind)}</td>
          <td class="mono"><strong>${escapeHtml(e.test_id || "—")}</strong></td>
          <td class="num">${cpuStr}</td>
          <td class="num">${sysStr}</td>
          <td>${detail}</td>
        </tr>`;
      }).join("")
    : '<tr><td colspan="6" class="empty-inline">No checkpoints received yet.</td></tr>';
}

function buildDemoData() {
  const mk = (id, profile, ruleset, verdict, wRps, wP50, wP95, wP99, wMax, beCpu, dbCpu, iow, rss0, rss1, fail = 0, extra = {}, fc = [], ir = []) => ({
    id, profile, ruleset, verdict, hard_fail: false, isolation_breach: 0, failed_criteria: fc, invalid_reasons: ir,
    aggregate_write: { n: Math.round(wRps * 300), fail, rps: wRps, p50: wP50, p95: wP95, p99: wP99, p999: wP99 * 1.4, max: wMax, statuses: { 201: Math.round(wRps * 300) - fail, ...(fail ? { 0: fail } : {}) } },
    samplers: { backend_cpu_mean: beCpu, db_cpu_mean: dbCpu, db_iowait_mean: iow, loadgen_cpu_mean: 12, disk_util_mean: iow * 2.1, disk_iops_p95: Math.round(wRps * 1.4), backend_rss_mib_first: rss0, backend_rss_mib_last: rss1, backend_rss_mib_max: Math.max(rss0, rss1), goroutines_first: 38, goroutines_last: 39, fds_max: 96, pgb_cl_waiting_mean: 0, outbox_pending_end: 0, mailpit_accepted_delta: 24000 },
    extra,
  });
  const verdicts = {
    "A03": mk("A03", "P0", "parity_spike", "PASS", 710, 2.4, 34.2, 46.9, 83.2, 13.9, 73.4, 28.1, 124, 159),
    "E1-N1000": mk("E1-N1000", "P1", "overhead", "PASS", 3790.4, 7.1, 46.9, 64.2, 143.4, 19.5, 92.1, 16.0, 136, 148),
    "E2T-100": mk("E2T-100", "P2", "capacity", "PASS", 250, 1.9, 2.7, 3.4, 12.1, 4.1, 19.2, 13.8, 72, 78),
    "E2F-N020": mk("E2F-N020", "P2", "capacity", "FAIL", 500, 2.0, 2.7, 4.0, 25.5, 6.2, 34.5, 26.5, 81, 88, 0, {}, ["RES-IOW:26.52"]),
    "E3-FLOOD-P2": mk("E3-FLOOD-P2", "P2", "noisy", "PASS", 150, 2.1, 2.7, 3.8, 18.0, 3.5, 18.1, 8.2, 74, 79),
    "E7-CHURN": mk("E7-CHURN", "P2", "churn", "FAIL", 150, 2.1, 2.6, 3.3, 32.6, 3.6, 20.2, 8.1, 49.9, 111.9, 0, {}, ["CHURN-RSS:1.243"]),
    "E8-F2-PGKILL": mk("E8-F2-PGKILL", "P2F", "failure", "PASS", 150, 2.1, 2.7, 3.3, 412, 2.1, 15.0, 9.4, 76, 79, 2253, { recovery: { ttr_s: 9.3 } }),
    "E8-F7-GOKILL": mk("E8-F7-GOKILL", "P2F", "failure", "PASS", 150, 2.1, 2.7, 3.3, 29.9, 1.9, 14.2, 8.9, 77.5, 65.9, 47, { recovery: { ttr_s: 8.8 } }),
  };
  const now = Date.now();
  const timeline = Object.values(verdicts).map((v, i) => ({
    ts_utc: new Date(now - (8 - i) * 1800000).toISOString(),
    kind: "verdict",
    test_id: v.id,
    suite: suiteOf(v.id),
    verdict: v.verdict,
    metrics: { be_cpu: v.samplers.backend_cpu_mean, db_cpu: v.samplers.db_cpu_mean, lg_cpu: v.samplers.loadgen_cpu_mean, go_rss_mib: v.samplers.backend_rss_mib_max, goroutines: v.samplers.goroutines_last, disk_iops: v.samplers.disk_iops_p95, pgb_wait: 0, outbox_pending: 0, outbox_age_s: 0, w_p99: v.aggregate_write.p99 },
  }));
  return {
    latest: {
      status: "RUNNING",
      updated_at: new Date(now - 35000).toISOString(),
      failsafe_epoch: Math.round(now / 1000) + 42000,
      state: { stack: "argus-go-tenancy", C: 7589.5, R_HIGH: 3800, R_LOW: 1500, N_CAP: 10, R_CAP: 250, limiting_criterion: "RES-IOW:26.52", current_profile: "P2F", current_image: "tenancy" },
      active: { test_id: "E8-F7-GOKILL", suite: "D", last_verdict: "PASS" },
      live: { be_cpu: 1.9, db_cpu: 14.2, lg_cpu: 3.9, go_rss_mib: 65.9, goroutines: 39, disk_iops: 392, pgb_wait: 0, outbox_pending: 1, outbox_age_s: 0 },
      verdicts,
    },
    timeline,
  };
}

async function load() {
  if (demoMode) {
    render(buildDemoData());
    return;
  }
  try {
    const r = await fetch("/api/tenancy/summary", { cache: "no-store" });
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    const payload = await r.json();
    render(payload);
    if (payload?.latest?.final_ready && !finalBundle) {
      fetch("/api/tenancy/final", { cache: "no-store" })
        .then((res) => (res.ok ? res.json() : null))
        .then((b) => { if (b && b.ready) finalBundle = b; })
        .catch(() => {});
    }
  } catch (err) {
    $("lastSync").textContent = `Fetch error: ${err.message}`;
  }
}

function schedulePoll() {
  if (pollTimer) clearInterval(pollTimer);
  pollTimer = null;
  const interval = Number($("refreshInterval")?.value || 0);
  if (!interval) return;
  pollTimer = setInterval(() => {
    if (!document.hidden) load();
  }, interval);
}

applyTheme();
demoMode = new URLSearchParams(location.search).get("demo") === "1";
if (demoMode && $("demoBanner")) $("demoBanner").hidden = false;

$("themeBtn")?.addEventListener("click", () => {
  applyTheme(document.documentElement.dataset.theme === "dark" ? "light" : "dark");
});

$("viewTabs")?.addEventListener("click", (ev) => {
  const btn = ev.target.closest("[data-tab]");
  if (!btn) return;
  setActiveTab(btn.dataset.tab);
});

$("railTabs")?.addEventListener("click", (ev) => {
  const link = ev.target.closest("[data-tab]");
  if (!link) return;
  ev.preventDefault();
  setActiveTab(link.dataset.tab);
});

$("suiteFilter")?.addEventListener("change", (ev) => {
  activeFilter = ev.target.value || "ALL";
  if (lastData) render(lastData);
});

$("verdictSearch")?.addEventListener("input", (ev) => {
  searchQuery = ev.target.value || "";
  if (lastData) render(lastData);
});

$("k6OpToggle")?.addEventListener("click", (ev) => {
  const btn = ev.target.closest("button[data-op]");
  if (!btn) return;
  k6Op = btn.dataset.op;
  document.querySelectorAll("#k6OpToggle button").forEach((b) => b.classList.toggle("is-active", b === btn));
  if (lastData) render(lastData);
});

$("k6RpsToggle")?.addEventListener("click", () => {
  k6ShowRps = !k6ShowRps;
  $("k6RpsToggle").classList.toggle("is-active", k6ShowRps);
  $("k6RpsToggle").setAttribute("aria-pressed", String(k6ShowRps));
  if (lastData) render(lastData);
});

$("k6MaxToggle")?.addEventListener("click", () => {
  k6ShowMax = !k6ShowMax;
  $("k6MaxToggle").classList.toggle("is-active", k6ShowMax);
  $("k6MaxToggle").setAttribute("aria-pressed", String(k6ShowMax));
  if (lastData) render(lastData);
});

$("k6ScaleToggle")?.addEventListener("click", () => {
  k6LogScale = !k6LogScale;
  $("k6ScaleToggle").classList.toggle("is-active", k6LogScale);
  $("k6ScaleToggle").setAttribute("aria-pressed", String(k6LogScale));
  if (lastData) render(lastData);
});

$("verdictsBody")?.addEventListener("click", (ev) => {
  const row = ev.target.closest("[data-test-id]");
  if (!row || !lastData) return;
  const v = lastData.latest?.verdicts?.[row.dataset.testId];
  if (v) openVerdictInspector(v);
});

$("closeTestDetailBtn")?.addEventListener("click", () => $("testDetailDialog")?.close());
$("testDetailDialog")?.addEventListener("click", (ev) => {
  if (ev.target === $("testDetailDialog")) $("testDetailDialog").close();
});

$("finalBundleBtn")?.addEventListener("click", async () => {
  if (!finalBundle) {
    try {
      const r = await fetch("/api/tenancy/final", { cache: "no-store" });
      if (r.ok) finalBundle = await r.json();
    } catch {
      return;
    }
  }
  if (!finalBundle) return;
  $("testDetailEyebrow").textContent = "Campaign Archive";
  $("testDetailTitle").textContent = "Final Bundle";
  $("testDetailBody").innerHTML = `<pre class="detail-json">${escapeHtml(JSON.stringify(finalBundle, null, 2))}</pre>`;
  $("testDetailDialog")?.showModal?.();
});

$("refreshBtn")?.addEventListener("click", load);
$("refreshInterval")?.addEventListener("change", schedulePoll);

setActiveTab("overview");
load();
schedulePoll();
