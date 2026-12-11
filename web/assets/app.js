import { loadConfig, resolveSettings } from "./config.js";
import { ApiClient, makeRequestId } from "./api.js";
import { loadOrders, saveOrders, clearOrders, loadSettings, saveSettings, loadTheme, saveTheme } from "./store.js";
import {
  escapeHtml, clamp, ms, msNumber, bytes, timeOfDay, relativeTime, percentile, average,
  statusTone, httpTone, pill, cacheLabel, cacheTone, shortId,
} from "./format.js";
import { sparkline, barChart, segmentedBar } from "./charts.js";

const $ = (selector, root = document) => root.querySelector(selector);
const $$ = (selector, root = document) => Array.from(root.querySelectorAll(selector));

const ICONS = {
  moon: `<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M20.5 14.2A8.5 8.5 0 1 1 9.8 3.5a6.6 6.6 0 0 0 10.7 10.7Z"/></svg>`,
  sun: `<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"><circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/></svg>`,
};

const state = {
  config: null,
  settings: null,
  api: null,
  orders: [],
  requests: [],
  health: { status: "unknown", latency: null, checkedAt: null, payload: null, error: null, statusCode: null, busy: false },
  edge: null,
  pageTiming: null,
  lastResponse: null,
  busy: false,
  demo: false,
  filter: "",
  healthTimer: null,
  theme: "light",
};

async function init() {
  state.config = await loadConfig();
  state.settings = resolveSettings(state.config, loadSettings(), location.search);
  state.orders = loadOrders().map((order) => ({
    ...order,
    apiBaseUrl: order.apiBaseUrl || state.settings.apiBaseUrl,
  }));
  state.api = new ApiClient({ getSettings: () => state.settings, getConfig: () => state.config });
  state.demo = new URLSearchParams(location.search).get("demo") === "1" || Boolean(state.config.demoMode);

  applyBranding();
  initTheme();
  populateOrderForm();
  populateSettingsForm();
  bindEvents();
  capturePageTiming();
  renderAll();

  if (document.readyState !== "complete") {
    window.addEventListener("load", () => {
      capturePageTiming();
      renderEdge();
    }, { once: true });
  }

  if (state.demo) {
    const exit = $("#demoBanner a");
    if (exit) exit.href = location.pathname;
    loadDemo();
    return;
  }

  if (location.protocol === "file:") {
    $("#fileBanner").hidden = false;
    return;
  }

  checkHealth({ silent: true });
  probeEdge({ silent: true });
  probeTenancyPulse();
  if (state.settings.listPath) loadOrderList({ silent: true });
  scheduleHealth();
}

function applyBranding() {
  const brand = state.config.brand || {};
  const name = brand.name || "Argus Forge";
  const product = brand.product || "Edge Console";
  document.title = `${name} · ${product}`;
  const strong = $(".brand-text strong");
  const small = $(".brand-text small");
  if (strong) strong.textContent = name;
  if (small) small.textContent = product;
  $(".brand")?.setAttribute("aria-label", `${name} ${product} home`);
}

function initTheme() {
  const saved = loadTheme();
  const system = typeof matchMedia === "function" && matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light";
  applyTheme(saved === "dark" || saved === "light" ? saved : system);
  $("#themeBtn").addEventListener("click", () => {
    applyTheme(state.theme === "dark" ? "light" : "dark");
  });
}

function applyTheme(theme) {
  state.theme = theme;
  document.documentElement.dataset.theme = theme;
  document.documentElement.style.colorScheme = theme;
  const button = $("#themeBtn");
  if (button) {
    button.innerHTML = theme === "dark" ? ICONS.sun : ICONS.moon;
    button.setAttribute("aria-label", theme === "dark" ? "Switch to light theme" : "Switch to dark theme");
    button.title = button.getAttribute("aria-label");
  }
  saveTheme(theme);
}

function populateOrderForm() {
  const config = state.config;
  const options = Array.isArray(config.skuOptions) && config.skuOptions.length
    ? config.skuOptions
    : ["plan-0"];
  const select = $("#sku");
  select.innerHTML = options.map((sku) => `<option value="${escapeHtml(sku)}">${escapeHtml(sku)}</option>`).join("")
    + `<option value="__custom">Custom SKU…</option>`;
  select.value = options.includes(config.defaultSku) ? config.defaultSku : options[0];

  if (!config.sendEmail || config.sendEmail.enabled === false) {
    $("#sendEmailRow").hidden = true;
  } else {
    $("#sendEmail").checked = Boolean(config.sendEmail.default);
  }

  $("#endpointOrders").textContent = config.orders.createPath || "/orders";
  $("#endpointHealth").textContent = config.health.path || "/healthz";
  $("#edgePath").textContent = config.edgeProbePath || "./index.html";
  renderConnectionLabels();
}

function populateSettingsForm() {
  $("#setApi").value = state.settings.apiBaseUrl || "";
  $("#setTimeout").value = state.settings.requestTimeoutMs;
  $("#setPoll").value = state.settings.healthPollMs;
  $("#setListPath").value = state.settings.listPath || "";
}

function renderConnectionLabels() {
  const base = state.settings?.apiBaseUrl || "/api";
  $("#railApi").textContent = base;
  $("#footApi").textContent = `API ${base}`;
  $("#apiChip").title = `API base ${base}. Click to re-check health.`;
}

function bindEvents() {
  $("#orderForm").addEventListener("submit", submitOrders);
  $("#sku").addEventListener("change", () => {
    const custom = $("#sku").value === "__custom";
    $("#customSkuField").hidden = !custom;
    if (custom) $("#customSku").focus();
  });

  $("#settingsBtn").addEventListener("click", openSettings);
  $("#settingsBtnTop").addEventListener("click", openSettings);
  $("#closeSettingsBtn").addEventListener("click", () => $("#settingsDialog").close());
  $("#settingsForm").addEventListener("submit", saveSettingsFromForm);
  $("#resetSettingsBtn").addEventListener("click", resetSettings);
  $("#testSettingsBtn").addEventListener("click", testSettings);
  $("#demoBtn").addEventListener("click", () => {
    const url = new URL(location.href);
    url.searchParams.set("demo", "1");
    location.href = url.toString();
  });

  $("#healthBtn").addEventListener("click", () => checkHealth({ silent: false }));
  $("#apiChip").addEventListener("click", () => checkHealth({ silent: false }));
  $("#probeBtn").addEventListener("click", () => probeEdge({ silent: false }));
  $("#probeBtn2").addEventListener("click", () => probeEdge({ silent: false }));
  $("#copyResponseBtn").addEventListener("click", copyLastResponse);

  $("#orderSearch").addEventListener("input", (event) => {
    state.filter = event.target.value.trim().toLowerCase();
    renderOrders();
  });
  $("#clearOrdersBtn").addEventListener("click", clearOrderHistory);
  $("#exportBtn").addEventListener("click", exportSession);
  $("#ordersBody").addEventListener("click", handleOrderAction);
  $("#requestsBody").addEventListener("click", handleRequestAction);
  $("#closeDetailBtn").addEventListener("click", () => $("#detailDialog").close());

  for (const dialog of $$("dialog")) {
    dialog.addEventListener("click", (event) => {
      if (event.target === dialog) dialog.close();
    });
  }

  $$("[data-nav]").forEach((link) => {
    link.addEventListener("click", () => {
      $$("[data-nav]").forEach((item) => item.classList.toggle("is-active", item === link));
    });
  });

  document.addEventListener("visibilitychange", () => {
    if (!document.hidden && !state.demo) {
      checkHealth({ silent: true });
      scheduleHealth();
    }
  });
}

function capturePageTiming() {
  try {
    const nav = performance.getEntriesByType("navigation")[0];
    if (!nav) return;
    state.pageTiming = {
      ttfb: nav.responseStart > 0 ? nav.responseStart : null,
      domReady: nav.domContentLoadedEventEnd || null,
      load: nav.loadEventEnd || null,
      transferSize: nav.transferSize || null,
    };
  } catch {
    state.pageTiming = null;
  }
}

function apiRequests() {
  return state.requests.filter((request) => request.kind !== "asset");
}

function renderAll() {
  renderKpis();
  renderPerf();
  renderTelemetryBreakdown();
  renderOrders();
  renderHealth();
  renderEdge();
  renderRequests();
  renderLastResponse();
  renderApiChip();
  renderConnectionLabels();
}

function setMetric(valueEl, unitEl, value, unit) {
  const n = value == null || !Number.isFinite(Number(value)) ? null : String(value);
  valueEl.textContent = n == null ? "—" : n;
  unitEl.hidden = n == null;
  unitEl.textContent = unit;
}

function renderKpis() {
  const orders = state.orders;
  const replays = orders.reduce((sum, order) => sum + (Number(order.replays) || 0), 0);
  $("#kpiOrders").textContent = String(orders.length);
  $("#kpiOrdersFoot").textContent = orders.length
    ? `${replays} replay${replays === 1 ? "" : "s"} · ${state.demo ? "demo preview" : "captured in this browser"}`
    : "No responses yet";

  const requests = apiRequests();
  const values = requests.map((request) => request.ms).filter(Number.isFinite);
  const p50 = percentile(values, 50);
  const p95 = percentile(values, 95);
  setMetric($("#kpiP50"), $("#kpiP50Unit"), p50 == null ? null : msNumber(p50), "ms");
  setMetric($("#kpiP95"), $("#kpiP95Unit"), p95 == null ? null : msNumber(p95), "ms");
  $("#kpiP50Foot").textContent = values.length ? `${values.length} sample${values.length === 1 ? "" : "s"}` : "—";
  $("#kpiP95Foot").textContent = values.length ? "session window" : "—";

  const errors = requests.filter((request) => !request.ok).length;
  const rate = requests.length ? (errors / requests.length) * 100 : null;
  setMetric($("#kpiErrors"), $("#kpiErrorsUnit"), rate == null ? null : Number(rate.toFixed(1)), "%");
  $("#kpiErrorsFoot").textContent = requests.length
    ? `${errors} of ${requests.length} requests`
    : "No requests yet";
}

function renderPerf() {
  const requests = apiRequests();
  const valid = requests.filter((request) => Number.isFinite(request.ms));
  const values = valid.map((request) => request.ms);
  const p50 = percentile(values, 50);
  const p95 = percentile(values, 95);
  const p99 = percentile(values, 99);
  const avg = average(values);
  const min = values.length ? Math.min(...values) : null;
  const max = values.length ? Math.max(...values) : null;

  $("#sampleCount").textContent = `${values.length} sample${values.length === 1 ? "" : "s"}`;
  $("#perfP50").textContent = p50 == null ? "—" : `${msNumber(p50)} ms`;
  $("#perfP95").textContent = p95 == null ? "—" : `${msNumber(p95)} ms`;
  $("#perfP99").textContent = p99 == null ? "—" : `${msNumber(p99)} ms`;
  $("#perfAvg").textContent = avg == null ? "—" : `${msNumber(avg)} ms`;
  $("#perfMin").textContent = min == null ? "—" : `${msNumber(min)} ms`;
  $("#perfMax").textContent = max == null ? "—" : `${msNumber(max)} ms`;

  const recent = valid.slice(0, 40).reverse();
  $("#sparkline").innerHTML = sparkline(
    recent.map((request) => request.ms),
    {
      label: "API response latency",
      items: recent.map((request) => ({
        ok: request.ok,
        tip: `${request.method} ${request.path} · ${request.status || "ERR"} · ${msNumber(request.ms)} ms`,
      })),
    },
  );

  const last = requests[0];
  const target = $("#lastRequest");
  if (!last) {
    target.innerHTML = `<p class="empty-inline">Waiting for the first request.</p>`;
    return;
  }
  target.innerHTML = lastRequestMarkup(last);
}

/**
 * Render latency bucket histogram, HTTP status mix, Cloudflare cache mix, and edge PoP counts.
 */
function renderTelemetryBreakdown() {
  const api = apiRequests().filter((request) => Number.isFinite(request.ms));
  $("#histMeta").textContent = `${api.length} sample${api.length === 1 ? "" : "s"}`;

  const buckets = [
    { label: "< 25 ms", max: 25, tone: "ok", count: 0 },
    { label: "25-75 ms", max: 75, tone: "ok", count: 0 },
    { label: "75-150 ms", max: 150, tone: "info", count: 0 },
    { label: "150-300 ms", max: 300, tone: "warn", count: 0 },
    { label: "300-1000 ms", max: 1000, tone: "warn", count: 0 },
    { label: "> 1000 ms", max: Infinity, tone: "bad", count: 0 },
  ];
  for (const req of api) {
    const bucket = buckets.find((entry) => req.ms < entry.max) || buckets[buckets.length - 1];
    bucket.count += 1;
  }

  $("#latencyHist").innerHTML = api.length
    ? barChart({
      items: buckets.map((bucket) => ({
        label: bucket.label,
        value: bucket.count,
        tone: bucket.count ? bucket.tone : "muted",
        display: `${bucket.count} (${Math.round((bucket.count / api.length) * 100)}%)`,
      })),
      max: Math.max(1, ...buckets.map((bucket) => bucket.count)),
    })
    : `<p class="empty-inline">Send API requests to populate histogram.</p>`;

  const allReqs = state.requests;
  $("#mixMeta").textContent = allReqs.length ? `${allReqs.length} captured` : "—";

  let s2xx = 0;
  let s4xx = 0;
  let s5xx = 0;
  let sOther = 0;
  const cacheCounts = new Map();
  const popCounts = new Map();

  for (const req of allReqs) {
    const code = Number(req.status) || 0;
    if (code >= 200 && code < 300) s2xx += 1;
    else if (code >= 400 && code < 500) s4xx += 1;
    else if (code >= 500 || !req.ok || code === 0) s5xx += 1;
    else sOther += 1;

    const cacheVal = req.cdn?.cache ? cacheLabel(req.cdn.cache) : null;
    if (cacheVal) cacheCounts.set(cacheVal, (cacheCounts.get(cacheVal) || 0) + 1);
    const pop = req.cdn?.pop;
    if (pop) popCounts.set(pop, (popCounts.get(pop) || 0) + 1);
  }

  $("#statusMix").innerHTML = allReqs.length
    ? segmentedBar([
      { label: "2xx OK", value: s2xx, tone: "ok" },
      { label: "4xx Client", value: s4xx, tone: "warn" },
      { label: "5xx / ERR", value: s5xx, tone: "bad" },
      { label: "3xx / Other", value: sOther, tone: "info" },
    ])
    : `<p class="empty-inline">No API traffic yet.</p>`;

  const cacheEntries = Array.from(cacheCounts.entries());
  $("#cacheMix").innerHTML = cacheEntries.length
    ? segmentedBar(cacheEntries.map(([label, value]) => ({
      label,
      value,
      tone: label === "HIT" || label === "STALE" || label === "REVALIDATED" ? "ok"
        : label === "MISS" || label === "EXPIRED" ? "warn" : "muted",
    })))
    : `<p class="empty-inline">No cache headers captured yet.</p>`;

  const popItems = Array.from(popCounts.entries())
    .sort((a, b) => b[1] - a[1])
    .slice(0, 5)
    .map(([pop, count]) => ({ label: pop, value: count, tone: "info", display: String(count) }));
  $("#popMix").innerHTML = popItems.length
    ? barChart({ items: popItems, emptyText: "No colo metadata yet." })
    : `<p class="empty-inline">No colo metadata yet.</p>`;
}

/**
 * Silently check whether the Worker has live tenancy campaign telemetry to link to.
 */
async function probeTenancyPulse() {
  if (state.demo || window.location.protocol === "file:") return;
  try {
    const res = await fetch("/api/tenancy/summary", { cache: "no-store" });
    if (!res.ok) return;
    const data = await res.json();
    const latest = data?.latest;
    if (!latest) return;
    const banner = $("#tenancyPulseBanner");
    if (!banner) return;
    const status = String(latest.status || "running").toUpperCase();
    const verdicts = Array.isArray(latest.verdicts) ? latest.verdicts : [];
    const passed = verdicts.filter((v) => String(v?.status || "").toLowerCase() === "passed").length;
    const tag = $("#tenancyPulseTag");
    tag.textContent = status;
    tag.className = `banner-tag tone-badge-${status === "FAIL" || status === "FAILED" ? "bad" : status === "PASSED" || status === "PASS" ? "ok" : "info"}`;
    const runLabel = latest.run_id ? `Run ${shortId(latest.run_id)}` : "Tenancy campaign";
    const lastVerdict = verdicts.length ? verdicts[verdicts.length - 1]?.name : null;
    $("#tenancyPulseText").textContent = `${runLabel}: ${passed}/${verdicts.length} tests passed${lastVerdict ? ` · latest ${lastVerdict}` : ""}.`;
    banner.hidden = false;
  } catch {
    // Non-fatal: standalone UI without Worker KV stays quiet.
  }
}

function lastRequestMarkup(request) {
  const timing = request.timing || {};
  const total = timing.total ?? request.ms;
  const ttfb = timing.ttfb;
  const download = timing.download;
  const bars = [];
  if (ttfb != null) bars.push(["TTFB", ttfb, total]);
  if (download != null) bars.push(["download", download, total]);
  const width = (value) => `${Math.max(2, Math.min(100, (Number(value) || 0) / Math.max(total, 1) * 100))}%`;

  const serverTiming = Array.isArray(timing.serverTiming)
    ? timing.serverTiming.map((item) => `${item.name}${item.duration != null ? ` ${msNumber(item.duration)}ms` : ""}`).join(" · ")
    : null;

  return `<div class="last-req-head">
      ${pill(request.status || "ERR", request.ok ? httpTone(request.status) : "bad")}
      <span class="mono">${escapeHtml(request.method)} ${escapeHtml(request.path)}</span>
      <span class="muted mono">${ms(total)}</span>
    </div>
    ${bars.length ? `<div class="timing-bars">${bars.map(([label, value]) => `
      <div class="timing-bar">
        <span>${escapeHtml(label)}</span>
        <span class="track"><span class="fill${label === "download" ? " dim" : ""}" style="width:${width(value)}"></span></span>
        <span>${ms(value)}</span>
      </div>`).join("")}</div>` : `<p class="empty-inline" style="margin-top:8px">Detailed resource timing is unavailable cross-origin without Timing-Allow-Origin.</p>`}
    <div class="timing-meta">
      ${request.cdn?.cache ? `<span>cache ${escapeHtml(cacheLabel(request.cdn.cache))}</span>` : ""}
      ${request.cdn?.pop ? `<span>pop ${escapeHtml(request.cdn.pop)}</span>` : ""}
      ${timing.transferSize ? `<span>${bytes(timing.transferSize)} transfer</span>` : `<span>${bytes(request.bytes)} body</span>`}
      ${serverTiming ? `<span>${escapeHtml(serverTiming)}</span>` : ""}
    </div>
    ${request.error ? `<p class="hint" style="margin-top:8px;color:var(--red)">${escapeHtml(request.error)}</p>` : ""}`;
}

function renderOrders() {
  const query = state.filter;
  const orders = state.orders
    .filter((order) => {
      if (!query) return true;
      return `${order.id} ${order.sku} ${order.status} ${order.apiBaseUrl || ""}`.toLowerCase().includes(query);
    })
    .slice()
    .sort((a, b) => Date.parse(b.createdAt) - Date.parse(a.createdAt));

  const table = $("#ordersTable");
  const empty = $("#ordersEmpty");
  const hasRows = orders.length > 0;
  table.hidden = !hasRows;
  empty.hidden = hasRows;

  $("#ordersEmpty .empty-title").textContent = query ? "No matching orders" : "No orders captured yet";
  $("#ordersEmpty p:last-child").textContent = query
    ? "Clear the filter to see every captured response."
    : "Create an order to see the real API response, latency, and edge headers.";

  $("#ordersBody").innerHTML = orders.map((order) => {
    const replayed = Number(order.replays) || 0;
    const apiBase = order.apiBaseUrl || state.settings.apiBaseUrl || "—";
    const apiShort = apiBase.replace(/^https?:\/\//, "").replace(/\/+$/, "") || "/";
    const status = order.status === "replayed"
      ? `${pill("replayed", "info")}${replayed ? ` <span class="mono muted">×${replayed}</span>` : ""}`
      : pill(order.status || "created", "ok");
    const edge = order.cdn?.pop
      ? `<span class="mono">${escapeHtml(order.cdn.pop)}</span>${order.cdn.cache ? ` <span class="muted mono">${escapeHtml(cacheLabel(order.cdn.cache))}</span>` : ""}`
      : "—";
    return `<tr>
      <td><button class="link-btn mono" type="button" data-action="details" data-id="${escapeHtml(order.id)}" data-base="${escapeHtml(apiBase)}">#${escapeHtml(order.id)}</button></td>
      <td class="mono">${escapeHtml(order.sku)}</td>
      <td class="mono api-cell" title="${escapeHtml(apiBase)}">${escapeHtml(apiShort)}</td>
      <td>${status}</td>
      <td class="num">${ms(order.latencyMs)}</td>
      <td>${edge}</td>
      <td><time datetime="${escapeHtml(order.createdAt)}" data-relative title="${escapeHtml(order.createdAt)}">${escapeHtml(relativeTime(order.createdAt))}</time></td>
      <td class="row-actions"><span class="actions">
        <button class="link-btn" type="button" data-action="copy" data-id="${escapeHtml(order.id)}" data-base="${escapeHtml(apiBase)}">Copy</button>
        <button class="link-btn" type="button" data-action="replay" data-id="${escapeHtml(order.id)}" data-base="${escapeHtml(apiBase)}">Replay</button>
      </span></td>
    </tr>`;
  }).join("");
}

function renderHealth() {
  const health = state.health;
  const status = health.status || "unknown";
  const labels = {
    healthy: "Healthy",
    degraded: "Degraded",
    unreachable: "Unreachable",
    unknown: "Not checked",
  };
  const dot = $("#healthDot");
  dot.dataset.status = status;
  $("#healthLabel").textContent = labels[status] || "Unknown";
  $("#healthMeta").textContent = health.checkedAt
    ? `${relativeTime(health.checkedAt)} · ${health.latency != null ? ms(health.latency) : "no timing"}${health.statusCode ? ` · HTTP ${health.statusCode}` : ""}`
    : "—";

  const components = health.payload && typeof health.payload === "object" ? health.payload.components : null;
  const entries = components && typeof components === "object" && !Array.isArray(components)
    ? Object.entries(components)
    : [];
  const host = $("#healthComponents");
  if (!entries.length) {
    host.innerHTML = health.error
      ? `<p class="component-note" style="color:var(--red)">${escapeHtml(health.error)}</p>`
      : health.checkedAt
        ? `<p class="component-note">The API reports ${health.payload?.healthy === false ? "unhealthy" : "healthy"} without component detail.</p>`
        : `<p class="component-note">No health sample yet.</p>`;
    return;
  }
  host.innerHTML = entries.map(([name, report]) => {
    const reportStatus = typeof report === "string" ? report : (report?.status || report?.state || "UNKNOWN");
    const latency = report && typeof report === "object"
      ? (report.latency_ms ?? report.latencyMs ?? report.duration_ms ?? report.latency)
      : null;
    return `<div class="component">
      <span class="component-name mono">${escapeHtml(name)}</span>
      ${pill(String(reportStatus), statusTone(reportStatus))}
      <span class="mono">${latency != null ? ms(latency) : ""}</span>
    </div>`;
  }).join("");
}

function renderEdge() {
  const edge = state.edge;
  const timing = edge?.timing || {};
  const cache = edge?.cdn?.cache ? cacheLabel(edge.cdn.cache) : null;
  $("#edgeCache").textContent = cache || "—";
  $("#edgeCache").className = cache ? `pill pill-${cacheTone(edge.cdn.cache)}` : "";
  $("#edgePop").textContent = edge?.cdn?.pop || "—";
  $("#edgeAge").textContent = edge?.cdn?.age != null ? `${edge.cdn.age} s` : "—";
  $("#edgeTtfb").textContent = timing.ttfb != null ? ms(timing.ttfb) : (timing.total != null ? ms(timing.total) : "—");
  $("#edgeTtfb").title = edge?.error || "";

  const nav = state.pageTiming;
  $("#pageTiming").innerHTML = nav
    ? [
      ["TTFB", nav.ttfb],
      ["DOM ready", nav.domReady],
      ["Load", nav.load],
      ["Transfer", nav.transferSize],
    ].map(([label, value]) => `<div><span>${label}</span><strong>${label === "Transfer" ? bytes(value) : ms(value)}</strong></div>`).join("")
    : "";
}

function renderRequests() {
  const requests = state.requests.slice(0, 120);
  const table = $("#requestsTable");
  const empty = $("#requestsEmpty");
  const hasRows = requests.length > 0;
  table.hidden = !hasRows;
  empty.hidden = hasRows;

  $("#requestsBody").innerHTML = requests.map((request) => `<tr>
    <td class="mono">${escapeHtml(timeOfDay(request.at))}</td>
    <td class="mono" title="${escapeHtml(request.url || request.apiBase || "")}">${escapeHtml(request.method)} ${escapeHtml(request.path)}</td>
    <td>${pill(request.status || "ERR", request.ok ? httpTone(request.status) : "bad")}</td>
    <td class="num">${ms(request.ms)}</td>
    <td>${request.cdn?.cache ? pill(cacheLabel(request.cdn.cache), cacheTone(request.cdn.cache)) : "—"}</td>
    <td class="mono">${escapeHtml(request.cdn?.pop || "—")}</td>
    <td class="num">${bytes(request.bytes)}</td>
    <td class="row-actions"><span class="actions"><button class="link-btn" type="button" data-action="details" data-uid="${escapeHtml(request.uid)}">Details</button></span></td>
  </tr>`).join("");
}

function renderLastResponse() {
  const target = $("#lastResponse");
  if (!state.lastResponse) {
    target.textContent = "No requests yet.";
    return;
  }
  const response = state.lastResponse;
  target.textContent = JSON.stringify({
    status: response.status,
    ok: response.ok,
    error: response.error || undefined,
    timing: response.timing,
    cdn: response.cdn,
    body: response.data ?? (response.text ? response.text.slice(0, 2000) : null),
  }, null, 2);
}

function renderApiChip() {
  const chip = $("#apiChip");
  const status = state.demo ? "demo" : (state.health.status || "unknown");
  const labels = {
    healthy: "API healthy",
    degraded: "API degraded",
    unreachable: "API unreachable",
    unknown: "API unknown",
    demo: "Demo preview",
  };
  chip.dataset.status = status === "demo" ? "unknown" : status;
  $("#apiChipText").textContent = labels[status] || "API unknown";
  const dot = chip.querySelector(".dot");
  if (dot) dot.dataset.status = status === "demo" ? "unknown" : status;
}

/* Order workflow --------------------------------------------------------- */
async function submitOrders(event) {
  event.preventDefault();
  if (state.busy) return;

  const selected = $("#sku").value;
  const sku = (selected === "__custom" ? $("#customSku").value : selected).trim();
  if (!sku) {
    toast("Enter a SKU before creating an order.", "error");
    $("#customSku").focus();
    return;
  }
  const quantity = Math.round(clamp(Number($("#quantity").value) || 1, 1, 20));
  const sendEmail = !$("#sendEmailRow").hidden && $("#sendEmail").checked;

  if (state.demo) {
    simulateOrders(sku, quantity, sendEmail);
    return;
  }

  state.busy = true;
  setFormBusy(true);
  let created = 0;
  let replayed = 0;
  let failed = 0;

  try {
    for (let i = 0; i < quantity; i += 1) {
      const result = await state.api.createOrder({ sku, sendEmail, idempotencyKey: makeRequestId("order") });
      logRequest(result, { idempotencyKey: result.idempotencyKey, sku, hasEmail: sendEmail });
      state.lastResponse = result;
      if (result.ok && result.data && result.data.order_id != null) {
        const before = state.orders.length;
        recordOrder(result);
        if (state.orders.length > before) created += 1; else replayed += 1;
      } else {
        failed += 1;
      }
      renderAll();
    }
  } finally {
    state.busy = false;
    setFormBusy(false);
  }

  if (failed && !created && !replayed) {
    toast(`Order failed: ${state.lastResponse?.error || "check the request log"}`, "error", 6000);
  } else if (failed) {
    toast(`${created} created, ${replayed} replayed, ${failed} failed.`, "error", 6000);
  } else {
    toast(`${created} order${created === 1 ? "" : "s"} created${replayed ? `, ${replayed} replayed` : ""}.`, "success");
  }
}

function setFormBusy(busy) {
  $("#createBtn").disabled = busy;
  $("#quantity").disabled = busy;
  $("#createBtn").textContent = busy ? "Sending…" : "Create order";
}

function recordOrder(result, { sku = null } = {}) {
  if (!result.ok || !result.data || result.data.order_id == null) return null;
  const id = String(result.data.order_id);
  const apiBaseUrl = result.apiBase || state.settings.apiBaseUrl;
  const latency = Math.round(result.timing?.total ?? 0);
  const existing = state.orders.find((order) => order.id === id && (order.apiBaseUrl || state.settings.apiBaseUrl) === apiBaseUrl);

  if (existing) {
    existing.status = "replayed";
    existing.replays = (Number(existing.replays) || 0) + 1;
    existing.lastLatencyMs = latency;
    existing.lastSeenAt = result.startedAt;
    existing.cdn = result.cdn || existing.cdn;
    existing.idempotencyKey = result.idempotencyKey || existing.idempotencyKey;
    existing.requestId = result.requestId || existing.requestId;
    saveOrders(state.orders);
    return existing;
  }

  const order = {
    id,
    sku: result.data.sku || result.sku || sku || "—",
    status: "created",
    createdAt: result.startedAt,
    latencyMs: latency,
    apiBaseUrl,
    sendEmail: Boolean(result.sendEmail),
    cdn: result.cdn,
    idempotencyKey: result.idempotencyKey || null,
    requestId: result.requestId || null,
    response: result.data,
    replays: 0,
  };
  state.orders.unshift(order);
  if (state.orders.length > 200) state.orders.length = 200;
  saveOrders(state.orders);
  return order;
}

async function replayOrder(order) {
  if (!order) return;

  if (state.demo) {
    order.status = "replayed";
    order.replays = (Number(order.replays) || 0) + 1;
    renderAll();
    toast("Demo preview: replay simulated locally.", "info");
    return;
  }

  const key = order.idempotencyKey || makeRequestId("order");
  const result = await state.api.createOrder({
    sku: order.sku,
    sendEmail: Boolean(order.sendEmail),
    idempotencyKey: key,
    apiBaseUrl: order.apiBaseUrl || state.settings.apiBaseUrl,
  });
  logRequest(result, { idempotencyKey: key, sku: order.sku, replay: true });
  state.lastResponse = result;

  if (result.ok && result.data && String(result.data.order_id) === order.id) {
    order.status = "replayed";
    order.replays = (Number(order.replays) || 0) + 1;
    order.lastLatencyMs = Math.round(result.timing?.total ?? 0);
    order.cdn = result.cdn || order.cdn;
    saveOrders(state.orders);
    toast(`Replay confirmed order #${order.id} with the same idempotency key.`, "success");
  } else if (result.ok) {
    recordOrder(result);
    toast(`Replay created order #${result.data?.order_id ?? "?"}; the key was no longer deduplicated.`, "error", 6000);
  } else {
    toast(`Replay failed: ${result.error || "see request log"}`, "error", 6000);
  }
  renderAll();
}

function simulateOrders(sku, quantity, sendEmail) {
  const started = Date.now();
  const created = [];
  for (let i = 0; i < quantity; i += 1) {
    const id = String(9000 + state.orders.length + 1 + i);
    const order = {
      id,
      sku,
      status: "created",
      createdAt: new Date(started - i * 400).toISOString(),
      latencyMs: 22 + Math.round(Math.random() * 55),
      apiBaseUrl: state.settings.apiBaseUrl,
      sendEmail: Boolean(sendEmail),
      cdn: { cache: "DYNAMIC", pop: "BOM1", age: null, cacheControl: "no-store" },
      idempotencyKey: `demo-order-${id}`,
      requestId: `demo-${id}`,
      response: { order_id: id, sku },
      replays: 0,
    };
    state.orders.unshift(order);
    created.push(order);
  }
  if (state.orders.length > 200) state.orders.length = 200;
  state.lastResponse = {
    status: 201,
    ok: true,
    method: "POST",
    path: state.config.orders.createPath || "/orders",
    data: created[0].response,
    timing: { total: created[0].latencyMs, ttfb: created[0].latencyMs * 0.55 },
    cdn: created[0].cdn,
    bytes: 43,
    text: JSON.stringify(created[0].response),
    error: null,
  };
  renderAll();
  toast(`Demo preview: ${created.length} order${created.length === 1 ? "" : "s"} generated locally${sendEmail ? " (email side-effect not simulated)" : ""}.`, "info", 5000);
}

/* Inspectors and session tools ------------------------------------------ */
function handleOrderAction(event) {
  const button = event.target.closest("button[data-action]");
  if (!button) return;
  const { action, id, base } = button.dataset;
  const order = state.orders.find((item) => item.id === String(id)
    && (item.apiBaseUrl || state.settings.apiBaseUrl) === base);
  if (!order) return;
  if (action === "details") {
    showOrderDetail(order);
  } else if (action === "copy") {
    copyText(JSON.stringify(order.response || order, null, 2));
  } else if (action === "replay") {
    replayOrder(order);
  }
}

function showOrderDetail(order) {
  openDetail({
    eyebrow: "Order inspector",
    title: `Order #${order.id}`,
    stats: [
      ["Order", `#${order.id}`],
      ["SKU", order.sku],
      ["API", order.apiBaseUrl || "—"],
      ["Status", order.status],
      ["Created", new Date(order.createdAt).toLocaleString()],
      ["Latency", ms(order.latencyMs)],
      ["Last replay", order.lastLatencyMs != null ? ms(order.lastLatencyMs) : "—"],
      ["Replays", String(order.replays || 0)],
      ["Idempotency-Key", order.idempotencyKey || "—"],
      ["Request-Id", order.requestId || "—"],
      ["Cache", order.cdn?.cache || "—"],
      ["POP", order.cdn?.pop || "—"],
      ["Age", order.cdn?.age != null ? `${order.cdn.age} s` : "—"],
      ["Cache-Control", order.cdn?.cacheControl || "—"],
    ],
    sections: [{ label: "Response body", json: order.response ?? null }],
    note: !order.cdn?.cache
      ? "No CDN cache header was visible. Cross-origin responses may hide headers unless Access-Control-Expose-Headers lists them."
      : null,
  });
}

function handleRequestAction(event) {
  const button = event.target.closest("button[data-action]");
  if (!button || button.dataset.action !== "details") return;
  const request = state.requests.find((item) => item.uid === button.dataset.uid);
  if (!request) return;
  openDetail({
    eyebrow: request.kind === "health" ? "Health probe" : request.kind === "order" ? "Order request" : "Request inspector",
    title: `${request.method} ${request.path}`,
    stats: [
      ["Method", request.method],
      ["Path", request.path],
      ["API", request.apiBase || "—"],
      ["Status", request.status || "ERR"],
      ["Duration", ms(request.ms)],
      ["TTFB", request.timing?.ttfb != null ? ms(request.timing.ttfb) : "—"],
      ["Cache", request.cdn?.cache || "—"],
      ["POP", request.cdn?.pop || "—"],
      ["Age", request.cdn?.age != null ? `${request.cdn.age} s` : "—"],
      ["Transfer", bytes(request.bytes)],
      ["Request-Id", request.requestId || "—"],
      ["Idempotency-Key", request.idempotencyKey || "—"],
      ["URL", request.url],
    ],
    sections: [
      { label: "Response headers", json: request.headers },
      { label: "Response body", json: request.data ?? request.bodyText },
    ],
    note: request.error || null,
  });
}

function openDetail({ eyebrow = "Inspector", title, stats = [], sections = [], note = null }) {
  const dialog = $("#detailDialog");
  const head = $(".dialog-head .eyebrow", dialog);
  if (head) head.textContent = eyebrow;
  $("#detailTitle").textContent = title;
  const statsHtml = stats.length
    ? `<div class="detail-grid">${stats.map(([label, value]) => `<div><span>${escapeHtml(label)}</span><strong>${escapeHtml(value)}</strong></div>`).join("")}</div>`
    : "";
  const sectionsHtml = sections.map(({ label, json }) => {
    const body = typeof json === "string" ? json : JSON.stringify(json ?? null, null, 2);
    return `<p class="detail-subhead">${escapeHtml(label)}</p><pre class="detail-json">${escapeHtml(body)}</pre>`;
  }).join("");
  const noteHtml = note ? `<p class="hint" style="color:var(--red)">${escapeHtml(note)}</p>` : "";
  $("#detailBody").innerHTML = statsHtml + noteHtml + sectionsHtml;
  if (typeof dialog.showModal === "function") dialog.showModal();
  else dialog.setAttribute("open", "");
}

function copyLastResponse() {
  copyText($("#lastResponse").textContent);
}

async function copyText(text) {
  try {
    await navigator.clipboard.writeText(text);
    toast("Copied to clipboard.", "success");
    return;
  } catch {
    /* Fall through to the legacy path. */
  }
  try {
    const area = document.createElement("textarea");
    area.value = text;
    area.setAttribute("readonly", "");
    area.style.position = "fixed";
    area.style.opacity = "0";
    document.body.appendChild(area);
    area.select();
    document.execCommand("copy");
    area.remove();
    toast("Copied to clipboard.", "success");
  } catch {
    toast("Clipboard access is blocked by this browser.", "error");
  }
}

function clearOrderHistory() {
  if (state.demo) {
    toast("Demo preview: nothing is stored.", "info");
    return;
  }
  if (!state.orders.length) {
    toast("No captured orders to clear.");
    return;
  }
  if (!window.confirm("Clear every captured order from this browser? This cannot be undone.")) return;
  state.orders = [];
  state.filter = "";
  $("#orderSearch").value = "";
  clearOrders();
  renderAll();
  toast("Captured orders cleared.");
}

function exportSession() {
  const payload = {
    exportedAt: new Date().toISOString(),
    app: "argus-forge-edge-console",
    page: location.href,
    settings: state.settings,
    health: state.health,
    edge: state.edge,
    orders: state.orders,
    requests: state.requests,
  };
  const blob = new Blob([JSON.stringify(payload, null, 2)], { type: "application/json" });
  const url = URL.createObjectURL(blob);
  const anchor = document.createElement("a");
  anchor.href = url;
  anchor.download = `argus-edge-session-${new Date().toISOString().replace(/[:.]/g, "-")}.json`;
  document.body.appendChild(anchor);
  anchor.click();
  anchor.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
  toast("Session exported.", "success");
}

function toast(message, tone = "info", ttl = 4200) {
  const host = $("#toasts");
  if (!host) return;
  const item = document.createElement("div");
  item.className = "toast";
  item.dataset.tone = tone;
  item.textContent = message;
  host.appendChild(item);
  setTimeout(() => {
    item.style.opacity = "0";
    item.style.transition = "opacity 160ms ease";
    setTimeout(() => item.remove(), 200);
  }, ttl);
}

/* Settings --------------------------------------------------------------- */
function openSettings() {
  populateSettingsForm();
  const dialog = $("#settingsDialog");
  if (typeof dialog.showModal === "function") dialog.showModal();
  else dialog.setAttribute("open", "");
}

function readSettingsForm() {
  let apiBaseUrl = $("#setApi").value.trim();
  if (!apiBaseUrl) {
    toast("API base URL cannot be empty.", "error");
    $("#setApi").focus();
    return null;
  }
  if (/^[\w.-]+:\d+(\/|$)/.test(apiBaseUrl)) apiBaseUrl = `http://${apiBaseUrl}`;
  if (!/^(https?:\/\/|\/)/i.test(apiBaseUrl)) {
    toast("Use an absolute URL (https://…) or a same-origin path (/api).", "error");
    $("#setApi").focus();
    return null;
  }
  const timeout = Math.round(clamp(Number($("#setTimeout").value) || state.config.requestTimeoutMs, 1000, 60000));
  const poll = Math.round(clamp(Number($("#setPoll").value) || state.config.health.pollMs, 5000, 300000));
  const listPath = $("#setListPath").value.trim();
  return {
    apiBaseUrl: apiBaseUrl.replace(/\/+$/, "") || "/",
    requestTimeoutMs: timeout,
    healthPollMs: poll,
    listPath: listPath || null,
  };
}

function applySettings(next, { close = false, test = true } = {}) {
  const listChanged = next.listPath && next.listPath !== state.settings.listPath;
  state.settings = next;
  saveSettings(next);
  populateSettingsForm();
  renderConnectionLabels();
  scheduleHealth();
  if (close) $("#settingsDialog").close();
  toast("Connection settings saved.", "success");
  if (state.demo) return;
  if (test) checkHealth({ silent: true });
  if (listChanged) loadOrderList({ silent: true });
}

function saveSettingsFromForm(event) {
  event.preventDefault();
  const next = readSettingsForm();
  if (next) applySettings(next, { close: true, test: true });
}

function testSettings() {
  const next = readSettingsForm();
  if (!next) return;
  applySettings(next, { close: true, test: false });
  if (state.demo) {
    toast("Demo preview: health checks are simulated.", "info");
    return;
  }
  checkHealth({ silent: false });
}

function resetSettings() {
  $("#setApi").value = state.config.apiBaseUrl;
  $("#setTimeout").value = state.config.requestTimeoutMs;
  $("#setPoll").value = state.config.health.pollMs;
  $("#setListPath").value = state.config.orders.listPath || "";
  toast("Form reset to defaults. Save to apply.", "info");
}

/* Health and edge probes ------------------------------------------------ */
async function checkHealth({ silent = false } = {}) {
  if (state.health.busy) return;
  if (state.demo) {
    if (!silent) toast("Demo preview: health checks are simulated.", "info");
    return;
  }
  state.health = { ...state.health, busy: true };
  try {
    const result = await state.api.health();
    logRequest(result, { kind: "health" });
    const payload = result.data && typeof result.data === "object" && !Array.isArray(result.data)
      ? result.data
      : null;
    let status = "healthy";
    if (result.network || result.timedOut) status = "unreachable";
    else if (!result.ok) status = payload?.healthy === false ? "degraded" : "unreachable";
    else if (payload && payload.healthy === false) status = "degraded";
    state.health = {
      status,
      latency: Math.round(result.timing?.total ?? 0),
      checkedAt: result.startedAt,
      payload,
      error: result.error,
      statusCode: result.status || null,
      busy: false,
    };
    if (!silent) {
      const message = status === "healthy"
        ? "API is healthy."
        : status === "degraded"
          ? "API reports a degraded component."
          : `API unreachable: ${result.error || "see request log"}`;
      toast(message, status === "healthy" ? "success" : status === "degraded" ? "info" : "error", status === "unreachable" ? 6000 : 3500);
    }
  } finally {
    state.health.busy = false;
    renderAll();
  }
}

function scheduleHealth() {
  if (state.healthTimer) clearInterval(state.healthTimer);
  state.healthTimer = null;
  if (state.demo) return;
  const poll = clamp(Number(state.settings.healthPollMs) || 15000, 5000, 300000);
  state.healthTimer = setInterval(() => {
    if (!document.hidden) checkHealth({ silent: true });
  }, poll);
}

async function probeEdge({ silent = false } = {}) {
  if (state.demo) {
    state.edge = {
      ok: true,
      status: 200,
      timing: { total: 17.4, ttfb: 8.1 },
      cdn: { cache: "HIT", pop: "BOM1", age: 42, cacheControl: "public, max-age=3600" },
      bytes: 14821,
      error: null,
    };
    renderEdge();
    if (!silent) toast("Demo preview: edge probe simulated.", "info");
    return;
  }
  const path = state.config.edgeProbePath || "./index.html";
  const result = await state.api.probe(path);
  logRequest(result, { kind: "asset" });
  state.edge = result;
  renderAll();
  if (!silent) {
    toast(
      result.ok
        ? `Edge probe: ${result.cdn?.cache ? cacheLabel(result.cdn.cache) : "response"} via ${result.cdn?.pop || "unknown POP"}.`
        : `Edge probe failed: ${result.error || "see request log"}`,
      result.ok ? "success" : "error",
    );
  }
}

async function loadOrderList({ silent = false } = {}) {
  const result = await state.api.listOrders();
  if (!result) return;
  logRequest(result, { kind: "list" });
  if (result.ok) {
    const rows = Array.isArray(result.data)
      ? result.data
      : Array.isArray(result.data?.orders)
        ? result.data.orders
        : Array.isArray(result.data?.items)
          ? result.data.items
          : [];
    let added = 0;
    for (const row of rows) {
      const id = row?.order_id ?? row?.id;
      if (id == null || state.orders.some((order) => order.id === String(id))) continue;
      state.orders.push({
        id: String(id),
        sku: row.sku ?? row.SKU ?? "—",
        status: "created",
        createdAt: row.created_at || row.createdAt || new Date().toISOString(),
        latencyMs: null,
        apiBaseUrl: state.settings.apiBaseUrl,
        sendEmail: false,
        cdn: null,
        idempotencyKey: null,
        requestId: null,
        response: row,
        replays: 0,
      });
      added += 1;
    }
    if (added) saveOrders(state.orders);
    if (!silent) {
      toast(added ? `Loaded ${added} order${added === 1 ? "" : "s"} from the API.` : "No new orders returned by the list endpoint.", added ? "success" : "info");
    }
  } else if (!silent) {
    toast(`List endpoint failed: ${result.error || "see request log"}`, "error");
  }
  renderAll();
}

/* Demo preview ----------------------------------------------------------- */
function loadDemo() {
  const now = Date.now();
  const skus = state.config.skuOptions?.length ? state.config.skuOptions : ["plan-0"];
  const pops = ["BOM1", "FRA1", "IAD1", "SIN3"];
  const orders = [];

  for (let i = 0; i < 6; i += 1) {
    const id = String(1040 + i);
    const sku = skus[i % skus.length];
    orders.push({
      id,
      sku,
      status: i === 2 ? "replayed" : "created",
      createdAt: new Date(now - (i * 47000 + 15000)).toISOString(),
      latencyMs: 24 + ((i * 13) % 51),
      apiBaseUrl: state.settings.apiBaseUrl,
      sendEmail: false,
      cdn: { cache: "DYNAMIC", pop: pops[i % pops.length], age: null, cacheControl: "no-store" },
      idempotencyKey: `demo-${id}`,
      requestId: `demo-req-${id}`,
      response: { order_id: Number(id), sku },
      replays: i === 2 ? 1 : 0,
    });
  }

  state.demo = true;
  state.orders = orders;
  state.requests = orders.slice(0, 4).map((order) => ({
    uid: `demo-log-${order.id}`,
    at: order.createdAt,
    method: "POST",
    path: state.config.orders.createPath || "/orders",
    url: `${state.settings.apiBaseUrl}/orders`,
    status: 201,
    ok: true,
    ms: order.latencyMs,
    bytes: 43,
    apiBase: state.settings.apiBaseUrl,
    cdn: order.cdn,
    timing: { total: order.latencyMs, ttfb: order.latencyMs * 0.5 },
    headers: {
      "content-type": "application/json",
      "x-request-id": order.requestId,
      "cf-cache-status": "DYNAMIC",
    },
    bodyText: JSON.stringify(order.response),
    data: order.response,
    error: null,
    requestId: order.requestId,
    idempotencyKey: order.idempotencyKey,
    kind: "order",
  }));
  state.health = {
    status: "healthy",
    latency: 31,
    checkedAt: new Date(now - 8000).toISOString(),
    payload: {
      healthy: true,
      components: {
        database: { status: "UP", latency_ms: 4 },
        outbox_relay: { status: "UP", latency_ms: 1 },
      },
    },
    error: null,
    statusCode: 200,
    busy: false,
  };
  state.edge = {
    ok: true,
    status: 200,
    timing: { total: 17.4, ttfb: 8.1 },
    cdn: { cache: "HIT", pop: "BOM1", age: 42, cacheControl: "public, max-age=3600" },
    bytes: 14821,
    error: null,
  };
  state.pageTiming = { ttfb: 96, domReady: 310, load: 418, transferSize: 41822 };
  state.lastResponse = {
    status: 201,
    ok: true,
    method: "POST",
    path: state.config.orders.createPath || "/orders",
    data: orders[0].response,
    timing: { total: orders[0].latencyMs, ttfb: orders[0].latencyMs * 0.5 },
    cdn: orders[0].cdn,
    bytes: 43,
    text: JSON.stringify(orders[0].response),
    error: null,
  };

  $("#demoBanner").hidden = false;
  $("#envLabel").textContent = "demo";
  const pulse = $("#tenancyPulseBanner");
  if (pulse) {
    $("#tenancyPulseTag").textContent = "DEMO";
    $("#tenancyPulseText").textContent = "Preview multi-tenancy Grafana panels (k6 latency, CPU/IOwait, Go runtime, fault TTR).";
    const link = pulse.querySelector("a");
    if (link) link.href = "./tenancy?demo=1";
    pulse.hidden = false;
  }
  renderAll();
}

function logRequest(result, extra = {}) {
  const transfer = Number(result.timing?.transferSize) || 0;
  const record = {
    uid: makeRequestId("log"),
    at: result.startedAt || new Date().toISOString(),
    method: result.method || "GET",
    path: result.path || "/",
    url: result.url || "",
    status: result.status || 0,
    ok: Boolean(result.ok),
    ms: Math.round(Number(result.timing?.total) || 0),
    bytes: transfer || Number(result.bytes) || 0,
    apiBase: result.apiBase || null,
    cdn: result.cdn || {},
    timing: result.timing || {},
    headers: result.headers || {},
    bodyText: typeof result.text === "string" ? result.text.slice(0, 6000) : "",
    data: result.data ?? null,
    error: result.error || null,
    requestId: result.requestId || null,
    kind: result.kind || "api",
    ...extra,
  };
  state.requests.unshift(record);
  if (state.requests.length > 200) state.requests.length = 200;
  return record;
}

init().catch((error) => {
  console.error(error);
  if (location.protocol === "file:") {
    const banner = $("#fileBanner");
    if (banner) banner.hidden = false;
  }
  toast("The console could not start. Check the browser console.", "error", 8000);
});




