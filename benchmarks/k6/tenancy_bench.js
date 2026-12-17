import http from 'k6/http';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';

const E = __ENV;
const intEnv = (k, d) => (E[k] === undefined || E[k] === '') ? d : parseInt(E[k], 10);
const floatEnv = (k, d) => (E[k] === undefined || E[k] === '') ? d : parseFloat(E[k]);
const strEnv = (k, d) => (E[k] === undefined || E[k] === '') ? d : E[k];
function secs(s) {
  const m = /^(\d+(?:\.\d+)?)(ms|s|m|h)$/.exec(String(s));
  if (!m) throw new Error('bad duration ' + s);
  const v = parseFloat(m[1]);
  return m[2] === 'ms' ? v / 1000 : m[2] === 's' ? v : m[2] === 'm' ? v * 60 : v * 3600;
}
function pad(n, w) { let s = String(n); while (s.length < w) s = '0' + s; return s; }
function tid(prefix, i, w) { return prefix + pad(i, w); }

const BASE = strEnv('TARGET_URL', 'http://localhost:9001');
const MODE = strEnv('SCENARIO_MODE', 'mt_steady');
const RUN_ID = strEnv('RUN_ID', `run-${Date.now()}`);
const N = intEnv('TENANTS', 10);
const DIST = strEnv('DIST', 'uniform');
const ZIPF_S = floatEnv('ZIPF_S', 1.0);
const MIX = strEnv('MIX', 'realistic');
const EMAIL_RATIO = floatEnv('EMAIL_RATIO', 0.2);
const TENANT_HEADER = strEnv('TENANT_HEADER', '1') === '1';
const RATE = intEnv('RATE', 1000);
const MAX_VUS = intEnv('MAX_VUS', 1500);
const RAMP = strEnv('RAMP', '60s');
const NOISY_TENANT = strEnv('NOISY_TENANT', 't00005');
const PAD = 'x'.repeat(intEnv('PAD_BYTES', 0));
const ORDER_RE = /"order_id":(\d+)/;
if (!TENANT_HEADER && MIX !== 'parity') throw new Error('TENANT_HEADER=0 requires MIX=parity');

const isolationBreach = new Counter('isolation_breach');

// ---------- tenant plan ----------
function buildPlan(n, dist, prefix) {
  const tiers = strEnv('TIER_SPEC', 'large:0.1:0.5,medium:0.3:0.35,small:0.6:0.15').split(',').map((p) => {
    const a = p.split(':'); return { name: a[0], tf: parseFloat(a[1]), wf: parseFloat(a[2]) };
  });
  const bounds = []; let acc = 0;
  for (const t of tiers) { acc += t.tf; bounds.push({ name: t.name, upto: Math.max(1, Math.round(acc * n)), wf: t.wf }); }
  bounds[bounds.length - 1].upto = n;
  const tierOf = (i) => { for (const b of bounds) if (i <= b.upto) return b; return bounds[bounds.length - 1]; };
  const counts = {};
  for (let i = 1; i <= n; i++) { const b = tierOf(i); counts[b.name] = (counts[b.name] || 0) + 1; }
  const w = [], names = [];
  for (let i = 1; i <= n; i++) {
    if (dist === 'zipf') { w.push(1 / Math.pow(i, ZIPF_S)); names.push(tierOf(i).name); }
    else if (dist === 'tiered') { const b = tierOf(i); w.push(b.wf / counts[b.name]); names.push(b.name); }
    else { w.push(1); names.push('uniform'); }
  }
  const sum = w.reduce((a, b) => a + b, 0);
  const tenants = [], cdf = []; let cum = 0;
  for (let i = 0; i < n; i++) {
    const share = w[i] / sum; cum += share; cdf.push(cum);
    const id = tid(prefix, i + 1, 5);
    const tier = names[i];
    tenants.push({
      id, tier, share,
      tags: {
        create: { name: 'POST /orders', tenant: id, tier, cls: 'create' },
        create_email: { name: 'POST /orders', tenant: id, tier, cls: 'create_email' },
        read: { name: 'GET /orders/{id}', tenant: id, tier, cls: 'read' },
        replay: { name: 'POST /orders', tenant: id, tier, cls: 'replay' },
        conflict: { name: 'POST /orders', tenant: id, tier, cls: 'conflict' },
        probe: { name: 'GET /orders/{id} probe', tenant: id, tier, cls: 'probe' },
      },
    });
  }
  cdf[n - 1] = 1.0;
  return { tenants, cdf };
}
const PLAN = buildPlan(N, DIST, 't');
const BY_ID = {}; for (const t of PLAN.tenants) BY_ID[t.id] = t;
function pick(plan) {
  const r = Math.random(); let lo = 0, hi = plan.cdf.length - 1;
  while (lo < hi) { const mid = (lo + hi) >> 1; if (plan.cdf[mid] < r) lo = mid + 1; else hi = mid; }
  return plan.tenants[lo];
}

// ---------- per-VU memory of created orders ----------
const RING_MAX = 512; const ring = []; let ringPos = 0;
function remember(e) { if (ring.length < RING_MAX) ring.push(e); else { ring[ringPos] = e; ringPos = (ringPos + 1) % RING_MAX; } }
function findIn(pred) {
  if (!ring.length) return null;
  const s = Math.floor(Math.random() * ring.length);
  for (let k = 0; k < ring.length; k++) { const e = ring[(s + k) % ring.length]; if (pred(e)) return e; }
  return null;
}

// ---------- requests ----------
const CB = {
  create: http.expectedStatuses(201), read: http.expectedStatuses(200), conflict: http.expectedStatuses(409),
  probe: http.expectedStatuses(404), noisy: http.expectedStatuses(201, 409, 429), admin: http.expectedStatuses(200, 202, 409),
};
function hdrs(tenant, key, extra) {
  const h = { 'Content-Type': 'application/json' };
  if (TENANT_HEADER && tenant) h['X-Tenant-Id'] = tenant;
  if (key) h['Idempotency-Key'] = key;
  if (extra) for (const k in extra) h[k] = extra[k];
  return h;
}
function create(t, o) {
  o = o || {};
  const it = exec.vu.iterationInScenario;
  const key = o.key || `${RUN_ID}-${exec.scenario.name}-${exec.vu.idInTest}-${it}`;
  const sku = o.sku !== undefined ? o.sku : it % 5;
  const email = o.email !== undefined ? o.email
    : (MIX === 'parity' ? (exec.scenario.iterationInTest % 10) < Math.round(EMAIL_RATIO * 10) : Math.random() < EMAIL_RATIO);
  const body = (o.pad && PAD.length)
    ? `{"sku":"plan-${sku}","send_email":${email},"pad":"${PAD}"}`
    : `{"sku":"plan-${sku}","send_email":${email}}`;
  const cls = o.cls || (email ? 'create_email' : 'create');
  const tags = (t.tags && t.tags[cls]) || { name: 'POST /orders', tenant: t.id, tier: t.tier, cls };
  const skipBody = (MIX === 'parity') || Boolean(o.noRemember);
  const res = http.post(`${BASE}/orders`, body, {
    headers: hdrs(t.id, key, o.headers), tags,
    responseCallback: o.cb || CB.create, responseType: skipBody ? 'none' : 'text', timeout: '10s',
  });
  if (!skipBody && res.status === 201 && res.body) {
    const m = ORDER_RE.exec(res.body);
    if (m) remember({ t: t.id, key, sku, email, id: parseInt(m[1], 10) });
  }
  return res;
}
function read(t, e) {
  http.get(`${BASE}/orders/${e.id}`, { headers: hdrs(t.id), tags: (t.tags && t.tags.read) || { name: 'GET /orders/{id}', tenant: t.id, tier: t.tier, cls: 'read' },
    responseCallback: CB.read, responseType: 'none', timeout: '10s' });
}
function replay(t, e) {
  http.post(`${BASE}/orders`, `{"sku":"plan-${e.sku}","send_email":${e.email}}`, { headers: hdrs(t.id, e.key),
    tags: (t.tags && t.tags.replay) || { name: 'POST /orders', tenant: t.id, tier: t.tier, cls: 'replay' }, responseCallback: CB.create, responseType: 'none', timeout: '10s' });
}
function conflict(t, e) {
  http.post(`${BASE}/orders`, `{"sku":"plan-${(e.sku + 1) % 5}","send_email":false}`, { headers: hdrs(t.id, e.key),
    tags: (t.tags && t.tags.conflict) || { name: 'POST /orders', tenant: t.id, tier: t.tier, cls: 'conflict' }, responseCallback: CB.conflict, responseType: 'none', timeout: '10s' });
}
function probe(t, e) {
  const res = http.get(`${BASE}/orders/${e.id}`, { headers: hdrs(t.id), tags: (t.tags && t.tags.probe) || { name: 'GET /orders/{id} probe', tenant: t.id, tier: t.tier, cls: 'probe' },
    responseCallback: CB.probe, responseType: 'none', timeout: '10s' });
  if (res.status === 200) isolationBreach.add(1);
}
function mixed(t) {
  if (MIX === 'parity') { create(t); return; }
  const r = Math.random() * 100;
  if (r < 65) { create(t); return; }
  if (r < 99) {
    const e = findIn((x) => x.t === t.id);
    if (!e) { create(t); return; }
    if (r < 90) read(t, e); else if (r < 97) replay(t, e); else conflict(t, e);
    return;
  }
  const e = findIn((x) => x.t !== t.id); if (e) probe(t, e); else create(t);
}

// ---------- exec functions ----------
export function fleet() { mixed(pick(PLAN)); }
export function noisy() {
  const t = { id: NOISY_TENANT, tier: 'noisy' };
  const kind = strEnv('NOISE_KIND', 'flood');
  const base = { cb: CB.noisy, noRemember: true };
  if (kind === 'flood') create(t, Object.assign({ cls: 'noisy_flood' }, base));
  else if (kind === 'email') create(t, Object.assign({ cls: 'noisy_email', email: true }, base));
  else if (kind === 'hotkey') create(t, Object.assign({ cls: 'noisy_hotkey', key: `${RUN_ID}-hot-${Math.floor(Math.random() * 10)}`, sku: 1 }, base));
  else if (kind === 'bigpayload') create(t, Object.assign({ cls: 'noisy_big', pad: true }, base));
  else if (kind === 'connchurn') create(t, Object.assign({ cls: 'noisy_conn', headers: { Connection: 'close' } }, base));
  else throw new Error('unknown NOISE_KIND ' + kind);
}
const SPIKE_T = BY_ID[strEnv('SPIKE_TENANT', 't00010')];
export function tenantSpike() {
  create({ id: SPIKE_T.id, tier: 'spike' }, { cls: 'spike', cb: CB.noisy, noRemember: true });
}
const BURSTY = strEnv('BURSTY_TENANTS', '').split(',').filter((x) => x).map((id) => BY_ID[id]).filter(Boolean);
export function bursty() { mixed(BURSTY[Math.floor(Math.random() * BURSTY.length)]); }
const CHURN_PERIOD = intEnv('CHURN_PERIOD', 30), CHURN_STEP = intEnv('CHURN_STEP', 10);
export function churnFleet(data) {
  const w = Math.max(0, Math.floor((Date.now() - data.t0) / 1000 / CHURN_PERIOD));
  const idx = w * CHURN_STEP + 1 + Math.floor(Math.random() * N);
  mixed({ id: tid('c', idx, 6), tier: 'churn' });
}
export function purger(data) {
  const w = Math.floor((Date.now() - data.t0) / 1000 / CHURN_PERIOD);
  if (w < 1) return;
  for (let idx = (w - 1) * CHURN_STEP + 1; idx <= w * CHURN_STEP; idx++) {
    if (idx % 3 !== 0) continue;
    http.post(`${BASE}/admin/tenants/${tid('c', idx, 6)}/purge`, null, {
      tags: { name: 'admin_purge', tenant: '_admin', tier: 'admin', cls: 'admin' }, responseCallback: CB.admin, responseType: 'none' });
  }
}
const ONBOARD_TENANTS = intEnv('ONBOARD_TENANTS', 500);
export function onboard() { mixed({ id: tid('o', 1 + Math.floor(Math.random() * ONBOARD_TENANTS), 5), tier: 'onboard' }); }

// ---------- scenarios ----------
const pre = (rate) => Math.max(40, Math.ceil(rate * 0.08));
function steadyFleet(execName, holdSeconds) {
  return { executor: 'ramping-arrival-rate', exec: execName, startRate: Math.max(1, Math.round(RATE * 0.1)), timeUnit: '1s',
    preAllocatedVUs: pre(RATE), maxVUs: MAX_VUS,
    stages: [{ target: RATE, duration: RAMP }, { target: RATE, duration: `${holdSeconds}s` }] };
}
function side(execName, rate, startS, durS, maxV) {
  const preVUs = Math.max(30, Math.ceil(rate * 0.15));
  return { executor: 'constant-arrival-rate', exec: execName, rate: Math.max(1, rate), timeUnit: '1s',
    duration: `${durS}s`, startTime: `${startS}s`, preAllocatedVUs: preVUs, maxVUs: maxV || Math.max(150, rate, Math.floor(MAX_VUS / 2)) };
}
function buildScenarios() {
  const R = secs(RAMP);
  switch (MODE) {
    case 'mt_steady':
    case 'mt_failure':
      return { fleet: steadyFleet('fleet', secs(strEnv('WARMUP', '60s')) + secs(strEnv('MEASURE', '300s'))) };
    case 'mt_noisy': {
      const C = secs(strEnv('CONTROL', '180s')), NZ = secs(strEnv('NOISE', '240s')), REC = secs(strEnv('RECOVERY', '180s'));
      return { fleet: steadyFleet('fleet', C + NZ + REC), noisy: side('noisy', intEnv('NOISE_RPS', 500), R + C, NZ) };
    }
    case 'mt_spike_agg': {
      const B = intEnv('BASELINE_RPS', 500), S = intEnv('SPIKE_RPS', 5000);
      return { fleet: { executor: 'ramping-arrival-rate', exec: 'fleet', startRate: B, timeUnit: '1s',
        preAllocatedVUs: pre(S), maxVUs: MAX_VUS, stages: [
          { target: B, duration: strEnv('WARMUP', '2m') }, { target: S, duration: strEnv('RAMP_UP', '15s') },
          { target: S, duration: strEnv('HOLD', '2m') }, { target: B, duration: strEnv('RAMP_DOWN', '1s') },
          { target: B, duration: strEnv('RECOVERY', '3m') }] } };
    }
    case 'mt_spike_tenant': {
      if (!SPIKE_T) throw new Error('SPIKE_TENANT not found in PLAN: ' + strEnv('SPIKE_TENANT', 't00010'));
      const P = secs(strEnv('PRE', '180s')), SD = secs(strEnv('SPIKE_DURATION', '60s')), PO = secs(strEnv('POST', '240s'));
      const extra = Math.round(SPIKE_T.share * RATE * (floatEnv('SPIKE_MULT', 20) - 1));
      return { fleet: steadyFleet('fleet', P + SD + PO), tenantSpike: side('tenantSpike', extra, R + P, SD) };
    }
    case 'mt_stress': {
      const start = intEnv('STRESS_START', 1000), step = intEnv('STRESS_STEP', 500), max = intEnv('STRESS_MAX', 10000);
      const hold = strEnv('STEP_HOLD', '120s');
      const stages = [{ target: start, duration: '30s' }, { target: start, duration: hold }];
      for (let r = start + step; r <= max; r += step) { stages.push({ target: r, duration: '10s' }); stages.push({ target: r, duration: hold }); }
      return { fleet: { executor: 'ramping-arrival-rate', exec: 'fleet', startRate: Math.round(start * 0.2), timeUnit: '1s',
        preAllocatedVUs: pre(max), maxVUs: MAX_VUS, stages } };
    }
    case 'mt_soak': {
      const total = intEnv('SOAK_DURATION', 7200), amp = floatEnv('SOAK_AMP', 0.2), per = intEnv('SOAK_PERIOD', 1800);
      const stages = [{ target: RATE, duration: '60s' }];
      for (let t = 120; t <= total; t += 60) stages.push({ target: Math.round(RATE * (1 + amp * Math.sin(2 * Math.PI * t / per))), duration: '60s' });
      const sc = { fleet: { executor: 'ramping-arrival-rate', exec: 'fleet', startRate: Math.round(RATE * 0.1), timeUnit: '1s',
        preAllocatedVUs: pre(RATE * (1 + amp)), maxVUs: MAX_VUS, stages } };
      if (BURSTY.length) {
        const every = intEnv('BURST_EVERY', 300), bd = intEnv('BURST_DURATION', 30);
        const extra = Math.round(BURSTY.reduce((a, t) => a + t.share, 0) * RATE * (floatEnv('BURST_MULT', 3) - 1));
        const bst = [];
        for (let t = 0; t + every <= total; t += every) {
          bst.push({ target: 0, duration: `${every - bd - 1}s` }, { target: extra, duration: '1s' }, { target: extra, duration: `${bd - 1}s` }, { target: 0, duration: '1s' });
        }
        sc.bursty = { executor: 'ramping-arrival-rate', exec: 'bursty', startRate: 0, timeUnit: '1s', preAllocatedVUs: pre(extra), maxVUs: 300, stages: bst };
      }
      return sc;
    }
    case 'mt_churn': {
      const M = secs(strEnv('WARMUP', '60s')) + secs(strEnv('MEASURE', '1200s'));
      return { fleet: steadyFleet('churnFleet', M),
        purger: { executor: 'constant-arrival-rate', exec: 'purger', rate: 1, timeUnit: `${CHURN_PERIOD}s`,
          startTime: `${Math.round(CHURN_PERIOD * 1.3)}s`, duration: `${Math.round(R + M - CHURN_PERIOD * 1.3)}s`, preAllocatedVUs: 1, maxVUs: 2 } };
    }
    case 'mt_onboard': {
      const AT = secs(strEnv('ONBOARD_AT', '180s')), OD = secs(strEnv('ONBOARD_DURATION', '300s')), PO = secs(strEnv('POST', '180s'));
      return { fleet: steadyFleet('fleet', AT + OD + PO), onboard: side('onboard', intEnv('ONBOARD_RPS', 500), R + AT, OD) };
    }
    default: throw new Error('Unknown SCENARIO_MODE ' + MODE);
  }
}

export const options = {
  scenarios: buildScenarios(),
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)', 'count'],
  thresholds: { isolation_breach: ['count==0'] },
  userAgent: 'argus-forge-k6-tenancy/1.0',
  setupTimeout: '120s',
};

// ---------- quotas ----------
function buildQuotas(mode) {
  if (mode === 'off') return { default: {}, tenants: {} };
  const mult = mode === 'loose' ? 10 : floatEnv('QUOTA_RATE_MULT', 2.0);
  const basis = floatEnv('QUOTA_BASIS_RPS', RATE);
  const over = {};
  const ov = strEnv('QUOTA_OVERRIDE_MULT', '');
  if (ov) { const [ids, m] = ov.split(':'); for (const id of ids.split(',')) over[id] = parseFloat(m); }
  const q = { default: { rate: floatEnv('QUOTA_DEFAULT_RATE', 0), burst: floatEnv('QUOTA_DEFAULT_BURST', 0), inflight: intEnv('QUOTA_DEFAULT_INFLIGHT', 0) }, tenants: {} };
  for (const t of PLAN.tenants) {
    const base = t.share * basis;
    const effMult = over[t.id] || mult;
    const rate = Math.max(5, Math.ceil(effMult * base));
    q.tenants[t.id] = { rate, burst: Math.max(40, rate * 2), inflight: Math.max(8, Math.ceil(base * effMult * 0.2)) };
  }
  return q;
}

export function setup() {
  const h = http.get(`${BASE}/healthz`, { tags: { name: 'setup', tenant: '_admin', tier: 'admin', cls: 'admin' } });
  if (h.status !== 200) throw new Error('backend unhealthy: ' + h.status);
  const qm = strEnv('QUOTA_MODE', 'off');
  if (TENANT_HEADER && qm !== 'skip') {
    const r = http.post(`${BASE}/admin/quotas`, JSON.stringify(buildQuotas(qm)), { headers: { 'Content-Type': 'application/json' },
      tags: { name: 'setup_quotas', tenant: '_admin', tier: 'admin', cls: 'admin' }, responseCallback: CB.admin });
    if (qm !== 'off' && r.status !== 200) throw new Error('quota post failed: ' + r.status);
  }
  return { t0: Date.now() };
}

export function handleSummary(data) {
  const g = (k) => (data.metrics[k] && data.metrics[k].values) || {};
  const d = g('http_req_duration');
  const s = { mode: MODE, run_id: RUN_ID, total_reqs: g('http_reqs').count || 0, rps: g('http_reqs').rate || 0,
    failed_rate: g('http_req_failed').rate || 0, dropped_iterations: g('dropped_iterations').count || 0,
    isolation_breach: g('isolation_breach').count || 0, vus_max: g('vus_max').max || 0,
    latency_ms: { p50: d.med || 0, p95: d['p(95)'] || 0, p99: d['p(99)'] || 0, max: d.max || 0 } };
  const meta = { t0_ms: data.setup_data ? data.setup_data.t0 : null, mode: MODE, run_id: RUN_ID, n: N, dist: DIST, mix: MIX, rate: RATE,
    plan: PLAN.tenants.map((t) => [t.id, t.tier, Number(t.share.toFixed(8))]) };
  return { stdout: `K6_SUMMARY_JSON:${JSON.stringify(s)}\n`, '/out/summary.json': JSON.stringify(data), '/out/meta.json': JSON.stringify(meta) };
}
