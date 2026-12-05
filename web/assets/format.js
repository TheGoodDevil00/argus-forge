const RELATIVE = typeof Intl !== "undefined" && Intl.RelativeTimeFormat
  ? new Intl.RelativeTimeFormat(undefined, { numeric: "auto" })
  : null;

const TIME = new Intl.DateTimeFormat(undefined, {
  hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false,
});

const UNITS = [
  ["year", 31536000000],
  ["month", 2592000000],
  ["day", 86400000],
  ["hour", 3600000],
  ["minute", 60000],
  ["second", 1000],
];

export function escapeHtml(value) {
  return String(value ?? "").replace(/[&<>"']/g, (ch) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[ch]));
}

export function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

export function msNumber(value, digits = 1) {
  if (value == null || !Number.isFinite(Number(value))) return null;
  const n = Number(value);
  return n >= 100 ? String(Math.round(n)) : n.toFixed(digits);
}

export function ms(value, digits = 1) {
  const n = msNumber(value, digits);
  return n == null ? "—" : `${n} ms`;
}

export function pct(value) {
  if (value == null || !Number.isFinite(Number(value))) return "—";
  return `${Number(value).toFixed(1)}%`;
}

export function bytes(value) {
  if (value == null || !Number.isFinite(Number(value))) return "—";
  const n = Number(value);
  if (n < 1024) return `${Math.round(n)} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / (1024 * 1024)).toFixed(1)} MB`;
}

export function timeOfDay(input) {
  const ts = input instanceof Date ? input : new Date(input);
  return Number.isNaN(ts.getTime()) ? "—" : TIME.format(ts);
}

export function relativeTime(input) {
  const ts = input instanceof Date ? input.getTime() : Date.parse(input);
  if (!Number.isFinite(ts)) return "—";
  if (!RELATIVE) return timeOfDay(ts);
  const diff = ts - Date.now();
  for (const [unit, size] of UNITS) {
    if (Math.abs(diff) >= size || unit === "second") {
      return RELATIVE.format(Math.round(diff / size), unit);
    }
  }
  return "now";
}

export function percentile(values, p) {
  const nums = (values || []).map(Number).filter(Number.isFinite).sort((a, b) => a - b);
  if (nums.length === 0) return null;
  const rank = Math.ceil((clamp(p, 0, 100) / 100) * nums.length) - 1;
  return nums[clamp(rank, 0, nums.length - 1)];
}

export function average(values) {
  const nums = (values || []).map(Number).filter(Number.isFinite);
  return nums.length ? nums.reduce((a, b) => a + b, 0) / nums.length : null;
}

export function statusTone(status) {
  const s = String(status || "").toLowerCase();
  if (["healthy", "ok", "up", "ready", "running", "connected"].some((v) => s.includes(v))) return "ok";
  if (["degraded", "warn", "partial", "starting"].some((v) => s.includes(v))) return "warn";
  if (["unhealthy", "down", "failed", "error", "unreachable"].some((v) => s.includes(v))) return "bad";
  return "muted";
}

export function httpTone(status) {
  const n = Number(status);
  if (!n) return "bad";
  if (n >= 500) return "bad";
  if (n >= 400) return "warn";
  return "ok";
}

export function pill(label, tone = "muted") {
  return `<span class="pill pill-${tone}">${escapeHtml(label)}</span>`;
}

export function cacheLabel(cache) {
  if (!cache) return null;
  const raw = String(cache).trim();
  const v = raw.toLowerCase();
  if (v.includes("revalidated")) return "REVALIDATED";
  if (v.includes("stale")) return "STALE";
  if (v.includes("miss")) return "MISS";
  if (v.includes("hit")) return "HIT";
  if (v.includes("bypass")) return "BYPASS";
  if (v.includes("dynamic")) return "DYNAMIC";
  if (v.includes("expired")) return "EXPIRED";
  return raw.length > 14 ? raw.slice(0, 14).toUpperCase() : raw.toUpperCase();
}

export function cacheHit(cache) {
  if (!cache) return null;
  const v = String(cache).toLowerCase();
  if (v.includes("miss")) return false;
  if (v.includes("bypass") || v.includes("dynamic") || v.includes("expired")) return false;
  if (v.includes("hit") || v.includes("revalidated") || v.includes("stale")) return true;
  return null;
}

export function cacheTone(cache) {
  const hit = cacheHit(cache);
  if (hit === true) return "ok";
  if (hit === false) return "muted";
  return "info";
}

export function shortId(value, length = 10) {
  const s = String(value ?? "");
  return s.length > length ? `${s.slice(0, length)}…` : s;
}
