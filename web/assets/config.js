export const DEFAULT_CONFIG = {
  brand: { name: "Argus Forge", product: "Edge Console" },
  apiBaseUrl: "/api",
  orders: { createPath: "/orders", listPath: null },
  health: { path: "/healthz", pollMs: 15000 },
  requestTimeoutMs: 10000,
  skuOptions: ["plan-0", "plan-1", "plan-2", "plan-3", "plan-4"],
  defaultSku: "plan-0",
  sendEmail: { enabled: true, field: "send_email", default: false },
  edgeProbePath: "./index.html",
  demoMode: false,
};

function isPlainObject(value) {
  return value != null && typeof value === "object" && !Array.isArray(value);
}

function merge(base, override) {
  if (!isPlainObject(base)) return override ?? base;
  if (!isPlainObject(override)) return base;
  const out = { ...base };
  for (const [key, value] of Object.entries(override)) {
    out[key] = isPlainObject(value) && isPlainObject(base[key]) ? merge(base[key], value) : value;
  }
  return out;
}

export async function loadConfig() {
  let file = {};
  try {
    const response = await fetch("./config.json", { cache: "no-store" });
    if (response.ok) {
      const parsed = await response.json();
      if (isPlainObject(parsed)) file = parsed;
    }
  } catch {
    /* Keep defaults when the config is missing or unreadable. */
  }
  return merge(DEFAULT_CONFIG, file);
}

export function resolveSettings(config, stored = {}, search = "") {
  const settings = {
    apiBaseUrl: typeof stored.apiBaseUrl === "string" && stored.apiBaseUrl.trim()
      ? stored.apiBaseUrl.trim()
      : config.apiBaseUrl,
    requestTimeoutMs: Number(stored.requestTimeoutMs) || config.requestTimeoutMs,
    healthPollMs: Number(stored.healthPollMs) || config.health.pollMs,
    listPath: stored.listPath === undefined
      ? (config.orders.listPath || null)
      : (typeof stored.listPath === "string" && stored.listPath.trim() ? stored.listPath.trim() : null),
  };
  const query = new URLSearchParams(search);
  const api = query.get("api");
  if (api && api.trim()) settings.apiBaseUrl = api.trim();
  return settings;
}

export function joinUrl(base, path) {
  const rawPath = String(path ?? "");
  if (/^https?:\/\//i.test(rawPath)) return rawPath;
  const rawBase = String(base ?? "").trim();
  const baseClean = rawBase === "/" ? "" : rawBase.replace(/\/+$/, "");
  const pathClean = rawPath ? (rawPath.startsWith("/") ? rawPath : `/${rawPath}`) : "";
  if (!baseClean) return pathClean || "/";
  return `${baseClean}${pathClean}`;
}
