import { joinUrl } from "./config.js";

export function makeRequestId(prefix = "req") {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return `${prefix}-${crypto.randomUUID()}`;
  }
  return `${prefix}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
}

function safeJson(text) {
  if (!text) return null;
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

function headersToObject(headers) {
  const out = {};
  headers.forEach((value, key) => { out[key] = value; });
  return out;
}

function resourceEntry(url) {
  try {
    const absolute = new URL(url, location.href).href;
    const entries = performance.getEntriesByName(absolute, "resource");
    return entries.length ? entries[entries.length - 1] : null;
  } catch {
    return null;
  }
}

export function extractCdn(headers) {
  const get = (name) => {
    if (!headers) return "";
    if (typeof headers.get === "function") return headers.get(name) || "";
    return headers[name] || "";
  };
  const ray = get("cf-ray");
  const cache = get("cf-cache-status") || get("x-cache") || get("x-cache-status") || get("cdn-cache") || "";
  const pop = ray
    ? ray.split("-").pop()
    : get("x-amz-cf-pop") || get("x-served-by") || get("x-cache-server") || "";
  return {
    cache: cache || null,
    pop: pop || null,
    ray: ray || null,
    age: get("age") || null,
    cacheControl: get("cache-control") || null,
    serverTiming: get("server-timing") || null,
    via: get("via") || null,
    requestId: get("x-request-id") || null,
    cfCacheStatus: get("cf-cache-status") || null,
    xCache: get("x-cache") || null,
  };
}

function parseServerTiming(header) {
  if (!header) return null;
  return header.split(",").map((part) => {
    const pieces = part.trim().split(";");
    const name = pieces.shift();
    const out = { name, duration: null, description: null };
    for (const piece of pieces) {
      const [key, value] = piece.trim().split("=");
      if (key === "dur") out.duration = Number(value);
      if (key === "desc") out.description = String(value || "").replace(/^"|"$/g, "");
    }
    return out;
  }).filter((item) => item.name);
}

function buildTiming(start, end, url, headers) {
  const total = Math.max(0, end - start);
  const entry = resourceEntry(url);
  const timing = {
    total,
    ttfb: null,
    download: null,
    dns: null,
    connect: null,
    tls: null,
    request: null,
    transferSize: null,
    encodedBodySize: null,
    decodedBodySize: null,
    serverTiming: parseServerTiming(headers ? headers.get("server-timing") : null),
  };
  if (entry) {
    timing.ttfb = entry.responseStart > 0 ? Math.max(0, entry.responseStart - entry.startTime) : null;
    timing.download = entry.responseEnd > 0
      ? Math.max(0, entry.responseEnd - Math.max(entry.responseStart, entry.startTime))
      : null;
    timing.dns = Math.max(0, entry.domainLookupEnd - entry.domainLookupStart);
    timing.connect = Math.max(0, entry.connectEnd - entry.connectStart);
    timing.tls = entry.secureConnectionStart > 0 ? Math.max(0, entry.connectEnd - entry.secureConnectionStart) : null;
    timing.request = entry.responseStart > 0 ? Math.max(0, entry.responseStart - entry.requestStart) : null;
    timing.transferSize = entry.transferSize || null;
    timing.encodedBodySize = entry.encodedBodySize || null;
    timing.decodedBodySize = entry.decodedBodySize || null;
  }
  return timing;
}

function errorMessage(data, fallback) {
  if (data && typeof data === "object") {
    if (typeof data.error === "string" && data.error) return data.error;
    if (typeof data.message === "string" && data.message) return data.message;
    if (typeof data.detail === "string" && data.detail) return data.detail;
  }
  return fallback;
}

function networkHint() {
  return "Network error or CORS blocked. Route /api through the same origin as the page, or run the dev proxy with --api <backend-url>.";
}

export class ApiClient {
  constructor({ getSettings, getConfig }) {
    this.getSettings = getSettings;
    this.getConfig = getConfig;
  }

  async request(path, options = {}) {
    const settings = this.getSettings();
    const config = this.getConfig();
    const absolute = Boolean(options.absolute);
    const base = !absolute && typeof options.apiBaseUrl === "string" && options.apiBaseUrl
      ? options.apiBaseUrl
      : settings.apiBaseUrl;
    const url = absolute ? String(path) : joinUrl(base, path);
    const method = (options.method || "GET").toUpperCase();
    const timeoutMs = Math.max(1000, Number(options.timeoutMs || settings.requestTimeoutMs || config.requestTimeoutMs || 10000));
    const requestId = options.noRequestId ? null : (options.requestId || makeRequestId("web"));
    const startedEpoch = Date.now();
    const started = performance.now();

    const headers = new Headers(options.headers || {});
    headers.set("Accept", options.accept || "application/json");
    if (requestId && !headers.has("X-Request-Id")) headers.set("X-Request-Id", requestId);

    let body;
    if (options.json !== undefined) {
      headers.set("Content-Type", "application/json");
      body = JSON.stringify(options.json);
    } else if (options.rawBody !== undefined) {
      body = options.rawBody;
    }

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);

    try {
      const response = await fetch(url, {
        method,
        headers,
        body,
        signal: controller.signal,
        cache: options.cache || "no-store",
        credentials: "same-origin",
        mode: "cors",
        redirect: "follow",
      });
      const text = await response.text();
      const ended = performance.now();
      const data = options.parseJson === false ? null : safeJson(text);
      const byteLength = typeof TextEncoder !== "undefined" ? new TextEncoder().encode(text).length : text.length;
      const result = {
        ok: response.ok,
        status: response.status,
        statusText: response.statusText,
        url,
        method,
        path: options.pathLabel || path,
        apiBase: absolute ? null : base,
        data,
        text,
        bytes: byteLength,
        headers: headersToObject(response.headers),
        cdn: extractCdn(response.headers),
        timing: buildTiming(started, ended, url, response.headers),
        requestId,
        kind: options.kind || "api",
        startedAt: new Date(startedEpoch).toISOString(),
        error: response.ok ? null : errorMessage(data, `${response.status} ${response.statusText}`.trim()),
        network: false,
        timedOut: false,
      };
      return result;
    } catch (error) {
      const ended = performance.now();
      const timedOut = error && error.name === "AbortError";
      return {
        ok: false,
        status: 0,
        statusText: timedOut ? "Timeout" : "Network error",
        url,
        method,
        path: options.pathLabel || path,
        apiBase: absolute ? null : base,
        data: null,
        text: "",
        bytes: 0,
        headers: {},
        cdn: extractCdn(null),
        timing: buildTiming(started, ended, url, null),
        requestId,
        kind: options.kind || "api",
        startedAt: new Date(startedEpoch).toISOString(),
        error: timedOut ? `Request timed out after ${Math.round(timeoutMs)} ms` : networkHint(),
        network: true,
        timedOut,
      };
    } finally {
      clearTimeout(timer);
    }
  }

  createOrder({ sku, sendEmail = false, idempotencyKey, apiBaseUrl }) {
    const config = this.getConfig();
    const body = { sku };
    if (config.sendEmail && config.sendEmail.enabled && sendEmail) {
      body[config.sendEmail.field || "send_email"] = true;
    }
    const key = idempotencyKey || makeRequestId("order");
    const path = config.orders.createPath || "/orders";
    return this.request(path, {
      method: "POST",
      json: body,
      headers: { "Idempotency-Key": key },
      kind: "order",
      pathLabel: path,
      apiBaseUrl,
    }).then((result) => ({ ...result, idempotencyKey: key, sku, sendEmail }));
  }

  health() {
    const path = this.getConfig().health.path || "/healthz";
    return this.request(path, { kind: "health", cache: "no-store", pathLabel: path });
  }

  listOrders() {
    const path = this.getSettings().listPath;
    if (!path) return Promise.resolve(null);
    return this.request(path, { kind: "list", cache: "no-store", pathLabel: path });
  }

  probe(path) {
    return this.request(path, {
      kind: "asset",
      cache: "no-cache",
      parseJson: false,
      absolute: true,
      accept: "text/html,application/xhtml+xml",
      noRequestId: true,
      pathLabel: path,
    });
  }
}
