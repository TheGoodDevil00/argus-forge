#!/usr/bin/env node
/**
 * Argus Forge Edge Console dev server.
 *
 * Serves web/ as static files and reverse-proxies /api/* to a backend, so the
 * browser sees one origin and none of the reference backends need CORS changes.
 *
 * Usage:
 *   node scripts/dev-server.mjs --api http://localhost:8080 --port 4173
 *   API_URL=http://localhost:8080 npm run dev
 */
import { createServer, request as httpRequest } from "node:http";
import { request as httpsRequest } from "node:https";
import { createReadStream, statSync } from "node:fs";
import { extname, resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = resolve(fileURLToPath(new URL("..", import.meta.url)));
const PROXY_PREFIX = "/api";
const HOP_BY_HOP = new Set([
  "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
  "te", "trailers", "transfer-encoding", "upgrade",
]);
const MIME = {
  ".html": "text/html; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".mjs": "text/javascript; charset=utf-8",
  ".json": "application/json; charset=utf-8",
  ".map": "application/json; charset=utf-8",
  ".svg": "image/svg+xml",
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".webp": "image/webp",
  ".ico": "image/x-icon",
  ".woff2": "font/woff2",
  ".txt": "text/plain; charset=utf-8",
};

function usage() {
  console.log(`
Argus Forge Edge Console

  node scripts/dev-server.mjs [options]

Options:
  --api <url>    Backend origin (default: http://localhost:8080)
  --port <n>     Local port (default: 4173)
  --host <h>     Bind address (default: 127.0.0.1)
  -h, --help     Show this help

Environment: API_URL, PORT, HOST
`);
}

function readOptions(argv) {
  const options = {
    api: process.env.API_URL || "http://localhost:8080",
    port: process.env.PORT || "4173",
    host: process.env.HOST || "127.0.0.1",
  };
  for (let i = 0; i < argv.length; i += 1) {
    const raw = argv[i];
    const [flag, inline] = raw.split("=");
    const value = () => inline ?? argv[++i];
    if (flag === "--api") options.api = value();
    else if (flag === "--port" || flag === "-p") options.port = value();
    else if (flag === "--host") options.host = value();
    else if (flag === "--help" || flag === "-h") {
      usage();
      process.exit(0);
    } else {
      console.error(`Unknown option: ${raw}`);
      usage();
      process.exit(1);
    }
  }
  return options;
}

const options = readOptions(process.argv.slice(2));
const port = Number(options.port);
if (!Number.isInteger(port) || port < 1 || port > 65535) {
  console.error(`Invalid port: ${options.port}`);
  process.exit(1);
}

let apiBase;
try {
  apiBase = new URL(options.api);
  if (apiBase.protocol !== "http:" && apiBase.protocol !== "https:") throw new Error("expected http or https");
} catch (error) {
  console.error(`Invalid --api URL "${options.api}": ${error.message}`);
  process.exit(1);
}

const apiPrefixPath = apiBase.pathname.replace(/\/+$/, "");
const transport = apiBase.protocol === "https:" ? httpsRequest : httpRequest;

function logRequest(req, res, startedAt) {
  const cache = res.getHeader("x-cache") || res.getHeader("cf-cache-status") || "";
  const ms = Date.now() - startedAt;
  const time = new Date().toISOString().slice(11, 19);
  console.log(`${time} ${String(req.method).padEnd(4)} ${String(res.statusCode).padEnd(3)} ${String(ms).padStart(4)}ms ${req.url}${cache ? ` cache=${cache}` : ""}`);
}

function proxy(req, res) {
  const incoming = req.url || "/";
  const suffix = incoming.slice(PROXY_PREFIX.length) || "/";
  const subPath = `/${suffix.replace(/^\/+/, "")}`;
  let target;
  try {
    target = new URL(`${apiPrefixPath}${subPath}`, apiBase.origin);
  } catch {
    res.writeHead(400, { "content-type": "application/json; charset=utf-8" });
    res.end(JSON.stringify({ error: "Invalid proxy path" }));
    return;
  }

  const headers = {};
  for (const [key, value] of Object.entries(req.headers)) {
    if (!HOP_BY_HOP.has(key)) headers[key] = value;
  }
  headers.host = apiBase.host;
  headers["x-forwarded-host"] = req.headers.host || "";
  headers["x-forwarded-proto"] = "http";

  const upstream = transport({
    protocol: apiBase.protocol,
    hostname: apiBase.hostname,
    port: apiBase.port || (apiBase.protocol === "https:" ? 443 : 80),
    method: req.method,
    path: `${target.pathname}${target.search}`,
    headers,
  }, (upstreamRes) => {
    res.statusCode = upstreamRes.statusCode || 502;
    for (const [key, value] of Object.entries(upstreamRes.headers)) {
      if (!HOP_BY_HOP.has(key) && value !== undefined) res.setHeader(key, value);
    }
    upstreamRes.pipe(res);
  });

  upstream.on("error", (error) => {
    const message = `Dev proxy could not reach ${apiBase.origin}: ${error.message}`;
    console.error(`[proxy] ${message}`);
    if (!res.headersSent) {
      res.writeHead(502, { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" });
    }
    res.end(JSON.stringify({ error: message }));
  });

  req.pipe(upstream);
}

function serveStatic(req, res) {
  let pathname;
  try {
    pathname = decodeURIComponent(new URL(req.url || "/", "http://localhost").pathname);
  } catch {
    res.writeHead(400, { "content-type": "text/plain; charset=utf-8" });
    res.end("Bad request\n");
    return;
  }

  if (pathname === "/") pathname = "/index.html";
  const filePath = resolve(ROOT, `.${pathname}`);
  if (filePath !== ROOT && !filePath.startsWith(ROOT + sep)) {
    res.writeHead(403, { "content-type": "text/plain; charset=utf-8" });
    res.end("Forbidden\n");
    return;
  }

  let stats;
  try {
    stats = statSync(filePath);
  } catch {
    res.writeHead(404, { "content-type": "text/plain; charset=utf-8", "cache-control": "no-store" });
    res.end(`Not found: ${pathname}\n`);
    return;
  }

  if (stats.isDirectory()) {
    res.writeHead(302, { location: `${pathname.replace(/\/$/, "")}/index.html` });
    res.end();
    return;
  }

  res.writeHead(200, {
    "content-type": MIME[extname(filePath).toLowerCase()] || "application/octet-stream",
    "content-length": stats.size,
    "cache-control": "no-store",
    "x-content-type-options": "nosniff",
  });

  if (req.method === "HEAD") {
    res.end();
    return;
  }
  const stream = createReadStream(filePath);
  stream.on("error", () => res.destroy());
  stream.pipe(res);
}

const server = createServer((req, res) => {
  const startedAt = Date.now();
  res.on("finish", () => logRequest(req, res, startedAt));

  if (req.url === "/__health") {
    res.writeHead(200, { "content-type": "application/json; charset=utf-8" });
    res.end(JSON.stringify({ ok: true, api: apiBase.origin }));
    return;
  }

  if (req.url === PROXY_PREFIX || req.url?.startsWith(`${PROXY_PREFIX}/`) || req.url?.startsWith(`${PROXY_PREFIX}?`)) {
    proxy(req, res);
    return;
  }

  serveStatic(req, res);
});

server.on("error", (error) => {
  if (error.code === "EADDRINUSE") {
    console.error(`Port ${port} is already in use. Pass --port <n> to pick another.`);
  } else {
    console.error(error);
  }
  process.exit(1);
});

server.listen(port, options.host, () => {
  console.log(`Edge console: http://${options.host}:${port}`);
  console.log(`API proxy:    ${PROXY_PREFIX}/* -> ${apiBase.origin}${apiPrefixPath || ""}/*`);
  console.log("Press Ctrl+C to stop.");
});
