# Argus Forge Edge Console

A dependency-free static frontend for the Argus Forge reference APIs. It creates
real orders, shows the captured responses, polls origin health, and surfaces the
CDN headers and browser timings that matter when comparing Python, Go, and Rust
behind a CDN.

The three reference backends are untouched. The app talks to the exact contracts
they already expose:

| Call | Contract |
| --- | --- |
| `POST /orders` | `Idempotency-Key` header, `{"sku":"plan-0"}` body, `201 {"order_id":1,"sku":"plan-0"}` |
| `GET /healthz` | `200 {"healthy":true,...}` or `503` when unhealthy |

There is no `GET /orders` in the reference APIs. Orders in the table are captured
from successful `POST /orders` responses in this browser (`localStorage`), so the
UI never invents a read endpoint that the backend does not have. Replaying a row
reuses its original `Idempotency-Key` to demonstrate deduplication.

## Quick start

```powershell
cd web
npm run dev
```

Then open <http://127.0.0.1:4173>. The dev server proxies `/api/*` to
`http://localhost:8080` and serves `web/` on the same origin, so no CORS changes
are needed in any backend.

Point it at a different backend:

```powershell
node scripts/dev-server.mjs --api http://localhost:8000 --port 4173
```

`API_URL`, `PORT`, and `HOST` environment variables are also supported. There are
no npm dependencies; Node 18+ is enough.

Preview the UI without a backend: <http://127.0.0.1:4173/?demo=1>

## Wiring the reference backends

| Backend | Run it (existing repo instructions) | Typical API base |
| --- | --- | --- |
| Go | `cd go-implementation` then `go run ./examples/httpadapter/cmd` | `http://localhost:8080` |
| Rust | `cd rust-implementation` then `cargo run --example http_adapter` | `http://127.0.0.1:8080` |
| Python | Mount `OrdersApp` from [`python/examples/05_http_asgi_adapter.py`](../python/examples/05_http_asgi_adapter.py) in FastAPI/Litestar/Starlette and run your ASGI server | whatever port your server uses |

All three need the same Postgres/DSN setup they already require. Then start the
console with `--api` pointed at that port:

```powershell
# Go
node scripts/dev-server.mjs --api http://localhost:8080

# Rust
node scripts/dev-server.mjs --api http://127.0.0.1:8080

# Python (replace with your ASGI server's port)
node scripts/dev-server.mjs --api http://localhost:8000
```

If the backend is on another machine:

```powershell
node scripts/dev-server.mjs --api http://192.0.2.10:8080 --host 0.0.0.0
```

## What the UI does

- **Create order** sends `POST /orders` with a new UUID `Idempotency-Key` per
  request. Quantity sends that many sequential requests, which keeps latencies
  comparable. The optional email switch adds `send_email: true`; the reference
  adapters ignore it unless they support the outbox side-effect.
- **Orders** persists the real responses locally and shows latency plus the edge
  POP/cache header seen on the response. No response, no row. Each row is labeled
  with the API base that produced it, so Python, Go, and Rust captures can share
  one history without id collisions.
- **Replay** reuses the original key and sends it to the base that produced the
  row, even after you switch the connection. A same `order_id` comes back on a
  healthy backend; the row is marked `replayed`.
- **Health** polls `/healthz` and renders `components` when the backend returns
  them (Go/Rust do; the Python example returns the top-level flag).
- **Edge delivery** probes `./index.html` with a revalidating browser cache
  request and shows `cf-cache-status`/`x-cache`, `age`, `cf-ray`/`x-amz-cf-pop`,
  and TTFB.
- **Request log** records every API and probe request with status, duration,
  transfer size, cache state, and headers. Export it as JSON with **Export JSON**.
- **Connection settings** persist a custom API base, timeout, poll interval, and
  an optional order list path (only for a backend that actually has one).
- **Demo preview** (`?demo=1`) renders realistic sample data and sends nothing.

CDN headers captured automatically on each response:

```
cf-cache-status, x-cache, x-cache-status, cdn-cache, age, cache-control,
cf-ray, x-amz-cf-pop, x-served-by, server-timing, via, x-request-id
```

Cross-origin responses only expose these to JavaScript when the CDN sends
`Access-Control-Expose-Headers`. Same-origin `/api` routing avoids the problem
entirely.

## Production routing (recommended)

Serve `web/` from the CDN and route `/api/*` to the backend origin. Keep the
browser on one origin; do not add backend CORS code.

### CloudFront + S3

1. Upload `web/` to an S3 origin (or any static origin).
2. Add a second origin for the backend.
3. Create a cache behavior for `/api/*`:
   - Allowed methods: `GET, HEAD, OPTIONS, PUT, POST, PATCH, DELETE`.
   - Cache policy: **CachingDisabled** (orders and health must not be cached).
   - Origin request policy: **AllViewer** or an allow-list that forwards
     `Idempotency-Key`, `X-Request-Id`, `Content-Type`, and `Accept`.
   - The reference backends expose `/orders` and `/healthz`, not `/api/*`.
     Strip the prefix at the edge with a CloudFront Function on viewer requests
     (skip this only if a router in front of the API already serves `/api/*`):
     ```js
     function handler(event) {
       event.request.uri = event.request.uri.replace(/^\/api/, "");
       return event.request;
     }
     ```
4. Leave the default behavior pointing at S3. `index.html` and `config.json`
   should have a short TTL; hashed assets can be long-lived. (This app does not
   hash assets, so keep the default TTL modest.)
5. CloudFront exposes `x-cache`, `x-amz-cf-pop`, and `age`; the console reads
   them without extra configuration.

If the API must live on a different hostname, terminate CORS at the CDN with a
response headers policy (`Access-Control-Allow-Origin`, allowed headers including
`Idempotency-Key`, `X-Request-Id`, `Content-Type`, and `Accept`, plus
`Access-Control-Expose-Headers` for the CDN headers above) rather than changing
the backend.

### Cloudflare Pages / Workers

Put `web/` behind Pages and add a Worker route for `/api/*`:

```js
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (!url.pathname.startsWith("/api/")) return env.ASSETS.fetch(request);
    const target = new URL(url.pathname.slice(4) + url.search, env.API_ORIGIN);
    return fetch(new Request(target, request));
  },
};
```

Cloudflare adds `cf-cache-status`, `cf-ray`, and `age`; the console detects them.

### Nginx

```nginx
server {
    listen 443 ssl;
    server_name edge.example.com;

    root /srv/argus-web;
    index index.html;

    location / {
        try_files $uri $uri/ /index.html;
    }

    location /api/ {
        proxy_pass http://127.0.0.1:8080/;   # trailing slash strips /api/
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_set_header Idempotency-Key $http_idempotency_key;
        proxy_set_header X-Request-Id $http_x_request_id;
        proxy_buffering off;
    }
}
```

## Configuration

Edit `web/config.json` (served fresh on each load), or override at runtime with
the settings dialog or `?api=`:

| Key | Default | Meaning |
| --- | --- | --- |
| `apiBaseUrl` | `/api` | Same-origin prefix of the API |
| `orders.createPath` | `/orders` | Order creation path |
| `orders.listPath` | `null` | Optional read endpoint; leave `null` for the reference APIs |
| `health.path` | `/healthz` | Health path |
| `health.pollMs` | `15000` | Health poll interval (clamped 5s–5min) |
| `requestTimeoutMs` | `10000` | Fetch timeout (clamped 1s–60s) |
| `skuOptions` | `plan-0`…`plan-4` | SKU select options |
| `defaultSku` | `plan-0` | Initial SKU |
| `sendEmail.enabled` | `true` | Show the email side-effect switch |
| `sendEmail.field` | `send_email` | JSON field used when the switch is on |
| `edgeProbePath` | `./index.html` | Asset probed for CDN cache headers |
| `demoMode` | `false` | Force demo data |

Runtime overrides are stored in `localStorage`; **Reset** restores the values
from `config.json`. `?api=https://api.example.com` overrides the base for one
load (the backend must then send CORS headers).

## Verifying locally

```powershell
cd web
npm run check        # syntax checks all browser modules and the dev server
npm run dev
```

Test sequence:

1. **Create order** → expect `201`, one row with order id, latency, POP/cache.
2. **Replay** the row → expect the same order id and a `replayed` badge.
3. **Check now** on health → expect the component list from Go/Rust.
4. **Probe** → inspect `cache`, `age`, POP, and TTFB in the edge card.
5. **Export JSON** → keep a record of headers and timings for a CDN comparison.

## Notes and limits

- This is a visual edge/CDN console, not a load generator. Use
  [`benchmarks/k6/orders_bench.js`](../benchmarks/k6/orders_bench.js) for req/s,
  p50, and p99 under load; use this app to confirm real browser requests, cache
  headers, POP selection, and idempotent replay behavior.
- `POST` responses are not cacheable at a CDN. Expect `DYNAMIC`, `MISS`, or no
  cache status on order traffic; cache hits are meaningful on the static app and
  on any deliberately cacheable health or list endpoint.
- `/healthz` should stay uncached (`no-store`) unless you intentionally want edge
  caching. The reference adapters do not set `Cache-Control`, so configure
  caching in the CDN.
- Detailed resource timing (`TTFB`, DNS, connect) is only visible cross-origin
  when the server sends `Timing-Allow-Origin`. Cross-origin header visibility
  also requires `Access-Control-Expose-Headers`. Same-origin `/api` avoids both.
- Order history is per browser and capped at 200 rows. It is not a database
  view; clearing site data clears it.
- Replay targets the API base recorded on the row, even if the current connection
  points elsewhere. If that backend is gone, the replay fails; clear the stale
  rows.
- The Python file in `python/examples/` is an ASGI adapter demo, not a standalone
  server. Run it through the framework's server, then proxy to that port.
