# Argus Forge Benchmarks

Microbenchmarks and integration benchmarks to measure throughput, latency, and scaling directly:

| Benchmark | What it proves | Requires Docker stack? |
|---|---|---|
| [bench_worker_pool.py](bench_worker_pool.py) | Throughput and latency across worker counts and queue bounds | No |
| [bench_bulk_insert.py](bench_bulk_insert.py) | Row-by-row inserts vs chunked `INSERT` vs Postgres `COPY` | Yes (`deploy/docker-compose.yml`) |
| [bench_keyset_vs_offset.py](bench_keyset_vs_offset.py) | `OFFSET` degradation at depth vs `O(log N)` keyset seek | Yes (`deploy/docker-compose.yml`) |
| [bench_smtp_sender.py](bench_smtp_sender.py) | Messages/sec against Mailpit with pooled vs unpooled SMTP | Yes (`deploy/docker-compose.yml`) |

Run from `python/`:
```bash
uv run python ../benchmarks/bench_worker_pool.py
```

## End-to-End k6 HTTP Suite (Python, Go, Rust)

Runs `grafana/k6:latest` against identical containerized HTTP backends (`POST /orders` with `execute_idempotent_tx` + PgBouncer warm pool + `ConcurrencyLimiter(64)` + `TokenBucketRateLimiter` + `OutboxRelay` 20% email to Mailpit) pinned to `cpuset=0,1` / `1024m`:

- [http_bench_server.py](http_bench_server.py) & [Dockerfile.python-bench](Dockerfile.python-bench) — Python (`uvicorn` + `uvloop` + `httptools`)
- [k6/orders_bench.js](k6/orders_bench.js) — k6 scenarios (`warmup`, `steady_c20`, `steady_c32`, `steady_c64`, `replay_c64`, `open_loop_150rps`, `ramping_stress`)
- [k6/run_k6_suite.py](k6/run_k6_suite.py) — Orchestrator writing [k6/k6_results.json](k6/k6_results.json)

Run from repository root with the pinned Docker stack up:
```bash
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.bench.yml up -d
python benchmarks/k6/run_k6_suite.py
```
