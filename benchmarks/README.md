# Argus Forge Benchmarks

Reproducible microbenchmarks, cross-language k6 HTTP suites, AWS EC2 soak/spike harnesses, edge-cache verification, and multi-tenancy tooling.

See [`docs/benchmarks.md`](../docs/benchmarks.md) and [`deploy/SPIKE-TEST-RESULTS.md`](../deploy/SPIKE-TEST-RESULTS.md) for full measured results and caveats.

## Component Microbenchmarks (Python)

| Benchmark | What it measures | Requires Docker stack? |
|---|---|---|
| [`bench_worker_pool.py`](bench_worker_pool.py) | Throughput and latency across worker counts and queue bounds | No |
| [`bench_bulk_insert.py`](bench_bulk_insert.py) | Row-by-row inserts vs. chunked `INSERT` vs. Postgres `COPY` | Yes (`make stack-up`) |
| [`bench_keyset_vs_offset.py`](bench_keyset_vs_offset.py) | `OFFSET` degradation at depth vs. `O(log N)` keyset seek | Yes (`make stack-up`) |
| [`bench_smtp_sender.py`](bench_smtp_sender.py) | Messages/sec against Mailpit with pooled vs. unpooled SMTP | Yes (`make stack-up`) |

Run from `python/`:

```bash
uv run python ../benchmarks/bench_worker_pool.py
```

Go and Rust equivalents live in [`go/benchmarks/cmd/bench/`](../go/benchmarks/cmd/bench/) and [`rust/src/bin/bench.rs`](../rust/src/bin/bench.rs).

## End-to-End k6 HTTP Suite (Python, Go, Rust)

Drives `grafana/k6:2.4.0` against identical containerized `POST /orders` backends (`execute_idempotent_tx` + PgBouncer warm pool + `ConcurrencyLimiter(64)` + `TokenBucketRateLimiter` + `OutboxRelay` 20% email to Mailpit) pinned to `cpuset=0,1` / `1024m`:

- [`http_bench_server.py`](http_bench_server.py) & [`Dockerfile.python-bench`](Dockerfile.python-bench) — Python (`uvicorn` + `uvloop` + `httptools`)
- [`k6/orders_bench.js`](k6/orders_bench.js) — k6 scenarios (`warmup`, `steady_c20`, `steady_c32`, `steady_c64`, `replay_c64`, `open_loop_150rps`, `ramping_stress`, `spike_profile`)
- [`k6/run_k6_suite.py`](k6/run_k6_suite.py) — Orchestrator writing [`k6/k6_results.json`](k6/k6_results.json)

Run from repository root with the pinned Docker stack up:

```bash
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.bench.yml up -d
python benchmarks/k6/run_k6_suite.py
```

## Cloud, Edge & Multi-Tenancy Suites

- **EC2 1-Hour Go Soak telemetry:** [`ec2_soak/`](ec2_soak/) (`argus_soak_metrics.log`, `backend_scores.json`, `soak_scores.json`)
- **Cloudflare Edge Cache correctness & Zipfian soak:** [`cache_soak_runner.py`](cache_soak_runner.py)
- **Multi-tenancy campaign runner & SLO analyzer:** [`tenancy/`](tenancy/) and [`k6/tenancy_bench.js`](k6/tenancy_bench.js) (unit tests runnable via `PYTHONPATH=. python -m unittest discover -s benchmarks/tenancy -p "test_*.py"`)
