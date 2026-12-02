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
