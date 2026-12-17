# Argus Forge Benchmarks

This document consolidates the reproducible benchmarks across Argus Forge's Python, Go, and Rust implementations, local 2-vCPU container runs, AWS EC2 soak and spike deployments, and Cloudflare edge caching verification.

Every throughput and latency figure below comes from recorded runs with `synchronous_commit = on`, `fsync = on`, ACID PostgreSQL writes, and transactional outbox delivery enabled.

---

## 1. AWS EC2 3-Node Go Spike Test (`7,094.2 req/s` Peak Hold)

Full telemetry, 1-second transition analysis, outbox drain curve, and DB audit: [`deploy/SPIKE-TEST-RESULTS.md`](../deploy/SPIKE-TEST-RESULTS.md).

- **Topology:** Single-AZ AWS `ap-south-1a` (`deploy/aws/ec2-go-spike.yaml`), 3 isolated nodes:
  - **Go Backend:** `c7i-flex.large` (2 vCPU, 4 GiB RAM) — `argus-go-bench` with durable micro-batch coalescer (`ARGUS_BATCH_MAX_SIZE=48`, `2ms` window, `8` workers), bounded replay cache, PgBouncer prepared statements
  - **Database:** `m7i-flex.large` (2 vCPU, 8 GiB RAM) — `postgres:16-alpine` (`synchronous_commit=on`, `fsync=on`), `pgbouncer:v1.26.1-p0` (`POOL_MODE=transaction`), `mailpit`
  - **LoadGen:** `m7i-flex.large` (2 vCPU, 8 GiB RAM) — `grafana/k6:2.4.0` over private VPC IP
- **Workload:** 100% unique `POST /orders` with `Idempotency-Key`, atomic `orders` + `argus_idempotency_keys` + 20% `argus_outbox_events` email delivery.
- **Ceiling Calibration:** `steady_c128` peaked at **`8,114.2 req/s`** (`p50=13.04 ms`, `p99=42.61 ms`, `0` errors).

| Phase | Window | Target RPS | Actual RPS | Requests | Errors | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Warm-up** | `0–120s` | 810 | **805.1** | 96,610 | 0 | 2.08 | 4.19 | 6.37 | 57.94 |
| **Spike Ramp** | `120–135s` | 810 -> 7,150 | **3,674.1** | 55,112 | 0 | 5.76 | 39.47 | 50.74 | 111.54 |
| **Hold Peak** | `135–255s` | 7,150 | **7,094.2** | 851,304 | 0 | 23.53 | 75.43 | 118.30 | 290.28 |
| **Cliff Drop** | `255–256s` | 7,150 -> 810 | 7,074.0 | 7,074 | 0 | 11.18 | 36.91 | 47.30 | 52.69 |
| **Recovery (Steady)** | `286–436s` | 810 | 810.2 | 121,526 | 0 | 2.56 | 36.35 | 45.72 | 89.16 |
| **Post-Drain Steady** | `370–436s` | 810 | 810.0 | — | 0 | 2.09–2.16 | 4.27–5.13 | 8.07–11.75 | 41.45 |

- **Integrity & Stability:** `1,158,743` orders matched `1,158,743` `COMPLETED` idempotency keys (`1:1`), `0` HTTP server failures (`0.51%` client-side k6 dropped iterations on the 2-vCPU LoadGen during late peak CSV streaming), `65,267` buffered outbox events drained cleanly in `106s` after peak, and Go returned to `17` goroutines / `78` FDs / `41.8–42.4 MiB` live heap post-test.

---

## 2. Local 2-vCPU Cross-Language Comparison (Python, Go, Rust)

Measured on a **Windows 11 + WSL2** host (`AMD Ryzen 7 7445HS`, 6C/12T, 15.3 GiB RAM) with the backend and data stack pinned to 2 CPU cores (`cpuset=0,1`, 4 GiB total RAM: `postgres:16-alpine` 2560 MiB, backend 1024 MiB, `edoburu/pgbouncer:v1.26.1-p0` transaction mode 256 MiB, `mailpit` 256 MiB) and load generators isolated on `cpuset=2-11`.

### 2.1 k6 HTTP 5-Run Mean (`POST /orders` + PgBouncer + 20% Outbox Email)

Driven by `grafana/k6:2.4.0` over HTTP/1.1 keep-alive against Python (`uvicorn` 2 workers + `uvloop` + `httptools`), Go (`net/http` + `pgxpool`), and Rust (`axum` + `tokio-postgres`). Raw results: [`benchmarks/k6/k6_results.json`](../benchmarks/k6/k6_results.json) (recorded from commit `5e73d09431abdfb5f1825062117d7f2b8dd3eea6`, `git_dirty: true`). All 5 runs across all 3 backends recorded `0` HTTP errors, `0` failed checks, and exactly `100` DB rows on `replay_c64` (`0` dropped iterations for Go/Rust; `13` dropped in Python Run 4 `open_loop_150rps`).

| Scenario | Backend | Reqs (Mean) | Throughput (req/s) | avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | max (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **Steady `c=20`** (`20s`) | Python | 6,162 | 307.6 | 66.00 | 62.22 | 112.64 | 153.86 | 234.76 |
| **Steady `c=20`** (`20s`) | Go | 22,768 | 1,137.6 | 17.52 | 16.22 | 30.03 | 40.63 | 89.94 |
| **Steady `c=20`** (`20s`) | Rust | 24,145 | 1,206.5 | 16.56 | 15.28 | 28.03 | 40.51 | 107.98 |
| **Steady `c=32`** (`20s`) | Python | 6,377 | 317.8 | 100.75 | 95.51 | 156.72 | 202.26 | 265.76 |
| **Steady `c=32`** (`20s`) | Go | 22,564 | 1,127.1 | 28.45 | 25.87 | 48.99 | 84.65 | 191.20 |
| **Steady `c=32`** (`20s`) | Rust | 24,548 | 1,226.4 | 26.07 | 24.90 | 42.13 | 59.70 | 127.14 |
| **Steady `c=64`** (`20s`) | Python | 6,350 | 314.9 | 202.87 | 188.56 | 333.60 | 409.37 | 612.26 |
| **Steady `c=64`** (`20s`) | Go | 23,803 | 1,186.9 | 53.86 | 51.42 | 76.36 | 96.51 | 137.27 |
| **Steady `c=64`** (`20s`) | Rust | 26,560 | 1,325.3 | 48.29 | 46.76 | 64.57 | 83.45 | 131.74 |
| **Idempotency Replay `c=64`** (`15s`, 100 keys) | Python | 7,691 | 483.5 | 125.49 | 115.22 | 233.10 | 281.14 | 445.43 |
| **Idempotency Replay `c=64`** (`15s`, 100 keys) | Go | 28,093 | 1,827.1 | 34.17 | 33.13 | 45.65 | 54.85 | 85.03 |
| **Idempotency Replay `c=64`** (`15s`, 100 keys) | Rust | 30,402 | 1,983.6 | 31.64 | 31.07 | 40.75 | 49.42 | 77.49 |
| **Open-Loop `150 req/s`** (`20s` arrival rate) | Python | 2,998 | 149.8 | 18.76 | 11.18 | 53.81 | 133.09 | 212.66 |
| **Open-Loop `150 req/s`** (`20s` arrival rate) | Go | 3,001 | 150.0 | 3.62 | 3.10 | 7.33 | 12.01 | 28.57 |
| **Open-Loop `150 req/s`** (`20s` arrival rate) | Rust | 3,001 | 150.0 | 3.21 | 2.82 | 5.40 | 9.58 | 26.72 |
| **Ramping Stress** (`10->20->50->100->0` VUs, `35s`) | Python | 10,532 | 300.9 | 147.15 | 120.00 | 353.09 | 452.59 | 692.12 |
| **Ramping Stress** (`10->20->50->100->0` VUs, `35s`) | Go | 40,259 | 1,150.2 | 37.76 | 33.54 | 81.80 | 99.23 | 141.38 |
| **Ramping Stress** (`10->20->50->100->0` VUs, `35s`) | Rust | 42,638 | 1,218.1 | 35.61 | 32.43 | 71.85 | 87.53 | 161.59 |

<details>
<summary>Full k6 per-run breakdown (Runs 1–5 for Python, Go, and Rust)</summary>

#### Python Per-Run Breakdown
| Scenario | Run | Reqs | Throughput (req/s) | avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | max (ms) | Dropped |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Steady `c=20` | 1 | 4,718 | 235.5 | 84.68 | 80.48 | 166.88 | 222.96 | 356.46 | 0 |
| Steady `c=20` | 2 | 6,206 | 309.6 | 64.40 | 60.69 | 104.99 | 145.68 | 201.79 | 0 |
| Steady `c=20` | 3 | 6,595 | 329.2 | 60.57 | 56.67 | 99.11 | 132.62 | 188.42 | 0 |
| Steady `c=20` | 4 | 6,813 | 340.1 | 58.64 | 55.16 | 95.10 | 130.93 | 214.44 | 0 |
| Steady `c=20` | 5 | 6,476 | 323.2 | 61.70 | 58.11 | 97.14 | 137.12 | 212.69 | 0 |
| Steady `c=32` | 1 | 5,684 | 282.6 | 112.82 | 108.42 | 168.57 | 207.74 | 254.85 | 0 |
| Steady `c=32` | 2 | 6,647 | 331.6 | 96.27 | 91.09 | 145.62 | 185.48 | 248.10 | 0 |
| Steady `c=32` | 3 | 6,550 | 326.5 | 97.75 | 92.88 | 151.67 | 195.88 | 257.67 | 0 |
| Steady `c=32` | 4 | 6,549 | 326.7 | 97.71 | 91.11 | 163.13 | 235.53 | 315.40 | 0 |
| Steady `c=32` | 5 | 6,456 | 321.7 | 99.19 | 94.08 | 154.62 | 186.67 | 252.77 | 0 |
| Steady `c=64` | 1 | 5,738 | 284.7 | 223.78 | 201.84 | 388.05 | 490.05 | 744.13 | 0 |
| Steady `c=64` | 2 | 6,454 | 320.8 | 198.79 | 187.27 | 326.65 | 407.43 | 606.63 | 0 |
| Steady `c=64` | 3 | 6,518 | 323.1 | 197.24 | 184.45 | 321.12 | 385.53 | 632.80 | 0 |
| Steady `c=64` | 4 | 6,612 | 328.0 | 194.20 | 181.42 | 314.16 | 379.66 | 575.05 | 0 |
| Steady `c=64` | 5 | 6,427 | 318.0 | 200.34 | 187.81 | 318.02 | 384.20 | 502.68 | 0 |
| Idempotency Replay `c=64` | 1 | 6,982 | 432.3 | 137.81 | 124.54 | 263.68 | 319.37 | 531.65 | 0 |
| Idempotency Replay `c=64` | 2 | 7,883 | 497.0 | 122.11 | 112.50 | 222.63 | 272.69 | 498.94 | 0 |
| Idempotency Replay `c=64` | 3 | 7,865 | 496.7 | 122.39 | 112.81 | 227.81 | 277.54 | 408.85 | 0 |
| Idempotency Replay `c=64` | 4 | 8,043 | 507.4 | 119.84 | 110.78 | 220.13 | 260.23 | 396.16 | 0 |
| Idempotency Replay `c=64` | 5 | 7,681 | 484.4 | 125.29 | 115.45 | 231.23 | 275.85 | 391.53 | 0 |
| Open-Loop `150 req/s` | 1 | 3,000 | 149.9 | 42.73 | 24.25 | 138.32 | 204.59 | 318.87 | 0 |
| Open-Loop `150 req/s` | 2 | 3,000 | 150.0 | 9.72 | 7.63 | 21.99 | 43.97 | 104.91 | 0 |
| Open-Loop `150 req/s` | 3 | 3,001 | 150.0 | 10.89 | 7.96 | 25.16 | 62.14 | 115.23 | 0 |
| Open-Loop `150 req/s` | 4 | 2,988 | 149.3 | 20.34 | 8.50 | 57.88 | 304.32 | 441.40 | 13 |
| Open-Loop `150 req/s` | 5 | 3,001 | 150.0 | 10.12 | 7.56 | 25.70 | 50.41 | 82.89 | 0 |
| Ramping Stress | 1 | 8,201 | 234.3 | 186.35 | 150.03 | 462.35 | 580.63 | 875.93 | 0 |
| Ramping Stress | 2 | 11,335 | 323.8 | 134.55 | 109.85 | 312.83 | 395.71 | 550.57 | 0 |
| Ramping Stress | 3 | 11,013 | 314.6 | 138.42 | 114.89 | 323.06 | 406.26 | 577.84 | 0 |
| Ramping Stress | 4 | 11,537 | 329.6 | 132.08 | 110.46 | 303.83 | 389.69 | 590.13 | 0 |
| Ramping Stress | 5 | 10,574 | 302.0 | 144.36 | 114.76 | 363.35 | 490.65 | 866.10 | 0 |

#### Go Per-Run Breakdown
| Scenario | Run | Reqs | Throughput (req/s) | avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | max (ms) | Dropped |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Steady `c=20` | 1 | 22,541 | 1,125.7 | 17.63 | 16.40 | 30.31 | 37.88 | 68.50 | 0 |
| Steady `c=20` | 2 | 21,681 | 1,083.5 | 18.34 | 16.75 | 31.71 | 45.38 | 101.00 | 0 |
| Steady `c=20` | 3 | 24,787 | 1,238.6 | 16.04 | 15.08 | 26.81 | 33.16 | 78.18 | 0 |
| Steady `c=20` | 4 | 23,472 | 1,173.4 | 16.94 | 15.49 | 29.41 | 45.19 | 120.04 | 0 |
| Steady `c=20` | 5 | 21,358 | 1,066.8 | 18.62 | 17.40 | 31.93 | 41.52 | 81.97 | 0 |
| Steady `c=32` | 1 | 24,025 | 1,199.7 | 26.54 | 25.60 | 40.88 | 50.48 | 87.40 | 0 |
| Steady `c=32` | 2 | 22,963 | 1,147.3 | 27.77 | 26.74 | 43.34 | 53.22 | 96.11 | 0 |
| Steady `c=32` | 3 | 22,950 | 1,146.4 | 27.80 | 25.53 | 50.07 | 68.22 | 182.68 | 0 |
| Steady `c=32` | 4 | 19,230 | 960.5 | 33.19 | 25.67 | 67.95 | 198.33 | 483.75 | 0 |
| Steady `c=32` | 5 | 23,654 | 1,181.8 | 26.96 | 25.80 | 42.71 | 53.02 | 106.04 | 0 |
| Steady `c=64` | 1 | 24,635 | 1,229.5 | 51.88 | 50.10 | 70.19 | 84.12 | 121.42 | 0 |
| Steady `c=64` | 2 | 24,714 | 1,233.4 | 51.72 | 50.06 | 69.22 | 82.30 | 129.81 | 0 |
| Steady `c=64` | 3 | 23,956 | 1,195.5 | 53.38 | 51.23 | 74.03 | 91.56 | 134.02 | 0 |
| Steady `c=64` | 4 | 21,591 | 1,073.6 | 59.28 | 54.38 | 96.77 | 142.68 | 192.52 | 0 |
| Steady `c=64` | 5 | 24,118 | 1,202.8 | 53.02 | 51.33 | 71.57 | 81.89 | 108.56 | 0 |
| Idempotency Replay `c=64` | 1 | 27,947 | 1,825.1 | 34.28 | 32.99 | 46.48 | 65.49 | 116.82 | 0 |
| Idempotency Replay `c=64` | 2 | 28,944 | 1,883.2 | 33.11 | 32.75 | 41.17 | 47.07 | 70.19 | 0 |
| Idempotency Replay `c=64` | 3 | 26,048 | 1,693.0 | 36.83 | 34.89 | 51.92 | 57.72 | 75.78 | 0 |
| Idempotency Replay `c=64` | 4 | 28,806 | 1,863.3 | 33.27 | 32.14 | 46.36 | 54.30 | 78.89 | 0 |
| Idempotency Replay `c=64` | 5 | 28,721 | 1,870.7 | 33.37 | 32.88 | 42.30 | 49.64 | 83.46 | 0 |
| Open-Loop `150 req/s` | 1 | 3,001 | 150.0 | 3.88 | 3.72 | 5.42 | 6.97 | 13.12 | 0 |
| Open-Loop `150 req/s` | 2 | 3,001 | 150.0 | 3.06 | 2.96 | 3.88 | 5.41 | 10.26 | 0 |
| Open-Loop `150 req/s` | 3 | 3,001 | 150.0 | 4.96 | 3.02 | 18.52 | 33.44 | 84.66 | 0 |
| Open-Loop `150 req/s` | 4 | 3,000 | 150.0 | 3.16 | 2.91 | 4.80 | 8.13 | 19.77 | 0 |
| Open-Loop `150 req/s` | 5 | 3,000 | 150.0 | 3.05 | 2.91 | 4.04 | 6.09 | 15.05 | 0 |
| Ramping Stress | 1 | 37,299 | 1,065.6 | 40.63 | 36.02 | 90.34 | 114.87 | 160.05 | 0 |
| Ramping Stress | 2 | 43,211 | 1,234.5 | 35.05 | 30.85 | 76.97 | 89.88 | 132.57 | 0 |
| Ramping Stress | 3 | 40,735 | 1,163.7 | 37.20 | 32.35 | 80.66 | 97.16 | 140.07 | 0 |
| Ramping Stress | 4 | 38,042 | 1,086.9 | 39.84 | 36.65 | 82.58 | 99.67 | 145.38 | 0 |
| Ramping Stress | 5 | 42,007 | 1,200.2 | 36.07 | 31.84 | 78.44 | 94.57 | 128.82 | 0 |

#### Rust Per-Run Breakdown
| Scenario | Run | Reqs | Throughput (req/s) | avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | max (ms) | Dropped |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Steady `c=20` | 1 | 22,512 | 1,125.1 | 17.65 | 16.34 | 31.36 | 43.75 | 66.56 | 0 |
| Steady `c=20` | 2 | 26,674 | 1,332.6 | 14.90 | 14.30 | 23.79 | 29.74 | 61.23 | 0 |
| Steady `c=20` | 3 | 22,179 | 1,108.2 | 17.93 | 15.97 | 30.38 | 50.19 | 219.80 | 0 |
| Steady `c=20` | 4 | 23,324 | 1,165.8 | 17.04 | 15.17 | 30.08 | 48.01 | 124.53 | 0 |
| Steady `c=20` | 5 | 26,035 | 1,301.1 | 15.26 | 14.62 | 24.56 | 30.87 | 67.78 | 0 |
| Steady `c=32` | 1 | 25,267 | 1,262.6 | 25.22 | 24.60 | 38.18 | 48.10 | 86.04 | 0 |
| Steady `c=32` | 2 | 25,907 | 1,294.2 | 24.61 | 24.07 | 37.44 | 50.08 | 80.98 | 0 |
| Steady `c=32` | 3 | 22,021 | 1,100.0 | 28.96 | 26.47 | 53.53 | 86.49 | 120.88 | 0 |
| Steady `c=32` | 4 | 23,658 | 1,181.9 | 26.96 | 25.10 | 45.18 | 70.67 | 267.41 | 0 |
| Steady `c=32` | 5 | 25,888 | 1,293.5 | 24.63 | 24.29 | 36.33 | 43.15 | 80.37 | 0 |
| Steady `c=64` | 1 | 27,013 | 1,347.9 | 47.31 | 46.20 | 61.81 | 73.90 | 123.37 | 0 |
| Steady `c=64` | 2 | 28,030 | 1,398.6 | 45.61 | 44.77 | 58.06 | 66.46 | 90.33 | 0 |
| Steady `c=64` | 3 | 26,669 | 1,331.0 | 47.92 | 46.89 | 61.59 | 75.49 | 102.59 | 0 |
| Steady `c=64` | 4 | 23,692 | 1,182.0 | 53.97 | 50.09 | 81.78 | 131.05 | 243.65 | 0 |
| Steady `c=64` | 5 | 27,394 | 1,367.1 | 46.66 | 45.86 | 59.61 | 70.35 | 98.77 | 0 |
| Idempotency Replay `c=64` | 1 | 26,675 | 1,731.6 | 35.91 | 35.07 | 47.51 | 59.31 | 108.12 | 0 |
| Idempotency Replay `c=64` | 2 | 31,677 | 2,068.3 | 30.25 | 29.80 | 38.65 | 45.82 | 63.06 | 0 |
| Idempotency Replay `c=64` | 3 | 30,692 | 2,007.6 | 31.20 | 30.86 | 39.02 | 45.42 | 63.49 | 0 |
| Idempotency Replay `c=64` | 4 | 31,680 | 2,067.5 | 30.23 | 29.69 | 38.94 | 45.90 | 75.39 | 0 |
| Idempotency Replay `c=64` | 5 | 31,286 | 2,043.2 | 30.61 | 29.92 | 39.64 | 50.63 | 77.39 | 0 |
| Open-Loop `150 req/s` | 1 | 3,000 | 150.0 | 3.16 | 2.95 | 4.41 | 6.40 | 19.61 | 0 |
| Open-Loop `150 req/s` | 2 | 3,001 | 150.0 | 4.11 | 2.83 | 10.86 | 24.07 | 77.22 | 0 |
| Open-Loop `150 req/s` | 3 | 3,001 | 150.0 | 2.92 | 2.73 | 4.03 | 6.00 | 14.89 | 0 |
| Open-Loop `150 req/s` | 4 | 3,001 | 150.0 | 2.92 | 2.78 | 3.91 | 5.75 | 12.14 | 0 |
| Open-Loop `150 req/s` | 5 | 3,000 | 150.0 | 2.92 | 2.80 | 3.79 | 5.69 | 9.73 | 0 |
| Ramping Stress | 1 | 43,273 | 1,236.3 | 35.00 | 31.49 | 73.43 | 84.40 | 114.33 | 0 |
| Ramping Stress | 2 | 41,385 | 1,182.3 | 36.60 | 32.92 | 70.78 | 87.23 | 246.10 | 0 |
| Ramping Stress | 3 | 39,363 | 1,124.6 | 38.50 | 36.79 | 72.05 | 89.71 | 198.06 | 0 |
| Ramping Stress | 4 | 44,516 | 1,271.8 | 34.02 | 30.56 | 71.71 | 85.86 | 120.86 | 0 |
| Ramping Stress | 5 | 44,655 | 1,275.7 | 33.92 | 30.40 | 71.29 | 90.44 | 128.57 | 0 |

</details>

### 2.2 Python Optimization Progression (PgBouncer + `execute_idempotent_tx`)

| Run | Workload | Throughput (req/s) | p50 (ms) | p99 (ms) | Notes |
|---|---|---:|---:|---:|---|
| Baseline (`NullPool`, 2-phase idempotency) | 1,500 reqs, `c=32` | 72.9 | 436.91 | 489.22 | 0 errors |
| Optimized (warm client pool, 1-tx CTE) | 1,200 reqs, `c=20` | 242.5 | 78.23 | 148.81 | 0 errors; pool checkout p50 0.014 ms |
| Optimized (same concurrency as baseline) | 1,200 reqs, `c=32` | 225.6 | 133.09 | 245.09 | 0 errors; pool checkout p50 0.015 ms |
| Idempotency replay (`c=64`) | 1,500 reqs, `c=64` | 330.7 | 179.86 | 316.91 | 0 errors; 0 duplicate DB writes |
| Sustained load (`60s`) | 13,810 reqs, `c=20` | 229.9 | 82.74 | 164.30 | 0 errors; 0 CPU throttles |
| Soak (`13m`, 15s buckets) | `c=20` | 236.85 mean (242.55 med) | 80.48 mean | 158.02 mean | Min 169.9 req/s, max 250.5 req/s |

### 2.3 Component Microbenchmarks (2-vCPU Stack)

| Component | Workload | Python | Go | Rust |
|---|---|---:|---:|---:|
| `WorkerPool` (`64` workers) | 2,000 async jobs | 30,599 jobs/s (`0.065 s`) | **50,370 jobs/s** (`0.040 s`) | 28,051 jobs/s (`0.071 s`)* |
| Bulk Postgres `COPY` | 5,000 rows | `0.011 s` | `0.011 s` | `0.011 s` |
| Bulk Chunked `INSERT` | 5,000 rows | `0.040 s` | **`0.027 s`** | **`0.027 s`** |
| Row-by-Row `INSERT` | 500 rows | `0.190 s` | **`0.100 s`** | `0.116 s` |
| Keyset vs. `OFFSET` (depth 10k) | 50k rows | `0.74 ms` vs `5.50 ms` | **`0.40 ms`** vs `1.28 ms` | `1.02 ms` vs `3.16 ms` |
| Keyset vs. `OFFSET` (depth 45k) | 50k rows | `0.74 ms` vs `3.52 ms` | **`0.48 ms`** vs `4.47 ms` | `1.71 ms` vs `6.00 ms` |
| Pooled `SmtpTransport` (`10` conns) | 100 messages | 807.7 msg/s (`0.124 s`) | **1,739.3 msg/s** (`0.057 s`) | 1,195.7 msg/s (`0.084 s`) |

*\*Rust `WorkerPool` uses 1ms `tokio::time::sleep` timers, which hit WSL2 virtualized timer slack (~2.16ms actual sleep per 1ms request).*

---

## 3. AWS EC2 1-Hour Go Soak (`2 × c7i-flex.large`, `ap-south-1`)

**Scope & caveats:** Go-only stability soak at `350.00 req/s` (~30% of Go's 2-vCPU steady capacity) proving 1-hour leak-free stability, not saturation headroom. Binary (`go1.27.4` `linux/amd64`, `CGO_ENABLED=0`) built from commit `6610af92` (`go/` unchanged since `62fcfa5`). Deployed via [`deploy/aws/ec2-go-benchmark.yaml`](../deploy/aws/ec2-go-benchmark.yaml) and [`deploy/aws/ec2_soak.ps1`](../deploy/aws/ec2_soak.ps1). Raw telemetry: [`benchmarks/ec2_soak/`](../benchmarks/ec2_soak/).

- **Requests & Throughput:** `1,260,001` HTTP `201` requests in `3,600s` (`350.00 req/s` sustained), `0` failed requests, `0` dropped iterations, `2,520,002 / 2,520,002` checks passed.
- **Latency (`http_req_duration`):** `min=1.734 ms`, `avg=2.926 ms`, `p50=2.582 ms`, `p90=3.501 ms`, `p95=4.673 ms`, `p99=8.592 ms`, `p99.9=19.961 ms`, `max=228.046 ms`.
- **DB & Outbox Final State:** `1,260,001` orders / `COMPLETED` idempotency rows, `252,023` `SENT` outbox events (peak `PENDING=26`, drained to `0`), `0` wait events in `pg_stat_activity`.

| Process / Container (`240` samples) | Start | End | Min | Avg | Max | Notes |
|---|---|---|---:|---:|---:|---|
| `argus-go-bench` (host RSS / FDs) | `20,408 KB` / `53` | `19,768 KB` / `41` | `19,476 KB` / `41` | `20,147.4 KB` / `77.33` | `21,424 KB` / `93` | Zero memory/FD leak |
| `argus-postgres` (CPU / Mem) | `1.78%` / `61.50 MiB` | `4.96%` / `586.50 MiB` | `1.78%` / `61.50 MiB` | `36.32%` / `366.83 MiB` | `106.25%` / `616.30 MiB` | `2.5 GiB` container limit |
| `argus-pgbouncer` (CPU / Mem) | `0.35%` / `8.38 MiB` | `0.34%` / `8.29 MiB` | `0.34%` / `7.91 MiB` | `5.42%` / `8.27 MiB` | `6.87%` / `8.43 MiB` | `256 MiB` limit |
| `argus-mailpit` (CPU / Mem) | `0.00%` / `17.12 MiB` | `0.00%` / `14.59 MiB` | `0.00%` / `14.59 MiB` | `3.46%` / `29.34 MiB` | `11.85%` / `32.13 MiB` | `256 MiB` limit |

<details>
<summary>5-minute soak window breakdown (00–60m)</summary>

| 5-Min Window | Requests | Throughput (req/s) | avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | p99.9 (ms) | max (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `00-05` | 104,875 | 349.58 | 2.859 | 2.540 | 4.666 | 8.903 | 15.989 | 30.995 |
| `05-10` | 105,000 | 350.00 | 2.858 | 2.552 | 4.575 | 8.433 | 14.769 | 40.465 |
| `10-15` | 105,000 | 350.00 | 2.857 | 2.551 | 4.383 | 8.259 | 17.184 | 73.608 |
| `15-20` | 105,000 | 350.00 | 2.866 | 2.554 | 4.605 | 7.915 | 15.818 | 37.423 |
| `20-25` | 104,998 | 349.99 | 2.896 | 2.552 | 4.819 | 8.095 | 15.836 | 38.506 |
| `25-30` | 105,002 | 350.01 | 2.912 | 2.593 | 4.377 | 7.983 | 22.286 | 228.046 |
| `30-35` | 105,000 | 350.00 | 2.940 | 2.590 | 4.686 | 8.578 | 22.465 | 53.381 |
| `35-40` | 105,000 | 350.00 | 2.920 | 2.600 | 4.461 | 8.282 | 20.918 | 44.105 |
| `40-45` | 105,000 | 350.00 | 2.922 | 2.603 | 4.416 | 8.380 | 19.430 | 43.561 |
| `45-50` | 105,000 | 350.00 | 3.036 | 2.618 | 5.060 | 9.273 | 23.582 | 89.470 |
| `50-55` | 105,001 | 350.00 | 3.034 | 2.613 | 5.064 | 9.955 | 22.905 | 59.167 |
| `55-60` | 104,999 | 350.00 | 3.017 | 2.625 | 4.824 | 9.799 | 21.603 | 39.110 |

</details>

---

## 4. Cloudflare Edge Cache Correctness & 90-Minute Zipfian Soak

Executed with [`deploy/cloudflare/edge-cache-worker/`](../deploy/cloudflare/edge-cache-worker/), [`deploy/aws/catalog_origin.py`](../deploy/aws/catalog_origin.py), and [`benchmarks/cache_soak_runner.py`](../benchmarks/cache_soak_runner.py) over a live Cloudflare Worker + AWS EC2 origin (`ap-south-1`):

- **Correctness Suite (`24/24` passed, `100%`):** Verified both tag-based `purge` (`MISS -> HIT -> HIT -> MISS -> HIT`, TTLs `60s–3600s`) and natural `ttl_expiry` (`MISS -> HIT -> HIT -> EXPIRED -> HIT`, TTLs `2s–8s`) with strict origin version monotonicity (`v1 -> v2 -> v2`).
- **90-Minute Zipfian Soak (`5,400s`, `81,001` requests at `15.0 req/s`, `0` errors, `1,497` SKUs):**
  - **Hit Ratio:** **`88.09%`** overall (`71.41%` cold start -> **`89.05%`** settled window; `71,351 HIT`, `1,497 MISS`, `8,153 EXPIRED`).
  - **Edge Latency:** `HIT` `p50=7.11 ms` / `p95=11.43 ms` / `p99=18.75 ms` vs. `MISS/EXPIRED` `p50=18.45 ms` / `p95=22.89 ms` / `p99=36.30 ms`.
  - **Origin Egress Offload:** **`89.02%`** wire-byte offload (`214.86 MB` served at edge vs. `23.60 MB` leaving AWS origin; `291.38 B/req` linear origin egress vs. `2,652.55 B/req` edge bytes).
