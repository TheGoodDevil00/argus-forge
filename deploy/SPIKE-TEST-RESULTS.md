# AWS EC2 Spiky Load Test Results (Go Backend)

**Date:** 2026-12-06  
**Region / Topology:** AWS `ap-south-1a` (single-AZ Free-Tier 3-node VPC stack via [`aws/ec2-go-spike.yaml`](aws/ec2-go-spike.yaml))  
**Runner & Script:** [`aws/ec2_spike.ps1`](aws/ec2_spike.ps1) + `spike_profile` in [`../benchmarks/k6/orders_bench.js`](../benchmarks/k6/orders_bench.js)

## 1. Executive Summary

- **Claim Verified (`> 2,500 req/s` burst support):** Under a live remote EC2 ceiling calibration and a 4-phase open-loop `ramping-arrival-rate` spike test (**100% unique `POST /orders`, 20% outbox emails, strict ACID Postgres durability**), the optimized Go backend (`argus-go-bench:latest`) sustained **`7,094.2 req/s`** (`2.84x` the 2,500 req/s target) for **2 full minutes** (`851,304` peak-hold requests; `1,158,743` total requests over `7m 16s`).
- **Zero Server Failures:** **`0` failed HTTP requests (`failed_rate = 0`)**, `100%` HTTP `201` (`2,317,486 / 2,317,486` k6 checks passed).
- **Zero Memory / Goroutine / FD Leaks:** After LoadGen closed its `1,265` keep-alive connections, Go immediately returned to its exact pre-test baseline (**`17` goroutines**, **`78` FDs** vs. `77` pre-test, **`41.8–42.4 MiB` live heap**, **`70.8–71.0 MiB` `HeapInuse`** vs. `71.2 MiB` pre-test).
- **100% ACID & Outbox Integrity:** `orders = 1,158,743`, `argus_idempotency_keys (COMPLETED) = 1,158,743`, `argus_outbox_events (PENDING = 0, DEAD_LETTER = 0)`, `synchronous_commit = on`, `fsync = on`.

---

## 2. Environment & Hardware Under Test

| Role | EC2 Instance Type | CPU / RAM | Services & Key Configuration |
|---|---|---|---|
| **Go App** | `c7i-flex.large` | 2 vCPU (`Intel Xeon Platinum 8488C`), 4 GiB | `argus-go-bench:latest` (`--network host`), `OrderBatcher` (`ARGUS_BATCH_MAX_SIZE=48`, `2ms` window, `8` workers), `ReplayCache=1`, `ARGUS_POOL_SIZE=48`, `MAX_OVERFLOW=16`, `PgBouncer` prepared statements, `GOMEMLIMIT=2500MiB`, `GOGC=200` |
| **Database** | `m7i-flex.large` | 2 vCPU (`Intel Xeon Platinum 8488C`), 8 GiB | `postgres:16-alpine` (`shared_buffers=1GB`, `synchronous_commit=on`, `fsync=on`, `commit_delay=500`, `commit_siblings=5`), `pgbouncer:v1.26.1-p0` (`transaction` mode, `DEFAULT_POOL_SIZE=32`, `RESERVE_POOL_SIZE=10`, `MAX_PREPARED_STATEMENTS=200`), `mailpit:latest` (`MP_MAX_MESSAGES=5000`) |
| **LoadGen** | `m7i-flex.large` | 2 vCPU (`Intel Xeon Platinum 8488C`), 8 GiB | `grafana/k6:2.4.0` (`PREALLOCATED_VUS=650`, `MAX_VUS=2200`, HTTP keep-alive over private VPC IP) |

---

## 3. EC2 Ceiling Calibration

Executed directly over VPC Ethernet from LoadGen -> Go App (`15s` per concurrency level after `5s` warm-up):

| Scenario | Duration | Total Reqs | Throughput | Errors | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `warmup` (`10` VUs) | `5s` | `10,673` | `2,132.5 req/s` | `0` | `4.58` | `6.46` | `8.13` | `30.26` |
| `steady_c64` | `15s` | `104,156` | `6,939.1 req/s` | `0` | `8.13` | `16.57` | `28.10` | `42.32` |
| `steady_c128` | `15s` | `121,944` | **`8,114.2 req/s`** | `0` | `13.04` | `33.95` | `42.61` | `65.05` |

Using the `8,114.2 req/s` calibrated EC2 ceiling:
- **Baseline (~10%):** `810 req/s`
- **Spike Target (~88%):** `7,150 req/s`

---

## 4. Spiky Load Suite Results (`7m 16s` Open-Loop)

Schedule: `2m` Warm-up (`810 req/s`) -> `15s` Ramp (`810 -> 7,150 req/s`) -> `2m` Hold (`7,150 req/s`) -> `1s` Drop (`7,150 -> 810 req/s`) -> `3m` Recovery (`810 req/s`).

### 4.1 Per-Phase Summary

| Phase | Window | Target RPS | Actual RPS | Requests | Errors | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Warm-up** | `0–120s` | `810` | **`805.1`** | `96,610` | `0` | `2.08` | `4.19` | `6.37` | `57.94` |
| **Spike Ramp** | `120–135s` | `810 -> 7,150` | **`3,674.1`** | `55,112` | `0` | `5.76` | `39.47` | `50.74` | `111.54` |
| **Hold Peak** | `135–255s` | `7,150` | **`7,094.2`** | `851,304` | `0` | `23.53` | `75.43` | `118.30` | `290.28` |
| **Cliff Drop** | `255–256s` | `7,150 -> 810` | `7,074.0` | `7,074` | `0` | `11.18` | `36.91` | `47.30` | `52.69` |
| **Recovery (0–30s)** | `256–286s` | `810` | `884.4` | `26,532` | `0` | `6.06` | `40.49` | `48.18` | `71.95` |
| **Recovery (Steady)** | `286–436s` | `810` | `810.2` | `121,526` | `0` | `2.56` | `36.35` | `45.72` | `89.16` |
| **Recovery (All 3m)** | `256–436s` | `810` | `822.5` | `148,058` | `0` | `2.95` | `37.42` | `46.34` | `89.16` |
| **Post-Drain Steady** | `370–436s` | `810` | `810.0` | — | `0` | `2.09–2.16` | `4.27–5.13` | `8.07–11.75` | `41.45` |

> **Client-side note:** Overall k6 summary recorded `dropped_iterations = 5,932` (`0.51%` of `1,158,743` completed iterations), occurring client-side on the 2-vCPU LoadGen node when scaling up to `1,265` VUs while streaming `1.5 GB` of k6 CSV output during late peak (`t=210–250s`, alongside Postgres checkpoint writeback where single-10s `p99` touched `194.81ms`). **Zero requests dispatched to Go failed.**

### 4.2 Transition Snapshots (1-Second Resolution)

- **Spike Surge (`t=120–134s`):** Smooth monotonic scale-up (`826` -> `2,398` -> `4,088` -> `5,475` -> `6,711 req/s`) with `0` errors and `p50 <= 6.67ms` up through `5,779 req/s` (`t=132s`).
- **Immediate Cliff Drop (`t=255–258s`):** Dropped cleanly from `7,074 req/s` (`t=255s`) -> `3,069 req/s` in-flight bleed (`t=256s`) -> steady **`805 req/s`** (`t=257s`) with `0` errors and zero cascading timeouts.

---

## 5. System Telemetry, Outbox Drain & DB Integrity

- **CPU Headroom (`vmstat`):**
  - **Go App (`c7i-flex.large`, 2 vCPU):** `2–7%` busy during Warm-up, only **`26–38%` busy (`62–74%` idle)** throughout the `7,094 req/s` 2-minute hold, returning to `4–11%` busy in recovery.
  - **DB Node (`m7i-flex.large`, 2 vCPU):** `47–89%` CPU busy (`6–38%` EBS `iowait`) during peak hold (`PG_BGWRITER checkpoints_req=2`). Postgres on 2 vCPUs was the system ceiling while Go still had `> 60%` CPU headroom.
- **Go Memory, GC & Concurrency (`pprof` + `/proc`):**
  - **Pre-test idle (`t=-5s`):** `Alloc = 66.8 MiB`, `HeapInuse = 71.2 MiB`, `VmRSS = 105.7 MiB`, `goroutines = 17`, `fds = 77`, `pgbouncer_sockets = 49`.
  - **Hold Peak:** `VmRSS` peaked at `181.7 MiB` (`t=257s`); `Alloc` bounded around `47.0–121.7 MiB` during hold (`127.2 MiB` max sawtooth peak under `GOGC=200`); `goroutines` scaled proportionally with keep-alive client sockets (`1,265` sockets -> `1,284–1,591` goroutines); `socks_6432` stayed pinned at `50`.
  - **Post-test idle (`t=439–554s`):** Once LoadGen disconnected (`socks_9001 = 0`), goroutines dropped immediately back to **`17`**, `fds` to **`78`**, `Alloc` to **`42.4 MiB`** (`41.8 MiB` at `t=549s`), `HeapInuse` to **`71.0 MiB`**, and `VmRSS` settled at **`143.5 MiB`**.
- **PgBouncer (`SHOW STATS` / `SHOW POOLS`):**
  - `cl_waiting = 0` on every 5-second sample across all phases.
  - `370,017` total DB transactions across calibration + spike (`411,152 µs` cumulative wait = **`1.1 µs/tx`** average pool wait).
- **Outbox Drain Curve During Recovery:**
  - During the `7,094 req/s` hold, order ingestion queued `~1,430` emails/s while `OutboxRelay` + `Mailpit` processed `~600–800` emails/s, buffering **`65,267` `PENDING` outbox events** inside Postgres at `t=255s` without blocking HTTP `POST /orders` responses.
  - During Recovery (`810 req/s`), `OutboxRelay` drained the backlog linearly (`48,186` at `282s` -> `31,319` at `309s` -> `13,884` at `335s` -> `169` at `357s` -> **`5` at `t=362s`**, clearing completely **`106s` after peak ended**). Tail `p95`/`p99` stayed elevated at `~38–51ms` during EBS-heavy drain (`wa=34–50%`) and snapped straight back to baseline (`p50=2.09–2.16ms`, `p95=4.27–5.13ms`, `p99=8.07–11.75ms`) from `t=370s` onward.
- **Post-Test Audit (`calibration.json`):**
  - `hetzner_bench_orders`: **`1,158,743`**
  - `argus_idempotency_keys` (`COMPLETED`): **`1,158,743`** (`1:1` exact match)
  - `argus_outbox_events`: `PENDING = 0`, `DEAD_LETTER = 0`, `SENT = 198,884` (older `SENT` rows pruned cleanly in 1k batches by retention cleanup)
  - `Mailpit`: `SMTPAccepted = 277,957`, `SMTPRejected = 0` (includes calibration + spike runs)
  - `synchronous_commit = on`, `fsync = on`

---

## 6. Teardown & Billing Audit

CloudFormation stack `argus-go-spike` and its S3 artifact bucket were deleted immediately after artifact retrieval; post-teardown `aws ec2 describe-instances`, `describe-volumes`, and `cloudformation list-stacks` confirmed **0** running/stopped EC2 instances, **0** orphaned EBS volumes, and **0** active stacks.
