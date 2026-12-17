# Local & Cloud Deployment Infrastructure

Infrastructure templates and scripts for running Argus Forge locally (Docker Compose) and reproducing the AWS EC2 and Cloudflare edge benchmarks.

## Local Integration Stack

Spins up Postgres 16, PgBouncer (`POOL_MODE=transaction`), and Mailpit (local SMTP sink + Web UI):

```bash
docker compose -f deploy/docker-compose.yml up -d
```

For CPU/memory-pinned 2-vCPU benchmark runs (matching [`docs/benchmarks.md`](../docs/benchmarks.md)):

```bash
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.bench.yml up -d
```

- **Postgres:** `postgresql+asyncpg://argus:argus@localhost:5432/argus_forge` (port `5432`)
- **PgBouncer:** `postgresql+asyncpg://argus:argus@localhost:6432/argus_forge` (port `6432`)
- **Mailpit SMTP / UI:** `localhost:1025` / `http://localhost:8025`

Tear down:

```bash
docker compose -f deploy/docker-compose.yml down -v
```

## AWS EC2 & Cloudflare Edge Templates

All cloud orchestration scripts read credentials and resource IDs from CLI flags or environment variables (`AWS_PROFILE`, `ARGUS_AWS_VPC_ID`, `ARGUS_AWS_SUBNET_ID`, `ARGUS_AWS_ROUTE_TABLE_ID`, `ARGUS_PURGE_TOKEN`). No personal account IDs, VPC IDs, or tokens are hardcoded.

| Artifact | Purpose |
|---|---|
| [`aws/ec2-go-spike.yaml`](aws/ec2-go-spike.yaml) · [`aws/ec2_spike.ps1`](aws/ec2_spike.ps1) | 3-node single-AZ EC2 spike stack (`c7i-flex.large` Go + `m7i-flex.large` DB & k6). Verified results: [`SPIKE-TEST-RESULTS.md`](SPIKE-TEST-RESULTS.md) (`7,094.2 req/s` peak hold). |
| [`aws/ec2-go-benchmark.yaml`](aws/ec2-go-benchmark.yaml) · [`aws/ec2_soak.ps1`](aws/ec2_soak.ps1) | 2-node EC2 1-hour soak stack (`350 req/s`, `1,260,001` HTTP `201`s, zero leaks). |
| [`aws/argus-edge-backend.yaml`](aws/argus-edge-backend.yaml) · [`aws/deploy_backends.ps1`](aws/deploy_backends.ps1) | Multi-backend EC2 origin (Python, Go, Rust + Caddy TLS) and [`aws/catalog_origin.py`](aws/catalog_origin.py) cache-correctness origin. |
| [`cloudflare/edge-cache-worker/`](cloudflare/edge-cache-worker/) · [`aws/cf_cache_soak.ps1`](aws/cf_cache_soak.ps1) | Cloudflare Worker edge cache proxy (`ORIGIN_BASE_URL` and `PURGE_TOKEN` via Worker env) + 90-minute Zipfian soak runner. |
| [`aws/ec2-tenancy-controller.yaml`](aws/ec2-tenancy-controller.yaml) · [`aws/ec2_tenancy.ps1`](aws/ec2_tenancy.ps1) | Multi-tenancy EC2 benchmark controller + VictoriaMetrics/Grafana telemetry stack. |
