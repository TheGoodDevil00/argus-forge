# Local Integration Infrastructure

Spins up Postgres 16, PgBouncer (transaction pooling), and Mailpit (local SMTP sink + Web UI).

## Start / Stop

```bash
docker compose -f deploy/docker-compose.yml up -d
```

For CPU/memory-pinned benchmark runs (matching `README.md` and `benchmarks/README.md`):

```bash
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.bench.yml up -d
```

- **Postgres:** `postgresql+asyncpg://argus:argus@localhost:5432/argus_forge`
- **PgBouncer:** `postgresql+asyncpg://argus:argus@localhost:6432/argus_forge`
- **Mailpit SMTP:** `localhost:1025` (Web UI at `http://localhost:8025`)

Run integration tests:
```bash
cd python
ARGUS_RUN_INTEGRATION=1 uv run pytest tests/integration
```

Tear down:
```bash
docker compose -f deploy/docker-compose.yml down -v
```
