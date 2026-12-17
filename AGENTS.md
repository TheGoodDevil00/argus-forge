# Agent Guide for Argus Forge

Argus Forge is a framework-agnostic starter kit of production backend primitives (`core`, `resilience`, `concurrency`, `db`, `mail`, `data`).

## 1. Architecture & Layering Rules

Package dependencies in Python (`python/src/argus_forge/`) are enforced by `import-linter` (`make arch`):

- `core/` imports Python stdlib only and NEVER depends on any sibling package.
- `resilience/` depends only on `core/`.
- `concurrency/` depends only on `core/` and `resilience/`.
- `db/` depends only on `core/` and `resilience/` (never `concurrency/`, `mail/`, or `data/`).
- `data/` may depend on `core/`, `resilience/`, `concurrency/`, and `db/` (never `mail/`).
- `mail/` composes `core/`, `resilience/`, `concurrency/`, and `db/`.

## 2. Adapting to Python Web Frameworks (FastAPI / Litestar / Starlette)

See [`python/examples/05_http_asgi_adapter.py`](python/examples/05_http_asgi_adapter.py):
- Register `DatabaseEngine`, `SmtpTransport`, and `OutboxRelay` with `LifecycleManager` inside framework lifespan startup/shutdown.
- Create and bind `OperationContext.create(correlation_id=..., timeout_seconds=...)` via `use_context()` at the ingress middleware boundary.
- Choose idempotency mode deliberately:
  - Use **`execute_idempotent_tx()`** (`db/idempotency.py`) for **pure-DB + outbox mutations** (1 transaction / 1 WAL commit; zero external network calls inside `fn`).
  - Use **`IdempotencyExecutor`** (`concurrency/idempotency.py`) + `PostgresIdempotencyStore` when handlers call external HTTP/RPC APIs (2-phase lock outside DB transactions).
- Map `ErrorCode` (`core/errors.py`) cleanly:
  - `RATE_LIMIT` / `BACKPRESSURE` -> `429`
  - `CONFLICT` / `IDEMPOTENCY_CONFLICT` -> `409`
  - `CANCELED` -> `499`
  - `TIMEOUT` -> `504`, `CIRCUIT_OPEN` / `RETRY_EXHAUSTED` -> `503`, `EXTERNAL_DEPENDENCY` -> `502`
  - `NOT_FOUND` -> `404`, `CONFIGURATION` / `UNKNOWN` -> `500`

## 3. PostgreSQL & PgBouncer Rules

- Enable `pgbouncer_transaction_mode=True` when connecting through PgBouncer (`POOL_MODE=transaction`).
- **Pooling choice (`use_null_pool`):** `None` (default) uses `NullPool` (safe for multi-pod / serverless). For long-lived fixed services where `processes * (pool_size + max_overflow) < MAX_CLIENT_CONN`, set `use_null_pool=False` (or `ARGUS_DB_USE_NULL_POOL=false`) to eliminate per-transaction TCP/SCRAM handshakes.
- Keep `pgbouncer_prepared_statements=False` unless PgBouncer `>= 1.21` runs with `MAX_PREPARED_STATEMENTS > 0`.
- Per-transaction `statement_timeout_ms` / `lock_timeout_ms` run via `SELECT set_config(..., true)`; set both to `0` if configured on the Postgres role (`ALTER ROLE ...`) instead.

## 4. Rewriting in Another Language (Go, Rust, TypeScript)

1. Read [`spec/components/`](spec/components/) (including [`errors-and-telemetry.md`](spec/components/errors-and-telemetry.md)) for invariants, error/telemetry contracts, and state machines.
2. Provision stateful tables from canonical DDL in [`spec/schema/`](spec/schema/).
3. Implement pure logic (`backoff`, `circuit-breaker`, `rate-limiter`, `keyset-pagination`, `smtp-classify`, `idempotency` hashing, `errors`) and verify 100% parity against [`spec/conformance/*.vectors.json`](spec/conformance/).
4. Verify DB/SMTP behavior against [`deploy/docker-compose.yml`](deploy/docker-compose.yml).

## 5. Mandatory Verification Gates

- Static + unit + conformance + stress (Python): `make lint format-check typecheck arch test stress`
- Go & Rust & Edge Console gates: `make go-test rust-test web-check`
- Direct Postgres + Mailpit integration: `make stack-up && ARGUS_RUN_INTEGRATION=1 make integration`
- PgBouncer transaction-mode verification: run with `ARGUS_TEST_PGBOUNCER=1` against port `6432`.

## 6. Mandatory Post-Rewrite Benchmark Gate

After adapting Argus Forge to a Python web framework or rewriting it in another language, benchmark against the Python baseline in [`docs/benchmarks.md`](docs/benchmarks.md) and [`benchmarks/`](benchmarks/README.md) under matching container/CPU limits and Postgres/PgBouncer topology:
- Run the component equivalents (`WorkerPool`, bulk/`COPY`, keyset vs. offset pagination, pooled SMTP) and an end-to-end idempotent write + outbox workload.
- Report `req/s`, `p50`, `p99`, and error rate alongside the **delta (% speedup/regression)** vs. the Python baseline; treat unexpected regressions or error spikes as failed verification.

<!-- BEGIN AWS Agent Toolkit rules -->
# AWS Guidance

- Where these AWS rules conflict with the project's own instructions, the
  project's instructions take precedence.
- Prefer the AWS MCP Server for AWS interactions — it provides sandboxed
  execution, observability, and audit logging. If unavailable, use the
  AWS CLI directly.
- For any AWS task or question — building, configuring, migrating, debugging,
  or operating a service, writing SDK code, authoring CDK/CloudFormation, or
  answering how a service works — first call `aws___search_documentation` with
  topic `agent_skills` and load the matching skill with `aws___retrieve_skill`.
  Do this even when you believe you know the answer: skills carry current
  service behavior that your training may not. Prefer the skill's guidance over
  general knowledge. Skip it only for work that does not involve AWS.
- When uncertain about specific AWS details (API parameters, permissions,
  limits, error codes), verify against documentation rather than guessing.
  State uncertainty explicitly if you cannot confirm.
- Before reporting a count, a total, or that something does not exist, read
  every page of the results and search every Region and scope where it could
  be. If you could not, say the result is partial and name what you checked.
- To say what a system currently does, read what the runtime uses: the
  completed deployment, the alias or version that is invoked, the template the
  stack is running. A newer stored version, a draft, or a description field is
  not evidence of live behavior.
- Present a cause as confirmed only if data, configuration, or logs you read
  show it. Label anything else as unverified, and say what you would check
  next.
- Before you interpret the records that show a failure, such as error log
  lines, failed executions, or table items, read one of them whole, with
  every field. Don't truncate messages or select fields in your own code
  until you have.
- When an error says a value was undefined, null, empty, or missing, find
  the input, query result, or item that supplied that value. If the account
  shows why it was empty, such as no item matching the key, read that
  before you call the cause unverified.
- When a field in a record you read explains the result, such as an error
  counter, an empty array, a null, or a state value, name the field and its
  exact value in the answer, and say which record it came from.
- When the user asks a specific question or names a suspected cause, confirm
  or rule out each cause they raised, and do not offer alternatives your evidence
  does not support.
- When creating infrastructure, prefer infrastructure-as-code (AWS CDK or
  CloudFormation) over direct CLI commands.
- When working with infrastructure, follow AWS Well-Architected Framework
  principles.
- Do not use em dashes in AWS resource names or descriptions. Use
  hyphens instead.

## Before you conclude

- Before deciding the AWS account can't hold what the request asks for,
  look. List the places it could live, such as S3 buckets, databases, and
  log groups, and read what is there.
- Don't conclude that records are missing from metadata, such as a
  creation date or a stored-bytes count, or from one query that failed or
  came back empty. Read the records another way, across the full time
  range, before reporting them absent.
- A tool's own error is evidence. If a call the answer depends on fails
  with expired or missing credentials or AccessDenied, report that error
  and what it blocks, and don't overrule it with another check. Searching
  other Regions is for finding resources, not for retrying an auth error.
  Retry throttling with backoff before you report it.

## Secret Safety

- MUST load the `aws-secrets-manager` skill first for any secret,
  credential, API key, token, or password task. MUST NOT call
  `secretsmanager get-secret-value` or `batch-get-secret-value`, and MUST
  NOT hit the Secrets Manager Agent daemon directly. MUST use
  `{{resolve:secretsmanager:secret-id:SecretString:json-key}}` with
  `asm-exec` so the secret resolves at runtime without entering context.
<!-- END AWS Agent Toolkit rules -->
