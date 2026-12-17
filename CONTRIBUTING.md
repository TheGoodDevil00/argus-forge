# Contributing to Argus Forge

Thanks for your interest in contributing to Argus Forge.

Argus Forge is a spec-first polyglot repository: behavioral contracts, canonical SQL schemas, and cross-language conformance vectors live in [`spec/`](spec/README.md) and are verified identically across `python/`, `go/`, and `rust/`.

## Development Setup

### Prerequisites
- **Python 3.12+** with [`uv`](https://docs.astral.sh/uv/)
- **Go 1.26+** (for `go/`)
- **Rust 1.85+** (`rustup` with `clippy` and `rustfmt`, for `rust/`)
- **Node.js 18+** (for `web/` — zero npm dependencies)
- **Docker** (for live Postgres 16 + PgBouncer + Mailpit integration tests)

### Initial Setup
```bash
make setup        # Install Python runtime + dev dependencies
make stack-up     # Optional: start Postgres 16, PgBouncer (transaction mode), and Mailpit
```

## Architecture Boundaries

All three implementations enforce the same 6-layer dependency DAG in CI (`import-linter` in Python, AST/source tests in Go and Rust):

```
core  <-  resilience  <-  concurrency
core  <-  resilience  <-  db  <-  mail
core  <-  concurrency <-  data  (data may also depend on db)
```

- `core/` depends on the language standard library only.
- `db/` never imports `concurrency/`, `mail/`, or `data/`.
- `data/` never imports `mail/`.

## Spec-First Workflow

When adding or changing behavior in any primitive:

1. **Update the specification first** in [`spec/components/`](spec/components/) (and DDL in [`spec/schema/`](spec/schema/) if stateful).
2. **Add or update conformance vectors** in [`spec/conformance/*.vectors.json`](spec/conformance/) for pure logic (backoff, circuit breaker, rate limiter, keyset cursor codec, SMTP classifier, idempotency hashing, error codes).
3. **Implement and verify parity** across `python/`, `go/`, and `rust/`.
4. **Never commit secrets, personal cloud resource IDs, or local paths.** All AWS/Cloudflare scripts read credentials, profiles, VPC/subnet IDs, and tokens from environment variables or explicit CLI flags.

## Verification Gates

Run the relevant checks before opening a pull request:

```bash
# Python static + unit + conformance + stress
make lint format-check typecheck arch test stress

# Go static + unit + conformance + stress
make go-test

# Rust format + clippy + unit + conformance + stress
make rust-test

# Edge Console syntax check
make web-check

# Live Postgres, PgBouncer, and Mailpit integration tests (requires make stack-up)
ARGUS_RUN_INTEGRATION=1 make integration
make go-integration
make rust-integration
```

For PgBouncer transaction-mode verification, run integration tests against port `6432` with `ARGUS_TEST_PGBOUNCER=1` (matching [`.github/workflows/ci.yml`](.github/workflows/ci.yml)).

## Benchmarks

If your change affects hot-path throughput, pooling, batching, or transaction structure, run the relevant benchmark in [`benchmarks/`](benchmarks/README.md) and include before/after `req/s`, `p50`, `p99`, and error rates in your PR description.
