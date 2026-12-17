.PHONY: setup lint format-check typecheck arch test conformance integration stress bench-test go-test go-integration rust-test rust-integration web-check all-test bench stack-up stack-down

PYTHON_DIR := python
GO_DIR := go
RUST_DIR := rust
WEB_DIR := web
UV := uv

setup:
	cd $(PYTHON_DIR) && $(UV) sync --extra dev

lint:
	cd $(PYTHON_DIR) && $(UV) run ruff check src tests examples ../benchmarks

format-check:
	cd $(PYTHON_DIR) && $(UV) run ruff format --check src tests examples

typecheck:
	cd $(PYTHON_DIR) && $(UV) run mypy src

arch:
	cd $(PYTHON_DIR) && $(UV) run lint-imports

test:
	cd $(PYTHON_DIR) && $(UV) run pytest tests/unit tests/conformance

conformance:
	cd $(PYTHON_DIR) && $(UV) run pytest tests/conformance

integration:
	cd $(PYTHON_DIR) && $(UV) run pytest tests/integration

stress:
	cd $(PYTHON_DIR) && $(UV) run pytest tests/stress

bench-test:
	PYTHONPATH=. $(PYTHON_DIR)/.venv/bin/python -m unittest discover -s benchmarks/tenancy -p "test_*.py" -v

go-test:
	cd $(GO_DIR) && go vet ./... && go test ./tests/unit ./tests/conformance ./tests/stress ./examples/... ./benchmarks/... -count=1

go-integration:
	cd $(GO_DIR) && ARGUS_RUN_INTEGRATION=1 go test ./tests/integration -count=1

rust-test:
	cd $(RUST_DIR) && cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test --tests

rust-integration:
	cd $(RUST_DIR) && ARGUS_RUN_INTEGRATION=1 cargo test --test integration -- --ignored --test-threads=1

web-check:
	cd $(WEB_DIR) && npm run check

all-test: lint format-check typecheck arch test stress go-test rust-test web-check

bench:
	cd $(PYTHON_DIR) && $(UV) run python ../benchmarks/bench_worker_pool.py

stack-up:
	docker compose -f deploy/docker-compose.yml up -d

stack-down:
	docker compose -f deploy/docker-compose.yml down -v
