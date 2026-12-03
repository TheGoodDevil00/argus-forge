.PHONY: setup lint typecheck arch test conformance integration stress bench stack-up stack-down go-test go-integration rust-test rust-integration all-test

PYTHON_DIR := python
GO_DIR := go-implementation
RUST_DIR := rust-implementation
UV := uv

setup:
	cd $(PYTHON_DIR) && $(UV) sync --extra dev

lint:
	cd $(PYTHON_DIR) && $(UV) run ruff check src tests examples ../benchmarks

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

go-test:
	cd $(GO_DIR) && go vet ./... && go test ./tests/unit ./tests/conformance ./tests/stress -count=1

go-integration:
	cd $(GO_DIR) && ARGUS_RUN_INTEGRATION=1 go test ./tests/integration -count=1

rust-test:
	cd $(RUST_DIR) && cargo clippy --all-targets -- -D warnings && cargo test --tests

rust-integration:
	cd $(RUST_DIR) && ARGUS_RUN_INTEGRATION=1 cargo test --test integration -- --ignored --test-threads=1

all-test: lint typecheck arch test stress go-test rust-test

bench:
	cd $(PYTHON_DIR) && $(UV) run python ../benchmarks/bench_worker_pool.py

stack-up:
	docker compose -f deploy/docker-compose.yml up -d

stack-down:
	docker compose -f deploy/docker-compose.yml down -v
