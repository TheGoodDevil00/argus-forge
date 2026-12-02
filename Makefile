.PHONY: setup lint typecheck arch test conformance integration stress bench stack-up stack-down

PYTHON_DIR := python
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

bench:
	cd $(PYTHON_DIR) && $(UV) run python ../benchmarks/bench_worker_pool.py

stack-up:
	docker compose -f deploy/docker-compose.yml up -d

stack-down:
	docker compose -f deploy/docker-compose.yml down -v
