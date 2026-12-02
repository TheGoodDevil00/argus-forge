# Argus Forge (Python)

Async-first backend component library targeting Python >= 3.12, SQLAlchemy 2.0 (`asyncpg`), and `aiosmtplib`.

## Installation

```bash
cd python
uv sync --extra dev
```

## Running Checks

```bash
uv run ruff check src tests examples ../benchmarks
uv run mypy src
uv run lint-imports
uv run pytest tests/unit tests/conformance tests/stress
```

See [examples/](examples/README.md) for runnable end-to-end patterns.
