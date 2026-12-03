"""Run the full k6 HTTP benchmark suite across Python, Go, and Rust backends."""

from __future__ import annotations

import argparse
import json
import platform
import subprocess
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
K6_DIR = Path(__file__).resolve().parent
NETWORK = "deploy_default"
PG_DSN = "postgresql://argus:argus@pgbouncer:5432/argus_forge"
PY_PG_DSN = "postgresql+asyncpg://argus:argus@pgbouncer:5432/argus_forge"

BACKENDS: list[dict[str, Any]] = [
    {
        "name": "python",
        "label": "Python (uvicorn + uvloop)",
        "container": "argus-k6-python",
        "image": "argus-python-http-bench:latest",
        "port": 9000,
        "cmd": [],
        "env": {
            "ARGUS_DB_DSN": PY_PG_DSN,
            "ARGUS_PGBOUNCER": "1",
            "ARGUS_SMTP_HOST": "mailpit",
            "ARGUS_SMTP_PORT": "1025",
            # Dockerfile.python-bench runs uvicorn --workers 2, so per-worker caps below
            # total 24/12 pool, 64 limiter, 10000/2000 rate limiter, and 10 relay workers.
            "ARGUS_POOL_SIZE": "12",
            "ARGUS_MAX_OVERFLOW": "6",
            "ARGUS_LIMITER_CAP": "32",
            "ARGUS_RATE_PER_SEC": "5000",
            "ARGUS_RATE_CAP": "1000",
            "ARGUS_RELAY_CONCURRENCY": "5",
        },
    },
    {
        "name": "go",
        "label": "Go (net/http + pgxpool)",
        "container": "argus-k6-go",
        "image": "argus-go-bench:latest",
        "port": 9001,
        "cmd": [
            "--mode",
            "http_e2e_server",
            "--host",
            "0.0.0.0",
            "--port",
            "9001",
            "--dsn",
            PG_DSN,
            "--pgbouncer",
            "--smtp-host",
            "mailpit",
            "--smtp-port",
            "1025",
        ],
        "env": {
            "ARGUS_POOL_SIZE": "24",
            "ARGUS_MAX_OVERFLOW": "12",
            "ARGUS_LIMITER_CAP": "64",
            "ARGUS_RATE_PER_SEC": "10000",
            "ARGUS_RATE_CAP": "2000",
            "ARGUS_RELAY_CONCURRENCY": "10",
        },
    },
    {
        "name": "rust",
        "label": "Rust (axum + tokio-postgres)",
        "container": "argus-k6-rust",
        "image": "argus-rust-bench:latest",
        "port": 9002,
        "cmd": [
            "--mode",
            "http_e2e_server",
            "--host",
            "0.0.0.0",
            "--port",
            "9002",
            "--dsn",
            PG_DSN,
            "--pgbouncer",
            "--smtp-host",
            "mailpit",
            "--smtp-port",
            "1025",
        ],
        "env": {
            "ARGUS_POOL_SIZE": "24",
            "ARGUS_MAX_OVERFLOW": "12",
            "ARGUS_LIMITER_CAP": "64",
            "ARGUS_RATE_PER_SEC": "10000",
            "ARGUS_RATE_CAP": "2000",
            "ARGUS_RELAY_CONCURRENCY": "10",
        },
    },
]

SCENARIOS: list[tuple[str, dict[str, str]]] = [
    ("warmup", {"DURATION": "5s"}),
    ("steady_c20", {"DURATION": "20s"}),
    ("steady_c32", {"DURATION": "20s"}),
    ("steady_c64", {"DURATION": "20s"}),
    ("replay_c64", {"DURATION": "15s", "REPLAY_POOL_SIZE": "100"}),
    ("open_loop_150rps", {"DURATION": "20s", "RATE": "150"}),
    ("ramping_stress", {}),
]


def _run(cmd: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, check=check, text=True, capture_output=True)


def _wait_ready(port: int, timeout_s: float = 30.0) -> None:
    deadline = time.monotonic() + timeout_s
    url = f"http://127.0.0.1:{port}/healthz"
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=1.0) as resp:
                if resp.status == 200:
                    return
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            time.sleep(0.25)
    raise RuntimeError(f"Backend on port {port} did not become healthy within {timeout_s}s")


def _reset_backend(port: int) -> None:
    req = urllib.request.Request(f"http://127.0.0.1:{port}/admin/reset", data=b"", method="POST")
    with urllib.request.urlopen(req, timeout=10.0) as resp:
        if resp.status != 200:
            raise RuntimeError(f"Reset failed with status {resp.status}")


def _db_order_count() -> int:
    res = _run(
        [
            "docker",
            "exec",
            "argus-postgres",
            "psql",
            "-U",
            "argus",
            "-d",
            "argus_forge",
            "-t",
            "-A",
            "-c",
            "SELECT COUNT(*) FROM hetzner_bench_orders;",
        ]
    )
    return int(res.stdout.strip())


def _run_k6_scenario(backend: dict[str, Any], mode: str, extra_env: dict[str, str]) -> dict[str, Any]:
    container = backend["container"]
    port = backend["port"]
    run_id = f"{backend['name']}-{mode}-{int(time.time())}"
    cmd = [
        "docker",
        "run",
        "--rm",
        "--network",
        NETWORK,
        "--cpuset-cpus=2-11",
        "-v",
        f"{K6_DIR}:/scripts:ro",
        "-e",
        f"TARGET_URL=http://{container}:{port}",
        "-e",
        f"SCENARIO_MODE={mode}",
        "-e",
        f"RUN_ID={run_id}",
        "-e",
        "EMAIL_RATIO=0.2",
    ]
    for k, v in extra_env.items():
        cmd.extend(["-e", f"{k}={v}"])
    cmd.extend(["grafana/k6:latest", "run", "--quiet", "/scripts/orders_bench.js"])

    proc = _run(cmd, check=False)
    if proc.returncode != 0:
        raise RuntimeError(
            f"k6 failed for {backend['name']} {mode} (rc={proc.returncode}):\n{proc.stdout}\n{proc.stderr}"
        )

    for line in proc.stdout.splitlines():
        if line.startswith("K6_SUMMARY_JSON:"):
            return dict(json.loads(line.removeprefix("K6_SUMMARY_JSON:")))
    raise RuntimeError(f"Missing K6_SUMMARY_JSON in stdout:\n{proc.stdout}\n{proc.stderr}")


def _collect_metadata() -> dict[str, Any]:
    git_proc = _run(["git", "rev-parse", "HEAD"], check=False)
    dirty_proc = _run(["git", "status", "--porcelain"], check=False)
    return {
        "recorded_at_utc": datetime.now(UTC).isoformat(),
        "git_commit": git_proc.stdout.strip() if git_proc.returncode == 0 else "unknown",
        "git_dirty": bool(dirty_proc.stdout.strip()) if dirty_proc.returncode == 0 else None,
        "host_platform": platform.platform(),
        "host_machine": platform.machine(),
        "container_limits": {"cpuset_cpus": "0,1", "cpus": "2.0", "memory": "1024m"},
        "k6_cpuset_cpus": "2-11",
        "python_workers": 2,
        "effective_aggregate_config": {
            "pool_size": 24,
            "max_overflow": 12,
            "limiter_cap": 64,
            "rate_per_sec": 10000,
            "rate_cap": 2000,
            "relay_concurrency": 10,
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--backends", nargs="*", default=["python", "go", "rust"])
    args = parser.parse_args()
    selected = set(args.backends)

    out_path = K6_DIR / "k6_results.json"
    all_results: dict[str, Any] = {}
    if out_path.exists():
        all_results = dict(json.loads(out_path.read_text(encoding="utf-8")))
    all_results["_metadata"] = _collect_metadata()

    for backend in BACKENDS:
        name = backend["name"]
        if name not in selected:
            continue
        container = backend["container"]
        port = backend["port"]
        print(f"\n=== Starting {backend['label']} ===", flush=True)
        _run(["docker", "rm", "-f", container], check=False)

        run_cmd = [
            "docker",
            "run",
            "-d",
            "--name",
            container,
            "--network",
            NETWORK,
            "--cpuset-cpus=0,1",
            "--cpus=2.0",
            "--memory=1024m",
            "-p",
            f"127.0.0.1:{port}:{port}",
        ]
        for k, v in backend["env"].items():
            run_cmd.extend(["-e", f"{k}={v}"])
        run_cmd.append(backend["image"])
        run_cmd.extend(backend["cmd"])
        _run(run_cmd)

        try:
            _wait_ready(port)
            backend_res: dict[str, Any] = {}
            for mode, extra_env in SCENARIOS:
                _reset_backend(port)
                time.sleep(0.3)
                print(f"  Running {mode}...", end=" ", flush=True)
                summary = _run_k6_scenario(backend, mode, extra_env)
                db_rows = _db_order_count()
                summary["db_orders_inserted"] = db_rows
                backend_res[mode] = summary
                lat = summary["latency_ms"]
                print(
                    f"rps={summary['rps']:.1f} p50={lat['p50']:.2f}ms p95={lat['p95']:.2f}ms "
                    f"p99={lat['p99']:.2f}ms failed={summary['failed_count']} db_rows={db_rows}",
                    flush=True,
                )
            all_results[name] = backend_res
        finally:
            _run(["docker", "rm", "-f", container], check=False)

    out_path.write_text(json.dumps(all_results, indent=2), encoding="utf-8")
    print(f"\nSaved raw JSON results to {out_path}")


if __name__ == "__main__":
    main()
