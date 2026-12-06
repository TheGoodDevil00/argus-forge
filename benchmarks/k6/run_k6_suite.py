"""Run the full k6 HTTP benchmark suite across Python, Go, and Rust backends."""

from __future__ import annotations

import argparse
import json
import platform
import statistics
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
            "ARGUS_DB_PGBOUNCER_PREPARED_STATEMENTS": "1",
            "ARGUS_DB_STATEMENT_TIMEOUT_MS": "0",
            "ARGUS_DB_LOCK_TIMEOUT_MS": "0",
            "ARGUS_POOL_SIZE": "48",
            "ARGUS_MAX_OVERFLOW": "16",
            "ARGUS_LIMITER_CAP": "256",
            "ARGUS_RATE_PER_SEC": "25000",
            "ARGUS_RATE_CAP": "5000",
            "ARGUS_RELAY_CONCURRENCY": "20",
            "ARGUS_RELAY_BATCH_SIZE": "200",
            "ARGUS_RELAY_POLL_MS": "25",
            "ARGUS_SMTP_MAX_CONNS": "20",
            "ARGUS_BATCH_COALESCE": "1",
            "ARGUS_BATCH_MAX_SIZE": "48",
            "ARGUS_BATCH_WINDOW_US": "2000",
            "ARGUS_BATCH_WORKERS": "8",
            "ARGUS_REPLAY_CACHE": "1",
            "GOMEMLIMIT": "768MiB",
            "GOGC": "200",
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
    _run(
        ["docker", "exec", "argus-postgres", "psql", "-U", "argus", "-d", "argus_forge", "-c", "CHECKPOINT;"],
        check=False,
    )


def _psql_scalar(sql: str) -> int:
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
            sql,
        ]
    )
    return int(res.stdout.strip())


def _db_order_count() -> int:
    return _psql_scalar("SELECT COUNT(*) FROM hetzner_bench_orders;")


def _capture_pgbouncer_stats() -> dict[str, Any]:
    out: dict[str, Any] = {}
    for cmd_name, sql in (("pools", "SHOW POOLS;"), ("stats", "SHOW STATS;")):
        res = _run(
            [
                "docker",
                "exec",
                "-e",
                "PGPASSWORD=argus",
                "argus-postgres",
                "psql",
                "-h",
                "pgbouncer",
                "-p",
                "5432",
                "-U",
                "argus",
                "pgbouncer",
                "-t",
                "-A",
                "-c",
                sql,
            ],
            check=False,
        )
        if res.returncode == 0:
            out[cmd_name] = [line for line in res.stdout.strip().splitlines() if line]
        else:
            out[cmd_name] = [f"error: {res.stderr.strip()}"]
    return out


def _db_integrity_audit(mode: str, replay_pool_size: int = 100) -> dict[str, Any]:
    drain_deadline = time.monotonic() + 15.0
    pending = _psql_scalar(
        "SELECT COUNT(*) FROM argus_outbox_events WHERE status IN ('PENDING', 'PROCESSING');"
    )
    while pending > 0 and time.monotonic() < drain_deadline:
        time.sleep(0.25)
        pending = _psql_scalar(
            "SELECT COUNT(*) FROM argus_outbox_events WHERE status IN ('PENDING', 'PROCESSING');"
        )
    if pending != 0:
        raise RuntimeError(f"Outbox failed to drain within 15s for {mode}: remaining={pending}")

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
            "-F",
            "|",
            "-c",
            (
                "SELECT "
                "(SELECT COUNT(*) FROM hetzner_bench_orders), "
                "(SELECT COUNT(*) FROM argus_idempotency_keys WHERE status = 'COMPLETED'), "
                "(SELECT COUNT(*) FROM argus_outbox_events WHERE status = 'DEAD_LETTER'), "
                "(SELECT COUNT(*) FROM argus_outbox_events WHERE status = 'SENT'), "
                "current_setting('synchronous_commit'), "
                "current_setting('fsync');"
            ),
        ]
    )
    parts = res.stdout.strip().split("|")
    orders_cnt = int(parts[0])
    idem_cnt = int(parts[1])
    dead_cnt = int(parts[2])
    sent_cnt = int(parts[3])
    sync_commit = parts[4]
    fsync_val = parts[5]

    if orders_cnt != idem_cnt:
        raise RuntimeError(
            f"DB integrity mismatch in {mode}: orders={orders_cnt} != completed_idempotency={idem_cnt}"
        )
    if dead_cnt != 0:
        raise RuntimeError(f"Outbox DEAD_LETTER non-zero in {mode}: {dead_cnt}")
    if mode == "replay_c64" and orders_cnt != replay_pool_size:
        raise RuntimeError(
            f"Idempotency replay violation in replay_c64: expected {replay_pool_size} rows, got {orders_cnt}"
        )

    return {
        "orders_count": orders_cnt,
        "completed_idempotency_count": idem_cnt,
        "dead_letter_outbox_count": dead_cnt,
        "sent_outbox_count": sent_cnt,
        "pending_after_drain": pending,
        "synchronous_commit": sync_commit,
        "fsync": fsync_val,
        "pgbouncer": _capture_pgbouncer_stats(),
    }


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
    cmd.extend(["grafana/k6:2.4.0", "run", "--quiet", "/scripts/orders_bench.js"])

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


def _mean_scenario(samples: list[dict[str, Any]]) -> dict[str, Any]:
    lat_keys = ("min", "avg", "p50", "p90", "p95", "p99", "max")
    ttfb_keys = ("p50", "p95", "p99")
    return {
        "mode": samples[0]["mode"],
        "runs": len(samples),
        "duration_ms": statistics.mean(s["duration_ms"] for s in samples),
        "total_reqs": statistics.mean(s["total_reqs"] for s in samples),
        "rps": statistics.mean(s["rps"] for s in samples),
        "failed_rate": statistics.mean(s["failed_rate"] for s in samples),
        "failed_count": sum(s["failed_count"] for s in samples),
        "checks_passed": sum(s["checks_passed"] for s in samples),
        "checks_failed": sum(s["checks_failed"] for s in samples),
        "dropped_iterations": sum(s["dropped_iterations"] for s in samples),
        "latency_ms": {
            k: statistics.mean(s["latency_ms"][k] for s in samples) for k in lat_keys
        },
        "ttfb_ms": {
            k: statistics.mean(s["ttfb_ms"][k] for s in samples) for k in ttfb_keys
        },
        "db_orders_inserted": statistics.mean(s["db_orders_inserted"] for s in samples),
    }


def _aggregate_runs(run_files: list[Path], metadata: dict[str, Any]) -> dict[str, Any]:
    loaded_runs: list[dict[str, Any]] = []
    for path in run_files:
        raw = dict(json.loads(path.read_text(encoding="utf-8")))
        loaded_runs.append(raw)

    aggregated: dict[str, Any] = {"_metadata": {**metadata, "total_runs": len(loaded_runs)}}
    for backend in BACKENDS:
        name = backend["name"]
        if not all(name in r for r in loaded_runs):
            continue
        backend_avg: dict[str, Any] = {}
        all_modes = list(dict.fromkeys(mode for r in loaded_runs for mode in r[name].keys()))
        for mode in all_modes:
            samples = [r[name][mode] for r in loaded_runs if mode in r[name]]
            if samples:
                backend_avg[mode] = _mean_scenario(samples)
        aggregated[name] = backend_avg

    aggregated["runs"] = [
        {"run": idx + 1, **{k: v for k, v in r.items() if k != "_metadata"}}
        for idx, r in enumerate(loaded_runs)
    ]
    return aggregated


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--backends", nargs="*", default=["python", "go", "rust"])
    parser.add_argument("--start-run", type=int, default=1)
    parser.add_argument("--total-runs", type=int, default=1)
    parser.add_argument("--include-burst", action="store_true")
    parser.add_argument("--burst-rate", type=int, default=2500)
    args = parser.parse_args()
    selected = set(args.backends)

    scenarios = list(SCENARIOS)
    if args.include_burst:
        scenarios.extend(
            [
                ("steady_c128", {"DURATION": "20s"}),
                ("burst_2500rps", {"BURST_RATE": str(args.burst_rate)}),
                (
                    "mixed_burst_2500rps",
                    {
                        "RATE": str(args.burst_rate),
                        "BURST_RATE": str(args.burst_rate),
                        "DURATION": "30s",
                        "REPLAY_POOL_SIZE": "100",
                    },
                ),
            ]
        )

    out_path = K6_DIR / "k6_results.json"
    metadata = _collect_metadata()

    for run_num in range(args.start_run, args.total_runs + 1):
        run_path = K6_DIR / f"k6_run_{run_num}.json"
        run_results: dict[str, Any] = {}
        if run_path.exists():
            run_results = dict(json.loads(run_path.read_text(encoding="utf-8")))
        run_results["_metadata"] = {**metadata, "run": run_num}

        print(f"\n#################### RUN {run_num}/{args.total_runs} ####################", flush=True)
        for backend in BACKENDS:
            name = backend["name"]
            if name not in selected:
                continue
            container = backend["container"]
            port = backend["port"]
            print(f"\n=== [Run {run_num}] Starting {backend['label']} ===", flush=True)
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
                for mode, extra_env in scenarios:
                    _reset_backend(port)
                    time.sleep(0.3)
                    print(f"  [Run {run_num}] Running {mode}...", end=" ", flush=True)
                    summary = _run_k6_scenario(backend, mode, extra_env)
                    replay_pool = int(extra_env.get("REPLAY_POOL_SIZE", "100"))
                    integrity = _db_integrity_audit(mode, replay_pool)
                    db_rows = integrity["orders_count"]
                    summary["db_orders_inserted"] = db_rows
                    summary["db_integrity"] = integrity
                    backend_res[mode] = summary
                    lat = summary["latency_ms"]
                    print(
                        f"rps={summary['rps']:.1f} p50={lat['p50']:.2f}ms p95={lat['p95']:.2f}ms "
                        f"p99={lat['p99']:.2f}ms failed={summary['failed_count']} "
                        f"dropped={summary['dropped_iterations']} db_rows={db_rows} "
                        f"sent_mail={integrity['sent_outbox_count']}",
                        flush=True,
                    )
                run_results[name] = backend_res
            finally:
                _run(["docker", "rm", "-f", container], check=False)

        run_path.write_text(json.dumps(run_results, indent=2), encoding="utf-8")
        print(f"\nSaved Run {run_num} results to {run_path}", flush=True)

    run_files = [
        K6_DIR / f"k6_run_{n}.json"
        for n in range(1, args.total_runs + 1)
        if (K6_DIR / f"k6_run_{n}.json").exists()
    ]
    if args.total_runs > 1 and run_files:
        aggregated = _aggregate_runs(run_files, metadata)
        out_path.write_text(json.dumps(aggregated, indent=2), encoding="utf-8")
        print(f"\nSaved {len(run_files)}-run aggregated results to {out_path}", flush=True)
    elif run_files:
        out_path.write_text(run_files[-1].read_text(encoding="utf-8"), encoding="utf-8")
        print(f"\nSaved raw JSON results to {out_path}", flush=True)


if __name__ == "__main__":
    main()
