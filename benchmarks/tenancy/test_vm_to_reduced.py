#!/usr/bin/env python3
"""Unit tests for vm_to_reduced.py OTel ExponentialHistogram resampling and sampler projection."""
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent / "remote"))

import analyze_tenancy as A  # noqa: E402
import vm_to_reduced as V  # noqa: E402


class TestVmToReduced(unittest.TestCase):
    def test_otel_dynamic_scale_shift_resamples_cleanly_to_analyzer_pass(self):
        manifest = {
            "id": "E1-TEST",
            "ruleset": "overhead",
            "profile": "P0",
            "image": "argus-go-bench:tenancy",
            "script": "tenancy_bench.js",
            "audit_tenant_match": False,
            "tenant_windows": True,
            "phases": [["ramp", 0, 10, False], ["measure", 10, 30, True]],
            "slo_override": {},
        }
        t0_ms = 1_700_000_000_000
        meta = {"t0_ms": t0_ms, "run_id": "E1-TEST", "n": 2, "plan": [["t00001", "uniform", 0.5], ["t00002", "uniform", 0.5]]}

        # Simulate OTel scale change between t=10s (scale=5, finer buckets) and t=30s (scale=3, coarser buckets)
        # where an overlapping coarser bucket spills into neighbor bins causing negative delta in the old bin.
        # During [0, 10s]: 100 reqs in [2.0, 2.5].
        # During (10s, 30s]: 400 MORE reqs (cumulative 500) across [2.0, 4.0].
        lbl = {
            "__name__": "k6_http_req_duration_milliseconds_bucket",
            "run_id": "E1-TEST",
            "method": "POST",
            "name": "POST /orders",
            "scenario": "fleet",
            "status": "201",
            "expected_response": "true",
            "tenant": "t00001",
            "tier": "uniform",
            "cls": "create",
        }
        bucket_rows = [
            {"metric": {**lbl, "vmrange": "2.000e+00...2.060e+00"}, "timestamps": [t0_ms + 10_000], "values": [100]},
            {"metric": {**lbl, "vmrange": "2.000e+00...4.000e+00"}, "timestamps": [t0_ms + 30_000], "values": [500]},
        ]
        sum_rows = [
            {
                "metric": {k: v for k, v in lbl.items() if k != "__name__"} | {"__name__": "k6_http_req_duration_milliseconds_sum"},
                "timestamps": [t0_ms + 10_000, t0_ms + 30_000],
                "values": [225.0, 1425.0],  # delta sum = 1200.0 over 400 reqs -> 3.0 ms mean
            }
        ]
        dropped_rows = [
            {"metric": {"__name__": "k6_dropped_iterations_total", "run_id": "E1-TEST"}, "timestamps": [t0_ms + 10_000, t0_ms + 30_000], "values": [0, 0]},
        ]

        reduced = V.build_reduced(manifest, meta, None, bucket_rows, sum_rows, dropped_rows)
        meas_w = reduced["aggregate"]["measure"]["_write"]
        self.assertEqual(meas_w["n"], 400)
        self.assertEqual(meas_w["fail"], 0)
        self.assertAlmostEqual(meas_w["mean"], 3.0, places=2)
        self.assertLessEqual(meas_w["p99"], 4.5)
        self.assertIn("t00001", reduced["first_requests"])

        # Sampler projection round-trip + evaluate_test integration
        ts_list = [t0_ms + i * 5000 for i in range(7)]
        node_rows = [
            {"metric": {"__name__": "node_cpu_seconds_total", "role": r, "mode": "idle"}, "timestamps": ts_list, "values": [80.0 * (i + 1) for i in range(7)]}
            for r in ("backend", "db", "loadgen")
        ] + [
            {"metric": {"__name__": "node_cpu_seconds_total", "role": r, "mode": "user"}, "timestamps": ts_list, "values": [20.0 * (i + 1) for i in range(7)]}
            for r in ("backend", "db", "loadgen")
        ] + [
            {"metric": {"__name__": "node_memory_MemTotal_bytes", "role": r}, "timestamps": ts_list, "values": [4_000_000_000] * 7}
            for r in ("backend", "db", "loadgen")
        ] + [
            {"metric": {"__name__": "node_memory_MemAvailable_bytes", "role": r}, "timestamps": ts_list, "values": [2_000_000_000] * 7}
            for r in ("backend", "db", "loadgen")
        ]
        be_rows = [
            {"metric": {"__name__": "argus_go_process_resident_memory_bytes"}, "timestamps": ts_list, "values": [100 * 1024 * 1024] * 7},
            {"metric": {"__name__": "argus_go_process_open_fds"}, "timestamps": ts_list, "values": [42] * 7},
            {"metric": {"__name__": "argus_go_goroutines"}, "timestamps": ts_list, "values": [25] * 7},
            {"metric": {"__name__": "argus_db_pool_acquire_total"}, "timestamps": ts_list, "values": [500] * 7},
            {"metric": {"__name__": "argus_db_pool_acquire_duration_seconds_total"}, "timestamps": ts_list, "values": [0.25] * 7},
            {"metric": {"__name__": "argus_db_pool_empty_acquire_total"}, "timestamps": ts_list, "values": [0] * 7},
            {"metric": {"__name__": "argus_go_start_time_seconds"}, "timestamps": ts_list, "values": [1700000000.0] * 7},
        ]
        pg_rows = [
            {"metric": {"__name__": "pg_stat_database_deadlocks", "datname": "argus_forge"}, "timestamps": ts_list, "values": [0] * 7},
            {"metric": {"__name__": "argus_pg_wal_bytes"}, "timestamps": ts_list, "values": [100_000 * (i + 1) for i in range(7)]},
            {"metric": {"__name__": "argus_outbox_count", "status": "PENDING"}, "timestamps": ts_list, "values": [0] * 7},
        ]
        pgb_rows = [
            {"metric": {"__name__": "pgbouncer_pools_client_waiting_connections", "database": "argus_forge", "user": "argus"}, "timestamps": ts_list, "values": [0] * 7},
            {"metric": {"__name__": "pgbouncer_pools_client_active_connections", "database": "argus_forge", "user": "argus"}, "timestamps": ts_list, "values": [2] * 7},
            {"metric": {"__name__": "pgbouncer_pools_server_active_connections", "database": "argus_forge", "user": "argus"}, "timestamps": ts_list, "values": [2] * 7},
            {"metric": {"__name__": "pgbouncer_pools_server_idle_connections", "database": "argus_forge", "user": "argus"}, "timestamps": ts_list, "values": [4] * 7},
            {"metric": {"__name__": "pgbouncer_pools_client_maxwait_seconds", "database": "argus_forge", "user": "argus"}, "timestamps": ts_list, "values": [0.001] * 7},
        ]
        vus_rows = [{"metric": {"__name__": "k6_vus", "run_id": "E1-TEST"}, "timestamps": ts_list, "values": [20] * 7}]

        be_out, db_out, lg_out = V.build_sampler_jsonl(node_rows, be_rows, pg_rows, pgb_rows, vus_rows, "E1-TEST")
        self.assertEqual(len(be_out), 7)
        self.assertEqual(len(db_out), 7)
        self.assertEqual(len(lg_out), 7)

        with tempfile.TemporaryDirectory() as td:
            p = Path(td)
            (p / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            (p / "exit_code").write_text("0\n", encoding="utf-8")
            (p / "k6_summary_line.txt").write_text('K6_SUMMARY_JSON:{"isolation_breach":0}\n', encoding="utf-8")
            (p / "audit_db.json").write_text(json.dumps({
                "pg": {"orders_count": 500, "idem_by_status": {"COMPLETED": 500}, "outbox_expired_processing": 0,
                       "tables": {"argus_outbox_events": {"live": 5, "dead": 20}}}
            }), encoding="utf-8")
            (p / "audit_go.json").write_text('{"ok":true}', encoding="utf-8")
            (p / "reduced.json").write_text(json.dumps(reduced), encoding="utf-8")
            V.write_jsonl(p / "backend_metrics.jsonl", be_out)
            V.write_jsonl(p / "db_metrics.jsonl", db_out)
            V.write_jsonl(p / "loadgen_metrics.jsonl", lg_out)

            slo = json.loads((Path(__file__).resolve().parent / "slo.json").read_text(encoding="utf-8"))
            verdict = A.evaluate_test(p, slo)
            self.assertEqual(verdict["verdict"], "PASS", verdict)
            self.assertEqual(verdict["samplers"]["backend_cpu_mean"], 20.0)
            self.assertEqual(verdict["samplers"]["wal_bytes_delta"], 300_000)

    def test_zero_vmrange_maps_to_bin_zero(self):
        self.assertEqual(V.vmrange_weights("-0.000e+00...0.000e+00"), ((0, 1.0),))

    def test_none_values_skipped_gracefully(self):
        manifest = {
            "id": "E1-NULL",
            "phases": [["measure", 0, 10, True]],
        }
        t0_ms = 1_700_000_000_000
        meta = {"t0_ms": t0_ms, "run_id": "E1-NULL"}
        lbl = {
            "__name__": "k6_http_req_duration_milliseconds_bucket",
            "run_id": "E1-NULL",
            "method": "POST",
            "name": "POST /orders",
            "scenario": "fleet",
            "status": "201",
            "expected_response": "true",
            "tenant": "t00001",
            "tier": "uniform",
            "cls": "create",
        }
        bucket_rows = [
            {"metric": {**lbl, "vmrange": "1.000e+00...2.000e+00"}, "timestamps": [t0_ms + 5000, t0_ms + 10000], "values": [None, 10]},
        ]
        sum_rows = [
            {"metric": lbl | {"__name__": "k6_http_req_duration_milliseconds_sum"}, "timestamps": [t0_ms + 5000, t0_ms + 10000], "values": [None, 15.0]},
        ]
        dropped_rows = [
            {"metric": {"__name__": "k6_dropped_iterations_total", "run_id": "E1-NULL"}, "timestamps": [t0_ms + 5000, t0_ms + 10000], "values": [None, 0]},
        ]
        reduced = V.build_reduced(manifest, meta, None, bucket_rows, sum_rows, dropped_rows)
        self.assertEqual(reduced["aggregate"]["measure"]["_write"]["n"], 10)

        ts_list = [t0_ms, t0_ms + 5000]
        node_rows = [
            {"metric": {"__name__": "node_cpu_seconds_total", "role": "backend", "mode": "idle"}, "timestamps": ts_list, "values": [None, 80.0]},
            {"metric": {"__name__": "node_cpu_seconds_total", "role": "backend", "mode": "user"}, "timestamps": ts_list, "values": [None, 20.0]},
        ]
        be_rows = [{"metric": {"__name__": "argus_go_goroutines"}, "timestamps": ts_list, "values": [None, 12]}]
        pg_rows = [{"metric": {"__name__": "pg_stat_database_deadlocks", "datname": "argus_forge"}, "timestamps": ts_list, "values": [None, 0]}]
        pgb_rows = [{"metric": {"__name__": "pgbouncer_pools_client_active_connections", "database": "argus_forge", "user": "argus"}, "timestamps": ts_list, "values": [None, 1]}]
        vus_rows = [{"metric": {"__name__": "k6_vus", "run_id": "E1-NULL"}, "timestamps": ts_list, "values": [None, 5]}]
        be_out, db_out, lg_out = V.build_sampler_jsonl(node_rows, be_rows, pg_rows, pgb_rows, vus_rows, "E1-NULL")
        self.assertEqual(len(be_out), 2)
        self.assertEqual(len(db_out), 2)
        self.assertEqual(len(lg_out), 2)
        self.assertEqual(be_out[-1]["runtime"]["goroutines"], 12)
        self.assertEqual(lg_out[-1]["k6"][0]["sample"]["value"], 5)


if __name__ == "__main__":
    unittest.main()
