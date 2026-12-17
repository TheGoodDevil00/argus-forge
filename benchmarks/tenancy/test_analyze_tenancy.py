import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import analyze_tenancy as A


class TestAnalyzeTenancy(unittest.TestCase):
    def test_hist_merge_and_jain(self):
        m = A.merge_hists([{"n": 50, "fail": 0, "max": 10.0, "hist": {"10": 50}},
                           {"n": 50, "fail": 1, "max": 20.0, "hist": {"20": 50}}])
        self.assertEqual(m["n"], 100)
        self.assertEqual(m["fail"], 1)
        self.assertAlmostEqual(A.jain([1.0, 1.0, 1.0]), 1.0)
        self.assertLess(A.jain([1.0, 0.5]), 0.95)

    def test_mailpit_restart_delta(self):
        samples = [
            {"mailpit": {"uptime": 10, "accepted": 100}},
            {"mailpit": {"uptime": 15, "accepted": 150}},
            {"mailpit": {"uptime": 3, "accepted": 40}},   # restarted
            {"mailpit": {"uptime": 8, "accepted": 90}},
        ]
        self.assertEqual(A.mailpit_accepted_delta(samples), 140)

    def test_pgb_parse(self):
        lines = ["database,user,cl_active,cl_waiting,maxwait,maxwait_us",
                 "argus_forge,argus,12,2,0,4500"]
        r = A.parse_pgb_pools(lines)
        self.assertEqual(r["cl_waiting"], "2")

    def test_synthetic_verdict_pass_and_isolation_fail(self):
        slo = json.load(open(A.SLO_PATH))
        with tempfile.TemporaryDirectory() as d:
            td = Path(d)
            (td / "manifest.json").write_text(json.dumps({
                "id": "SYN-1", "ruleset": "capacity", "profile": "P2", "script": "tenancy_bench.js",
                "audit_tenant_match": True, "env": {"RATE": "100", "MAX_VUS": "500"},
                "phases": [["measure", 0, 50, True]],
            }))
            (td / "meta.json").write_text(json.dumps({"plan": [["t00001", "uniform", 1.0]]}))
            (td / "reduced.json").write_text(json.dumps({
                "t0": 1000.0,
                "aggregate": {"measure": {"_write": {"n": 5000, "fail": 0, "rps": 100.0, "p50": 5, "p95": 10, "p99": 20, "statuses": {"201": 5000}}}},
                "tenants": {"measure": {"t00001": {"_write": {"n": 5000, "fail": 0, "rps": 100.0, "p50": 5, "p95": 10, "p99": 20, "statuses": {"201": 5000}}}}},
                "dropped": {}, "tenant_windows_60s": {},
            }))
            (td / "audit_db.json").write_text(json.dumps({"pg": {"orders_count": 5000, "idem_by_status": {"COMPLETED": 5000}, "tenant_mismatch": 0, "outbox_expired_processing": 0}}))
            (td / "audit_go.json").write_text(json.dumps({"nofile_limit": 65536}))
            for fn, host in (("backend_metrics.jsonl", "backend"), ("db_metrics.jsonl", "db"), ("loadgen_metrics.jsonl", "loadgen")):
                with open(td / fn, "w") as f:
                    for i in range(10):
                        rec = {"ts": 1000.0 + i * 5, "host": host, "cpu": {"id": 80, "wa": 1},
                               "mem": {"total": 1000, "avail": 500}, "go": {"rss_kb": 100000, "fds": 50},
                               "pg": {"act": {}, "db": {"deadlocks": 0}, "wal": {"wal_bytes": 1000 * i}, "outbox": {"PENDING": 0}}}
                        if host == "backend":
                            rec["mailpit"] = {"uptime": 10 + i * 5, "accepted": 100 + i * 25}
                        f.write(json.dumps(rec) + "\n")
            v = A.evaluate_test(td, slo)
            self.assertEqual(v["verdict"], "PASS", v)
            self.assertEqual(v["samplers"]["mailpit_accepted_delta"], 225)
            (td / "k6_summary_line.txt").write_text('K6_SUMMARY_JSON:{"isolation_breach":1}\n')
            v2 = A.evaluate_test(td, slo)
            self.assertEqual(v2["verdict"], "FAIL")
            self.assertTrue(v2["hard_fail"])

    def test_post_warmup_rss_soak_dead_tup_and_faster_parity_pass(self):
        slo = json.load(open(A.SLO_PATH))
        with tempfile.TemporaryDirectory() as d:
            td = Path(d)
            # 1) Faster parity A03 should PASS (only regressions > 1.35x fail)
            (td / "manifest.json").write_text(json.dumps({
                "id": "A03", "ruleset": "parity_spike", "profile": "P0", "script": "spike_bench.js",
                "audit_tenant_match": False, "env": {"RATE": "710", "MAX_VUS": "500"},
                "phases": [["hold_peak", 0, 50, True]],
            }))
            (td / "meta.json").write_text(json.dumps({"plan": []}))
            (td / "reduced.json").write_text(json.dumps({
                "t0": 1000.0,
                "aggregate": {"hold_peak": {"_write": {"n": 700000, "fail": 0, "rps": 6240.0, "p50": 6.8, "p95": 37.0, "p99": 57.1, "statuses": {"201": 700000}}}},
                "tenants": {}, "dropped": {}, "tenant_windows_60s": {},
            }))
            (td / "audit_db.json").write_text(json.dumps({}))
            (td / "audit_go.json").write_text(json.dumps({"nofile_limit": 65536}))
            for fn, host in (("backend_metrics.jsonl", "backend"), ("db_metrics.jsonl", "db"), ("loadgen_metrics.jsonl", "loadgen")):
                with open(td / fn, "w") as f:
                    for i in range(10):
                        f.write(json.dumps({"ts": 1000.0 + i * 5, "host": host, "cpu": {"id": 80, "wa": 1},
                                            "mem": {"total": 1000, "avail": 500}, "go": {"rss_kb": 100000, "fds": 50},
                                            "pg": {"act": {}, "db": {"deadlocks": 0}, "wal": {"wal_bytes": 1000 * i}, "outbox": {"PENDING": 0}}}) + "\n")
            va3 = A.evaluate_test(td, slo)
            self.assertEqual(va3["verdict"], "PASS", va3)

            # 2) Post-warmup RSS plateau + tiny pruned dead tuple count should PASS churn/soak
            (td / "manifest.json").write_text(json.dumps({
                "id": "E7-CHURN-SYN", "ruleset": "churn", "profile": "P2", "script": "tenancy_bench.js",
                "audit_tenant_match": False, "env": {"RATE": "100", "MAX_VUS": "500"},
                "phases": [["measure", 0, 80, True]],
            }))
            (td / "reduced.json").write_text(json.dumps({
                "t0": 1000.0,
                "aggregate": {"measure": {"_write": {"n": 8000, "fail": 0, "rps": 100.0, "p50": 3, "p95": 6, "p99": 10, "statuses": {"201": 8000}}}},
                "tenants": {"measure": {"t00001": {"_write": {"n": 8000, "fail": 0, "rps": 100.0, "p50": 3, "p95": 6, "p99": 10, "statuses": {"201": 8000}}}}},
                "dropped": {}, "tenant_windows_60s": {},
            }))
            (td / "audit_db.json").write_text(json.dumps({
                "pg": {"orders_count": 8000, "idem_by_status": {"COMPLETED": 10}, "outbox_expired_processing": 0,
                       "tables": {"argus_outbox_events": {"live": 5, "dead": 40}}}
            }))
            # Warmup jumps 50 -> 112 MiB in first 3 samples, then stays flat ~112 MiB for 13 samples
            rss_vals = [50000, 80000, 105000] + [112000 * 1.024] * 13
            for fn, host in (("backend_metrics.jsonl", "backend"), ("db_metrics.jsonl", "db"), ("loadgen_metrics.jsonl", "loadgen")):
                with open(td / fn, "w") as f:
                    for i, rk in enumerate(rss_vals):
                        f.write(json.dumps({"ts": 1000.0 + i * 5, "host": host, "cpu": {"id": 80, "wa": 1},
                                            "mem": {"total": 1000, "avail": 500}, "go": {"rss_kb": int(rk), "fds": 50},
                                            "pg": {"act": {}, "db": {"deadlocks": 0}, "wal": {"wal_bytes": 1000 * i}, "outbox": {"PENDING": 0}}}) + "\n")
            vc = A.evaluate_test(td, slo)
            self.assertEqual(vc["verdict"], "PASS", vc)

if __name__ == "__main__":
    unittest.main()
