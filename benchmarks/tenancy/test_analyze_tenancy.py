import json, tempfile, unittest
from pathlib import Path
import sys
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
                        f.write(json.dumps(rec) + "\n")
            v = A.evaluate_test(td, slo)
            self.assertEqual(v["verdict"], "PASS", v)
            (td / "k6_summary_line.txt").write_text('K6_SUMMARY_JSON:{"isolation_breach":1}\n')
            v2 = A.evaluate_test(td, slo)
            self.assertEqual(v2["verdict"], "FAIL")
            self.assertTrue(v2["hard_fail"])

if __name__ == "__main__":
    unittest.main()
