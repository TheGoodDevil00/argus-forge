#!/usr/bin/env python3
"""Push half-hourly live checkpoints and completed test verdicts to the Cloudflare Worker."""
import argparse
import csv
import datetime
import json
import os
import statistics
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
CF_CFG_PATH = ROOT / "temp" / "tenancy" / "cf_config.json"
TEMP_DIR = ROOT / "temp" / "tenancy"

def load_jsonl(path):
    rows = []
    if not path or not os.path.exists(path):
        return rows
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            s = line.strip()
            if s:
                try:
                    rows.append(json.loads(s))
                except Exception:
                    pass
    return rows

def mean_or_none(vals):
    return round(statistics.mean(vals), 2) if vals else None

def summarize_tails(be_path, db_path, lg_path):
    be, db, lg = load_jsonl(be_path), load_jsonl(db_path), load_jsonl(lg_path)
    be_cpu = [100.0 - float(s["cpu"]["id"]) for s in be if isinstance(s.get("cpu"), dict) and "id" in s["cpu"]]
    db_cpu = [100.0 - float(s["cpu"]["id"]) for s in db if isinstance(s.get("cpu"), dict) and "id" in s["cpu"]]
    lg_cpu = [100.0 - float(s["cpu"]["id"]) for s in lg if isinstance(s.get("cpu"), dict) and "id" in s["cpu"]]
    rss = [float(s["go"]["rss_kb"]) / 1024.0 for s in be if isinstance(s.get("go"), dict)]
    gr = [float(s["runtime"]["goroutines"]) for s in be if isinstance(s.get("runtime"), dict) and "goroutines" in s["runtime"]]

    iops, pgb_wait, ob_pend, ob_age = [], [], [], []
    for s in db:
        ios = s.get("io") or []
        if ios:
            iops.append(float(ios[0].get("r/s", 0)) + float(ios[0].get("w/s", 0)))
        lines = s.get("pgb_pools") or []
        if len(lines) >= 2:
            hdr = next(csv.reader([lines[0]]))
            for ln in lines[1:]:
                row = next(csv.reader([ln]))
                if len(row) == len(hdr):
                    d = dict(zip(hdr, row, strict=True))
                    if d.get("database") == "argus_forge":
                        pgb_wait.append(float(d.get("cl_waiting", 0)))
        pg = s.get("pg")
        if isinstance(pg, dict):
            ob_pend.append(int((pg.get("outbox") or {}).get("PENDING") or 0))
            if pg.get("outbox_oldest_pending_s") is not None:
                ob_age.append(float(pg["outbox_oldest_pending_s"]))

    return {
        "be_cpu": mean_or_none(be_cpu),
        "db_cpu": mean_or_none(db_cpu),
        "lg_cpu": mean_or_none(lg_cpu),
        "go_rss_mib": round(rss[-1], 1) if rss else None,
        "goroutines": round(gr[-1], 0) if gr else None,
        "disk_iops": mean_or_none(iops),
        "pgb_wait": mean_or_none(pgb_wait),
        "outbox_pending": ob_pend[-1] if ob_pend else None,
        "outbox_age_s": round(max(ob_age), 2) if ob_age else 0.0,
    }

def _vm_query_scalar(vm_url: str, expr: str) -> float | None:
    try:
        q = urllib.parse.urlencode({"query": expr})
        req = urllib.request.Request(f"{vm_url.rstrip('/')}/api/v1/query?{q}", headers={"Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=5) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        res = ((data.get("data") or {}).get("result") or [])
        if not res:
            return None
        val = float(res[0]["value"][1])
        return round(val, 2) if val == val else None
    except Exception:
        return None


def summarize_vm(vm_url: str, test_id: str = "") -> dict[str, Any]:
    run_sel = f'run_id="{test_id}",' if test_id else ""
    queries = {
        "be_cpu": '100 * (1 - avg(rate(node_cpu_seconds_total{role="backend",mode="idle"}[1m])))',
        "db_cpu": '100 * (1 - avg(rate(node_cpu_seconds_total{role="db",mode="idle"}[1m])))',
        "lg_cpu": '100 * (1 - avg(rate(node_cpu_seconds_total{role="loadgen",mode="idle"}[1m])))',
        "go_rss_mib": 'max(argus_go_process_resident_memory_bytes) / 1048576',
        "goroutines": 'max(argus_go_goroutines)',
        "disk_iops": 'sum(rate(node_disk_reads_completed_total{role="db",device!~"loop.*|.*p[0-9]+$"}[1m]) + rate(node_disk_writes_completed_total{role="db",device!~"loop.*|.*p[0-9]+$"}[1m]))',
        "pgb_wait": 'sum(pgbouncer_pools_client_waiting_connections{database!="pgbouncer"})',
        "outbox_pending": 'sum(argus_outbox_count{status="PENDING"})',
        "outbox_age_s": 'max(argus_outbox_oldest_age_seconds)',
        "w_p99": f'histogram_quantile(0.99, sum(rate(k6_http_req_duration_milliseconds_bucket{{{run_sel}method="POST",cls!~"replay|conflict|admin"}}[1m])) by (vmrange))',
    }
    out: dict[str, Any] = {k: _vm_query_scalar(vm_url, expr) for k, expr in queries.items()}
    if out.get("outbox_age_s") is None:
        out["outbox_age_s"] = 0.0
    if out.get("outbox_pending") is None and out.get("db_cpu") is not None:
        out["outbox_pending"] = 0
    if out.get("goroutines") is not None:
        out["goroutines"] = round(out["goroutines"], 0)
    if out.get("go_rss_mib") is not None:
        out["go_rss_mib"] = round(out["go_rss_mib"], 1)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--event", required=True, choices=["session", "checkpoint", "verdict", "teardown", "final_bundle", "reset"])
    ap.add_argument("--state", default=str(TEMP_DIR / "campaign_state.json"))
    ap.add_argument("--test", default="")
    ap.add_argument("--suite", default="")
    ap.add_argument("--note", default="")
    ap.add_argument("--verdict-file", default="")
    ap.add_argument("--bundle-file", default="")
    ap.add_argument("--status", default="")
    ap.add_argument("--be-tail", default="")
    ap.add_argument("--db-tail", default="")
    ap.add_argument("--lg-tail", default="")
    ap.add_argument("--vm-url", default="")
    ap.add_argument("--failsafe-epoch", type=int, default=0)
    ap.add_argument("--cf-config", default="")
    args = ap.parse_args()

    cfg_path = Path(args.cf_config) if args.cf_config else Path(os.environ["ARGUS_CF_CONFIG"]) if os.environ.get("ARGUS_CF_CONFIG") else CF_CFG_PATH
    if not cfg_path.exists():
        return  # Telemetry disabled; silently no-op.
    cfg = json.load(open(cfg_path, encoding="utf-8"))
    url = cfg["url"].rstrip("/") + "/api/tenancy/ingest"
    token = cfg["token"]

    state = json.load(open(args.state, encoding="utf-8")) if os.path.exists(args.state) else {}
    # Keep state payload compact (omit verbose boot stdout logs)
    compact_state = {k: state.get(k) for k in ("stack", "C", "R_HIGH", "R_LOW", "N_CAP", "R_CAP", "limiting_criterion", "current_profile", "current_image")}

    payload = {
        "kind": args.event,
        "ts_utc": datetime.datetime.now(datetime.UTC).isoformat(),
        "suite": args.suite or None,
        "test_id": args.test or None,
        "note": args.note or None,
        "state": compact_state,
    }
    if args.failsafe_epoch > 0:
        payload["failsafe_epoch"] = args.failsafe_epoch

    if args.event == "checkpoint":
        payload["active"] = {"test_id": args.test, "suite": args.suite, "note": args.note}
        if args.vm_url and not (args.be_tail or args.db_tail or args.lg_tail):
            payload["metrics"] = summarize_vm(args.vm_url, args.test)
        else:
            payload["metrics"] = summarize_tails(args.be_tail, args.db_tail, args.lg_tail)
    elif args.event == "verdict" and args.verdict_file and os.path.exists(args.verdict_file):
        v = json.load(open(args.verdict_file, encoding="utf-8"))
        payload["verdict"] = v
        s = v.get("samplers") or {}
        w = v.get("aggregate_write") or {}
        payload["metrics"] = {
            "be_cpu": s.get("backend_cpu_mean"),
            "db_cpu": s.get("db_cpu_mean"),
            "lg_cpu": s.get("loadgen_cpu_mean"),
            "go_rss_mib": s.get("backend_rss_mib_max"),
            "goroutines": s.get("goroutines_last"),
            "disk_iops": s.get("disk_iops_p95"),
            "pgb_wait": s.get("pgb_cl_waiting_mean"),
            "outbox_pending": s.get("outbox_pending_end"),
            "outbox_age_s": 0.0,
            "w_p99": w.get("p99"),
        }
    elif args.event == "final_bundle" and args.bundle_file and os.path.exists(args.bundle_file):
        with open(args.bundle_file, encoding="utf-8") as bf:
            payload["bundle"] = json.load(bf)
        if args.status:
            payload["status"] = args.status

    try:
        req = urllib.request.Request(
            url, data=json.dumps(payload).encode("utf-8"), method="POST",
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {token}",
                "User-Agent": "argus-forge-publisher/1.0",
            },
        )
        with urllib.request.urlopen(req, timeout=30) as resp:
            print(f"[CF-OK] {args.event} {args.test or ''} -> {resp.status}")
    except Exception as e:
        print(f"[CF-WARN] {args.event} push failed (non-fatal): {e}")

if __name__ == "__main__":
    main()
