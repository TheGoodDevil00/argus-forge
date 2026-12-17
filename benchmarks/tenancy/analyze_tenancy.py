#!/usr/bin/env python3
"""Evaluate individual multi-tenancy test verdicts and compile the campaign report."""
import argparse
import csv
import json
import math
import os
import statistics
from pathlib import Path

B0, RATIO = 0.05, 1.04
ROOT = Path(__file__).resolve().parents[2]
SLO_PATH = ROOT / "benchmarks" / "tenancy" / "slo.json"
TEMP_DIR = ROOT / "temp" / "tenancy"
RESULTS_DIR = ROOT / "benchmarks" / "tenancy" / "results"
REPORT_PATH = ROOT / "docs" / "TENANCY-TEST-RESULTS.md"

def bval(b):
    b = int(b)
    return B0 if b == 0 else B0 * (RATIO ** (b - 0.5))

def hist_pct(hist, p, mx=None):
    tot = sum(hist.values())
    if tot <= 0:
        return 0.0
    tgt = math.ceil(p * tot)
    acc = 0
    for k in sorted(hist, key=int):
        acc += hist[k]
        if acc >= tgt:
            val = bval(k)
            return round(min(val, mx) if mx is not None else val, 3)
    return round(mx if mx is not None else bval(max(hist, key=int)), 3)

def merge_hists(entries):
    h, n, fail, mx = {}, 0, 0, 0.0
    for e in entries:
        n += int(e.get("n", 0))
        fail += int(e.get("fail", 0))
        mx = max(mx, float(e.get("max", 0.0)))
        for k, c in (e.get("hist") or {}).items():
            h[str(k)] = h.get(str(k), 0) + int(c)
    return {"n": n, "fail": fail, "max": mx, "hist": h,
            "p50": hist_pct(h, 0.50, mx), "p95": hist_pct(h, 0.95, mx), "p99": hist_pct(h, 0.99, mx)}

def pct_list(vals, p):
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, math.ceil(p * len(s)) - 1))
    return float(s[idx])

def linear_slope(xs, ys):
    if len(xs) < 2:
        return 0.0
    mx, my = statistics.mean(xs), statistics.mean(ys)
    den = sum((x - mx) ** 2 for x in xs)
    if den <= 0:
        return 0.0
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=False)) / den

def jain(vals):
    if not vals:
        return 1.0
    s1 = sum(vals)
    s2 = sum(v * v for v in vals)
    return (s1 * s1) / (len(vals) * s2) if s2 > 0 else 1.0

def load_json(path, default=None):
    if not os.path.exists(path):
        return default
    with open(path, encoding="utf-8") as f:
        return json.load(f)

def load_jsonl(path):
    out = []
    if not os.path.exists(path):
        return out
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            s = line.strip()
            if s:
                try:
                    out.append(json.loads(s))
                except Exception:
                    pass
    return out

def parse_pgb_pools(lines, db_name="argus_forge"):
    if not lines or len(lines) < 2:
        return None
    hdr = next(csv.reader([lines[0]]))
    for ln in lines[1:]:
        row = next(csv.reader([ln]))
        if len(row) == len(hdr):
            d = dict(zip(hdr, row, strict=True))
            if d.get("database") == db_name:
                return d
    return None

def parse_docker_mem_pct(docker_list, container_name):
    for item in docker_list or []:
        if item.get("name") == container_name:
            try:
                return float(str(item.get("memp", "0")).rstrip("%"))
            except Exception:
                return None
    return None

def mailpit_accepted_delta(db_samples):
    """Sum Mailpit SMTPAccepted deltas across uptime segments (resets on Mailpit restart)."""
    pts = []
    for s in db_samples:
        mp = s.get("mailpit")
        if isinstance(mp, dict) and mp.get("accepted") is not None:
            pts.append((float(mp.get("uptime") or 0), int(mp["accepted"])))
    if not pts:
        return 0
    total = 0
    prev_up, prev_acc = pts[0]
    for up, acc in pts[1:]:
        if up < prev_up or acc < prev_acc:
            total += acc  # Mailpit restarted; new counter starts at 0
        else:
            total += acc - prev_acc
        prev_up, prev_acc = up, acc
    return total

def slice_samples(samples, t0, phases, only_measure=True):
    wins = [(t0 + p[1], t0 + p[2]) for p in phases if (not only_measure or p[3])]
    return [s for s in samples if any(a <= float(s.get("ts", -1)) < b for a, b in wins)]

def summarize_samplers(tdir, t0, phases, slo, is_pg_pause=False):
    be = load_jsonl(tdir / "backend_metrics.jsonl")
    db = load_jsonl(tdir / "db_metrics.jsonl")
    lg = load_jsonl(tdir / "loadgen_metrics.jsonl")
    aud_go = load_json(tdir / "audit_go.json", {}) or {}
    nofile_lim = int(aud_go.get("nofile_limit") or 0)

    be_m = slice_samples(be, t0, phases, True)
    db_m = slice_samples(db, t0, phases, True)
    lg_m = slice_samples(lg, t0, phases, True)
    meas_s = sum(max(0, p[2] - p[1]) for p in phases if p[3])
    exp_n = max(1, meas_s / 5.0)

    def cpu_busy(arr):
        return [100.0 - float(s["cpu"]["id"]) for s in arr if isinstance(s.get("cpu"), dict) and "id" in s["cpu"]]

    be_cpu = cpu_busy(be_m)
    db_cpu = cpu_busy(db_m)
    lg_cpu = cpu_busy(lg_m)
    db_iow = [float(s["cpu"]["wa"]) for s in db_m if isinstance(s.get("cpu"), dict) and "wa" in s["cpu"]]

    be_mem_pct = [100.0 * s["mem"]["avail"] / s["mem"]["total"] for s in be_m if s.get("mem", {}).get("total")]
    db_mem_pct = [100.0 * s["mem"]["avail"] / s["mem"]["total"] for s in db_m if s.get("mem", {}).get("total")]
    be_rss_mib = [float(s["go"]["rss_kb"]) / 1024.0 for s in be_m if isinstance(s.get("go"), dict)]
    if len(be_rss_mib) >= 12:
        steady_slice = be_rss_mib[len(be_rss_mib) // 4:]
        q = max(3, len(steady_slice) // 4)
        rss_steady_start = statistics.median(steady_slice[:q])
        rss_steady_end = statistics.median(steady_slice[-q:])
    else:
        rss_steady_start = be_rss_mib[0] if be_rss_mib else 0.0
        rss_steady_end = be_rss_mib[-1] if be_rss_mib else 0.0
    be_fds = [int(s["go"]["fds"]) for s in be_m if isinstance(s.get("go"), dict)]
    pg_mem_pct = [v for v in (parse_docker_mem_pct(s.get("docker"), "argus-postgres") for s in db_m) if v is not None]

    # Disk iostat on DB root device (first nvme/xvd device)
    d_util, d_wawait, d_iops, d_kbs = [], [], [], []
    for s in db_m:
        ios = s.get("io") or []
        if ios:
            dev = ios[0]
            d_util.append(float(dev.get("util", 0.0)))
            d_wawait.append(float(dev.get("w_await", 0.0)))
            d_iops.append(float(dev.get("r/s", 0.0)) + float(dev.get("w/s", 0.0)))
            d_kbs.append(float(dev.get("rkB/s", 0.0)) + float(dev.get("wkB/s", 0.0)))

    # PgBouncer
    cl_wait, maxwait_us = [], []
    for s in db_m:
        row = parse_pgb_pools(s.get("pgb_pools"))
        if row:
            cl_wait.append(float(row.get("cl_waiting", 0)))
            maxwait_us.append(float(row.get("maxwait", 0)) * 1e6 + float(row.get("maxwait_us", 0)))

    # pg_stat_activity locks, deadlocks, WAL, outbox
    lock_w, lwlock_w, ob_ts, ob_pend = [], [], [], []
    ob_tenant_ages = {}
    deadlocks_pts, wal_pts = [], []
    for s in db_m:
        pg = s.get("pg")
        if not isinstance(pg, dict):
            continue
        act = pg.get("act") or {}
        lock_w.append(sum(v for k, v in act.items() if k.startswith("Lock:")))
        lwlock_w.append(sum(v for k, v in act.items() if k.startswith("LWLock:")))
        if isinstance(pg.get("db"), dict):
            deadlocks_pts.append(int(pg["db"].get("deadlocks") or 0))
        if isinstance(pg.get("wal"), dict):
            wal_pts.append(int(pg["wal"].get("wal_bytes") or 0))
        ob = pg.get("outbox") or {}
        ob_ts.append(float(s["ts"]))
        ob_pend.append(int(ob.get("PENDING") or 0))
        ot = pg.get("outbox_tenants") or {}
        for t_id, info in ot.items():
            ob_tenant_ages.setdefault(t_id, []).append(float(info.get("age_s") or 0.0))

    # Go runtime & pgx pool
    gr_ts, gr_vals, acq_pts, empty_pts, acq_ns_pts = [], [], [], [], []
    for s in be_m:
        rt = s.get("runtime")
        if not isinstance(rt, dict):
            continue
        gr_ts.append(float(s["ts"]))
        gr_vals.append(float(rt.get("goroutines") or 0))
        pl = rt.get("pool") or {}
        acq_pts.append(int(pl.get("acquire_count") or 0))
        empty_pts.append(int(pl.get("empty_acquire") or 0))
        acq_ns_pts.append(int(pl.get("acquire_duration_ns") or 0))

    d_acq = (acq_pts[-1] - acq_pts[0]) if len(acq_pts) >= 2 else 0
    d_empty = (empty_pts[-1] - empty_pts[0]) if len(empty_pts) >= 2 else 0
    d_acq_ns = (acq_ns_pts[-1] - acq_ns_pts[0]) if len(acq_ns_pts) >= 2 else 0
    pool_acq_ms = (d_acq_ns / 1e6 / d_acq) if d_acq > 0 else 0.0
    pool_empty_ratio = (d_empty / d_acq) if d_acq > 0 else 0.0

    # Container restart / OOM checks
    def parse_restarts(arr):
        out = {}
        for s in arr:
            c = s.get("containers") or ([s["container"]] if s.get("container") else [])
            for ln in c:
                parts = str(ln).strip().split()
                if len(parts) >= 3:
                    name = parts[0] if parts[0].startswith("/") else "argus-go"
                    idx = 1 if parts[0].startswith("/") else 0
                    rc, oom = int(parts[idx]), parts[idx + 1].lower() == "true"
                    out.setdefault(name, []).append((rc, oom))
        return out

    restarts = {}
    for mp in (parse_restarts(be), parse_restarts(db)):
        for k, v in mp.items():
            restarts[k] = {"delta_restarts": (v[-1][0] - v[0][0]) if len(v) >= 2 else 0,
                           "oom": any(x[1] for x in v)}

    # Loadgen VUs
    lg_vus = []
    for s in lg_m:
        for item in (s.get("k6") or []):
            if item.get("id") == "vus":
                val = (item.get("sample") or {}).get("value")
                if val is not None:
                    lg_vus.append(float(val))

    db_non_null = sum(1 for s in db_m if s.get("pg") is not None)
    cov_be = len(be_m) / exp_n
    cov_db = (len(db_m) if is_pg_pause else db_non_null) / exp_n
    cov_lg = len(lg_m) / exp_n

    return {
        "coverage": {"backend": round(cov_be, 3), "db": round(cov_db, 3), "loadgen": round(cov_lg, 3)},
        "backend_cpu_mean": round(statistics.mean(be_cpu), 2) if be_cpu else 0.0,
        "backend_cpu_p95": round(pct_list(be_cpu, 0.95), 2),
        "db_cpu_mean": round(statistics.mean(db_cpu), 2) if db_cpu else 0.0,
        "db_cpu_p95": round(pct_list(db_cpu, 0.95), 2),
        "db_iowait_mean": round(statistics.mean(db_iow), 2) if db_iow else 0.0,
        "loadgen_cpu_mean": round(statistics.mean(lg_cpu), 2) if lg_cpu else 0.0,
        "loadgen_vus_max": max(lg_vus) if lg_vus else 0.0,
        "backend_mem_avail_min": round(min(be_mem_pct), 2) if be_mem_pct else 100.0,
        "backend_rss_mib_max": round(max(be_rss_mib), 2) if be_rss_mib else 0.0,
        "backend_rss_mib_first": round(be_rss_mib[0], 2) if be_rss_mib else 0.0,
        "backend_rss_mib_last": round(be_rss_mib[-1], 2) if be_rss_mib else 0.0,
        "backend_rss_mib_steady_start": round(rss_steady_start, 2),
        "backend_rss_mib_steady_end": round(rss_steady_end, 2),
        "db_mem_avail_min": round(min(db_mem_pct), 2) if db_mem_pct else 100.0,
        "db_pg_mem_pct_max": round(max(pg_mem_pct), 2) if pg_mem_pct else 0.0,
        "disk_util_mean": round(statistics.mean(d_util), 2) if d_util else 0.0,
        "disk_w_await_mean": round(statistics.mean(d_wawait), 3) if d_wawait else 0.0,
        "disk_iops_p95": round(pct_list(d_iops, 0.95), 1),
        "disk_kbs_p95": round(pct_list(d_kbs, 0.95), 1),
        "pgb_cl_waiting_mean": round(statistics.mean(cl_wait), 2) if cl_wait else 0.0,
        "pgb_maxwait_us_max": round(max(maxwait_us), 1) if maxwait_us else 0.0,
        "pool_acquire_ms": round(pool_acq_ms, 3),
        "pool_empty_ratio": round(pool_empty_ratio, 4),
        "pg_lock_wait_mean": round(statistics.mean(lock_w), 2) if lock_w else 0.0,
        "pg_lwlock_wait_mean": round(statistics.mean(lwlock_w), 2) if lwlock_w else 0.0,
        "deadlocks_delta": (deadlocks_pts[-1] - deadlocks_pts[0]) if len(deadlocks_pts) >= 2 else 0,
        "wal_bytes_delta": (wal_pts[-1] - wal_pts[0]) if len(wal_pts) >= 2 else 0,
        "goroutine_slope": round(linear_slope(gr_ts, gr_vals), 4),
        "goroutines_first": gr_vals[0] if gr_vals else 0.0,
        "goroutines_last": gr_vals[-1] if gr_vals else 0.0,
        "fds_max": max(be_fds) if be_fds else 0,
        "fds_first": be_fds[0] if be_fds else 0,
        "fds_last": be_fds[-1] if be_fds else 0,
        "nofile_limit": nofile_lim,
        "restarts": restarts,
        "outbox_pending_slope": round(linear_slope(ob_ts, ob_pend), 4),
        "outbox_pending_start": ob_pend[0] if ob_pend else 0,
        "outbox_pending_end": ob_pend[-1] if ob_pend else 0,
        "outbox_tenant_ages": {t: {"p95": round(pct_list(v, 0.95), 2), "max": round(max(v), 2)}
                               for t, v in ob_tenant_ages.items()},
        "mailpit_accepted_delta": mailpit_accepted_delta(db) or mailpit_accepted_delta(be),
        "meas_s": meas_s,
    }

def evaluate_test(tdir: Path, slo: dict):
    manifest = load_json(tdir / "manifest.json", {}) or {}
    tid = manifest.get("id", tdir.name)
    ruleset = manifest.get("ruleset", "capacity")
    env = manifest.get("env", {})
    phases = manifest.get("phases", [])

    # Handle smoke / calibration early
    if manifest.get("script") == "calibration":
        cal = load_json(tdir / "calibration.json", {}) or {}
        return {"id": tid, "ruleset": ruleset, "verdict": "PASS" if cal.get("ceiling_rps", 0) > 0 else "FAIL",
                "calibration": cal, "failed_criteria": [], "invalid_reasons": []}
    if manifest.get("script") == "smoke":
        ec = int((tdir / "exit_code").read_text().strip()) if (tdir / "exit_code").exists() else 1
        return {"id": tid, "ruleset": ruleset, "verdict": "PASS" if ec == 0 else "FAIL",
                "failed_criteria": [] if ec == 0 else ["SMOKE_FAILED"], "invalid_reasons": []}

    red = load_json(tdir / "reduced.json")
    if not red:
        return {"id": tid, "ruleset": ruleset, "verdict": "ERROR",
                "failed_criteria": ["MISSING_REDUCED_JSON"], "invalid_reasons": []}

    t0 = float(red.get("t0") or 0.0)
    k6_sum = {}
    if (tdir / "k6_summary_line.txt").exists():
        ln = (tdir / "k6_summary_line.txt").read_text(encoding="utf-8", errors="replace").strip()
        if "K6_SUMMARY_JSON:" in ln:
            k6_sum = json.loads(ln.split("K6_SUMMARY_JSON:", 1)[1])

    is_pg_pause = (tid == "E8-F3-PGPAUSE")
    samp = summarize_samplers(tdir, t0, phases, slo, is_pg_pause=is_pg_pause)
    aud_db = load_json(tdir / "audit_db.json", {}) or {}
    faults = load_jsonl(tdir / "faults.jsonl")
    meta = load_json(tdir / "meta.json", {}) or {}
    tier_of = {row[0]: row[1] for row in (meta.get("plan") or [])}

    failed, invalid = [], []
    iso_breach = int(k6_sum.get("isolation_breach") or 0)
    if iso_breach > 0:
        failed.append(f"XT-ISO:isolation_breach={iso_breach}")

    # ---- Validity (§3.4) ----
    val_cfg = slo["validity"]
    max_vus = int(env.get("MAX_VUS", "1500"))
    if samp["loadgen_cpu_mean"] > val_cfg["loadgen_cpu_mean_max"]:
        invalid.append(f"VAL-LG-CPU:{samp['loadgen_cpu_mean']}>{val_cfg['loadgen_cpu_mean_max']}")
    if ruleset != "stress" and samp["loadgen_vus_max"] >= val_cfg["loadgen_vus_ratio_max"] * max_vus:
        invalid.append(f"VAL-LG-VUS:{samp['loadgen_vus_max']}/{max_vus}")
    for host, cov in samp["coverage"].items():
        if cov < val_cfg["sampler_coverage_min"]:
            invalid.append(f"VAL-NOISE:coverage_{host}={cov}")

    # ---- Integrity (§4.4) ----
    hard_fail = iso_breach > 0
    pg_aud = aud_db.get("pg") or {}
    if pg_aud:
        idem_st = pg_aud.get("idem_by_status") or {}
        if int(idem_st.get("IN_PROGRESS") or 0) != 0:
            failed.append(f"INT-INPROG:{idem_st.get('IN_PROGRESS')}")
        if manifest.get("audit_tenant_match") and int(pg_aud.get("tenant_mismatch") or 0) != 0:
            failed.append(f"INT-MISMATCH:{pg_aud.get('tenant_mismatch')}")
        if int(pg_aud.get("outbox_expired_processing") or 0) != 0:
            failed.append(f"INT-OUTBOX-LEASE:{pg_aud.get('outbox_expired_processing')}")
        # Check no lost acknowledged writes (skip for P3/E7 where rows are deleted)
        if manifest.get("profile") != "P3" and ruleset != "churn":
            agg_all = red.get("aggregate") or {}
            k6_201 = 0
            for ph_data in agg_all.values():
                for cls in ("create", "create_email", "noisy_flood", "noisy_email", "noisy_big", "noisy_conn", "spike"):
                    st = (ph_data.get(cls) or {}).get("statuses") or {}
                    k6_201 += int(st.get("201") or 0)
            orders_cnt = int(pg_aud.get("orders_count") or 0)
            if orders_cnt < k6_201:
                failed.append(f"INT-LOST-WRITE:orders={orders_cnt}<k6_201={k6_201}")
                hard_fail = True

    # ---- Resource exhaustion (§3.2) ----
    def check_resources():
        rc = slo["resources"]
        if samp["backend_cpu_mean"] > rc["backend_cpu_mean_max"]:
            failed.append(f"RES-CPU-B-MEAN:{samp['backend_cpu_mean']}")
        if samp["backend_cpu_p95"] > rc["backend_cpu_p95_max"]:
            failed.append(f"RES-CPU-B-P95:{samp['backend_cpu_p95']}")
        if samp["db_cpu_mean"] > rc["db_cpu_mean_max"]:
            failed.append(f"RES-CPU-D-MEAN:{samp['db_cpu_mean']}")
        if samp["db_cpu_p95"] > rc["db_cpu_p95_max"]:
            failed.append(f"RES-CPU-D-P95:{samp['db_cpu_p95']}")
        if samp["db_iowait_mean"] > rc["db_iowait_mean_max"]:
            failed.append(f"RES-IOW:{samp['db_iowait_mean']}")
        if samp["backend_mem_avail_min"] < rc["backend_mem_avail_pct_min"]:
            failed.append(f"RES-MEM-B-AVAIL:{samp['backend_mem_avail_min']}")
        if samp["backend_rss_mib_max"] > rc["backend_rss_mib_max"]:
            failed.append(f"RES-MEM-B-RSS:{samp['backend_rss_mib_max']}")
        if samp["db_mem_avail_min"] < rc["db_mem_avail_pct_min"]:
            failed.append(f"RES-MEM-D-AVAIL:{samp['db_mem_avail_min']}")
        if samp["db_pg_mem_pct_max"] > rc["db_pg_mem_pct_max"]:
            failed.append(f"RES-MEM-D-PG:{samp['db_pg_mem_pct_max']}")
        if samp["disk_util_mean"] > rc["disk_util_mean_max"]:
            failed.append(f"RES-DISK-UTIL:{samp['disk_util_mean']}")
        if samp["disk_w_await_mean"] > rc["disk_w_await_mean_max"]:
            failed.append(f"RES-DISK-AWAIT:{samp['disk_w_await_mean']}")
        if samp["disk_iops_p95"] > rc["disk_iops_p95_max"]:
            failed.append(f"RES-DISK-IOPS:{samp['disk_iops_p95']}")
        if samp["disk_kbs_p95"] > rc["disk_kbs_p95_max"]:
            failed.append(f"RES-DISK-KBS:{samp['disk_kbs_p95']}")
        if samp["pgb_cl_waiting_mean"] > rc["pgb_cl_waiting_mean_max"]:
            failed.append(f"RES-PGB-WAIT:{samp['pgb_cl_waiting_mean']}")
        if samp["pgb_maxwait_us_max"] > rc["pgb_maxwait_us_max"]:
            failed.append(f"RES-PGB-MAXWAIT:{samp['pgb_maxwait_us_max']}")
        if samp["pool_acquire_ms"] > rc["pool_acquire_ms_max"]:
            failed.append(f"RES-POOL-ACQ:{samp['pool_acquire_ms']}")
        if samp["pool_empty_ratio"] > rc["pool_empty_ratio_max"]:
            failed.append(f"RES-POOL-EMPTY:{samp['pool_empty_ratio']}")
        if samp["pg_lock_wait_mean"] > rc["pg_lock_wait_mean_max"]:
            failed.append(f"RES-LOCK:{samp['pg_lock_wait_mean']}")
        if samp["pg_lwlock_wait_mean"] > rc["pg_lwlock_wait_mean_max"]:
            failed.append(f"RES-LWLOCK:{samp['pg_lwlock_wait_mean']}")
        if samp["deadlocks_delta"] != 0:
            failed.append(f"RES-DEADLOCK:{samp['deadlocks_delta']}")
        if samp["goroutine_slope"] > rc["goroutine_slope_max_per_s"]:
            failed.append(f"RES-GO-GR:{samp['goroutine_slope']}")
        if samp["nofile_limit"] > 0 and samp["fds_max"] > rc["fd_ratio_max"] * samp["nofile_limit"]:
            failed.append(f"RES-GO-FD:{samp['fds_max']}/{samp['nofile_limit']}")
        for cname, ci in samp["restarts"].items():
            if ci["delta_restarts"] > 0 or ci["oom"]:
                failed.append(f"RES-CRASH:{cname}:{ci}")
        ob_lim = slo["outbox"]["end_pending_mult"] * samp["outbox_pending_start"] + slo["outbox"]["end_pending_pad"]
        if samp["outbox_pending_end"] > ob_lim:
            failed.append(f"RES-OUTBOX-END:{samp['outbox_pending_end']}>{ob_lim}")

    # ---- Per-tenant SLOs & cross-tenant (§3.1, §3.3) ----
    excluded = {"_admin", "_none"}
    if ruleset in ("noisy", "noisy_char"):
        excluded.add(env.get("NOISY_TENANT", "t00005"))
    if ruleset in ("spike_tenant", "spike_char"):
        excluded.add(env.get("SPIKE_TENANT", "t00010"))

    def eval_phase_tenants(ph_name):
        tmap = (red.get("tenants") or {}).get(ph_name) or {}
        small_pools = {}
        indiv_w_p99_by_tier = {}
        goodputs = []
        tot_comp, tot_429 = 0, 0
        worst_w_p99 = 0.0
        for t_id, groups in tmap.items():
            if t_id in excluded:
                continue
            tr = tier_of.get(t_id, "uniform")
            t_n, t_fail = 0, 0
            for grp, slo_key in (("_write", "write"), ("_read", "read")):
                g = groups.get(grp)
                if not g or g.get("n", 0) == 0:
                    continue
                t_n += g["n"]
                t_fail += g["fail"]
                tot_comp += g["n"]
                tot_429 += int((g.get("statuses") or {}).get("429") or 0)
                if g["n"] >= slo["min_samples_individual"]:
                    if g["p95"] > slo[slo_key]["p95_ms"] or g["p99"] > slo[slo_key]["p99_ms"]:
                        failed.append(f"SLO-{slo_key[0].upper()}:{ph_name}:{t_id}:p95={g['p95']},p99={g['p99']}")
                    if grp == "_write":
                        indiv_w_p99_by_tier.setdefault(tr, []).append(g["p99"])
                        worst_w_p99 = max(worst_w_p99, g["p99"])
                else:
                    small_pools.setdefault((tr, grp, slo_key), []).append(g)
            if t_n > 0:
                if t_n >= slo["small_error_min_reqs"]:
                    if t_fail / t_n > slo["error_rate_max"]:
                        failed.append(f"SLO-E:{ph_name}:{t_id}:{t_fail}/{t_n}")
                elif t_fail > slo["small_error_max_count"]:
                    failed.append(f"SLO-E:{ph_name}:{t_id}:{t_fail}/{t_n}")
                gp = (t_n - t_fail) / t_n
                goodputs.append(gp)
                if gp < slo["tenant_goodput_ratio_min"]:
                    failed.append(f"SLO-T-TEN:{ph_name}:{t_id}:gp={gp:.5f}")
        for (tr, grp, slo_key), entries in small_pools.items():
            m = merge_hists(entries)
            if m["p95"] > slo[slo_key]["p95_ms"] or m["p99"] > slo[slo_key]["p99_ms"]:
                failed.append(f"SLO-{slo_key[0].upper()}-POOL:{ph_name}:{tr}:p95={m['p95']},p99={m['p99']}")
            if grp == "_write":
                worst_w_p99 = max(worst_w_p99, m["p99"])
        for tr, p99s in indiv_w_p99_by_tier.items():
            if len(p99s) >= 2:
                med = statistics.median(p99s)
                if max(p99s) > slo["cross_tenant"]["spread_mult"] * med + slo["cross_tenant"]["spread_pad_ms"]:
                    failed.append(f"XT-SPREAD:{ph_name}:{tr}:max={max(p99s)},med={med}")
        j = jain(goodputs)
        if goodputs and j < slo["cross_tenant"]["jain_min"]:
            failed.append(f"XT-JAIN:{ph_name}:{j:.5f}")
        if tot_comp > 0 and (tot_429 / tot_comp) > slo["cross_tenant"]["compliant_429_max"]:
            failed.append(f"XT-429:{ph_name}:{tot_429}/{tot_comp}")
        return {"worst_write_p99": round(worst_w_p99, 3), "jain": round(j, 5)}

    def check_throughput_and_outbox(meas_phases):
        dropped = red.get("dropped") or {}
        for ph in meas_phases:
            dr = int(dropped.get(f"{ph}|fleet") or 0)
            if dr > 0:
                failed.append(f"SLO-T-DROPPED:{ph}:{dr}")
        if env.get("RATE") and ruleset in ("capacity", "churn"):
            offered = float(env["RATE"])
            for ph in meas_phases:
                agg = (red.get("aggregate") or {}).get(ph) or {}
                ach = float((agg.get("_write") or {}).get("rps", 0.0)) + float((agg.get("_read") or {}).get("rps", 0.0))
                if offered > 0 and ach < slo["throughput_achieved_ratio_min"] * offered:
                    failed.append(f"SLO-T-RPS:{ph}:{ach:.1f}/{offered:.1f}")
        if samp["outbox_pending_slope"] > slo["outbox"]["pending_slope_max_per_s"]:
            failed.append(f"SLO-O-SLOPE:{samp['outbox_pending_slope']}")
        for t_id, ages in samp["outbox_tenant_ages"].items():
            if t_id in excluded:
                continue
            if ages["p95"] > slo["outbox"]["age_p95_s"] or ages["max"] > slo["outbox"]["age_max_s"]:
                failed.append(f"SLO-O-AGE:{t_id}:p95={ages['p95']},max={ages['max']}")

    def check_worst_window():
        tw = red.get("tenant_windows_60s") or {}
        meas_wins = [(p[1], p[2]) for p in phases if p[3]]
        lim = slo["worst_window_p99_mult"] * slo["write"]["p99_ms"]
        for t_id, wmap in tw.items():
            if t_id in excluded:
                continue
            for wk, st in wmap.items():
                ws = int(wk) * 60
                if any(a <= ws and ws + 60 <= b for a, b in meas_wins) and st.get("n", 0) >= 200:
                    if st.get("p99", 0.0) > lim:
                        failed.append(f"SLO-WW:{t_id}:w{wk}:p99={st['p99']}")
                        break

    def compute_recovery(start_rel, end_rel):
        tl = red.get("timeline_10s") or {}
        tlt = red.get("timeline_10s_tier") or {}
        ks = sorted(int(k) for k in tl.keys())
        ttd = None
        for k in ks:
            if k * 10 >= start_rel:
                w, r = tl[str(k)].get("write", {}), tl[str(k)].get("read", {})
                if (w.get("fail", 0) + r.get("fail", 0)) > 0:
                    ttd = round(max(0.0, k * 10 - start_rel), 1)
                    break
        def win_ok(k):
            entry_k = tl.get(str(k)) or {}
            for grp, p99_lim in (("write", slo["write"]["p99_ms"]), ("read", slo["read"]["p99_ms"])):
                g = entry_k.get(grp)
                if g and g.get("n", 0) > 0:
                    if g["fail"] / g["n"] > slo["error_rate_max"] or g["p99"] > p99_lim:
                        return False
            for tr, trd in (tlt.get(str(k)) or {}).items():
                if tr in ("noisy", "spike", "admin"):
                    continue
                for grp, p99_lim in (("write", slo["write"]["p99_ms"]), ("read", slo["read"]["p99_ms"])):
                    g = trd.get(grp)
                    if g and g.get("n", 0) >= 20:
                        if g["fail"] / g["n"] > slo["error_rate_max"] or g["p99"] > p99_lim:
                            return False
            return True
        ttr = None
        for k in ks:
            if k * 10 >= end_rel:
                if all(win_ok(k + d) for d in (0, 1, 2)):
                    ttr = round(max(0.0, k * 10 - end_rel), 1)
                    break
        err_budget = 0
        hi = end_rel + (ttr if ttr is not None else 300.0)
        for k in ks:
            if start_rel <= k * 10 <= hi:
                for grp in ("write", "read"):
                    err_budget += int((tl[str(k)].get(grp) or {}).get("fail") or 0)
        return {"ttd_s": ttd, "ttr_s": ttr, "error_budget": err_budget}

    extra_out = {}
    meas_names = [p[0] for p in phases if p[3]]

    if ruleset == "capacity":
        for ph in meas_names:
            extra_out[ph] = eval_phase_tenants(ph)
        check_throughput_and_outbox(meas_names)
        check_worst_window()
        check_resources()
    elif ruleset in ("noisy", "spike_tenant"):
        atk_ph = "noise" if ruleset == "noisy" else "spike"
        ctrl_t = (red.get("tenants") or {}).get("control") or {}
        atk_t = (red.get("tenants") or {}).get(atk_ph) or {}
        eval_phase_tenants(atk_ph)
        for t_id, g_atk in atk_t.items():
            if t_id in excluded or t_id not in ctrl_t:
                continue
            cw, aw = ctrl_t[t_id].get("_write"), g_atk.get("_write")
            if cw and aw and cw["n"] >= slo["min_samples_individual"] and aw["n"] >= slo["min_samples_individual"]:
                lim = max(slo["cross_tenant"]["victim_p99_mult"] * cw["p99"],
                          cw["p99"] + slo["cross_tenant"]["victim_p99_pad_ms"])
                if aw["p99"] > lim:
                    failed.append(f"XT-VICTIM-P99:{t_id}:{aw['p99']}>{lim:.1f}")
                if (aw["fail"] / aw["n"]) - (cw["fail"] / cw["n"]) > slo["cross_tenant"]["victim_fail_delta_max"]:
                    failed.append(f"XT-VICTIM-ERR:{t_id}")
        check_throughput_and_outbox(["control", atk_ph])
    elif ruleset == "spike_agg":
        hp = ((red.get("aggregate") or {}).get("hold_peak") or {}).get("_write") or {}
        if hp.get("n", 0) > 0:
            if hp["fail"] / hp["n"] > slo["spike_agg"]["hold_error_rate_max"]:
                failed.append(f"SPIKE-ERR:{hp['fail']}/{hp['n']}")
            if hp["p99"] > slo["spike_agg"]["hold_p99_ms_max"]:
                failed.append(f"SPIKE-P99:{hp['p99']}")
        if int((red.get("dropped") or {}).get("hold_peak|fleet") or 0) > 0:
            failed.append("SPIKE-DROPPED")
        rd_end = next((p[2] for p in phases if p[0] == "ramp_down"), 256)
        rec = compute_recovery(rd_end - 120, rd_end)
        extra_out["recovery"] = rec
        if rec["ttr_s"] is None or rec["ttr_s"] > slo["spike_agg"]["ttr_s_max"]:
            failed.append(f"SPIKE-TTR:{rec['ttr_s']}")
    elif ruleset == "failure":
        f_start = next((float(e["ts"]) - t0 for e in faults if e.get("event") == "inject_start"), 240.0)
        f_end = next((float(e["ts"]) - t0 for e in reversed(faults) if e.get("event") == "inject_end"), f_start + 5.0)
        rec = compute_recovery(f_start, f_end)
        extra_out["recovery"] = rec
        lim = slo["recovery_ttr_s"].get(tid, 30)
        if tid == "E8-F6-SMTP":
            eval_phase_tenants("fault")
        elif rec["ttr_s"] is None or rec["ttr_s"] > lim:
            failed.append(f"REC-TTR:{rec['ttr_s']}>{lim}")
    def check_rss_growth(cfg: dict, code: str):
        base = float(samp.get("backend_rss_mib_steady_start") or samp.get("backend_rss_mib_first") or 0.0)
        end = float(samp.get("backend_rss_mib_steady_end") or samp.get("backend_rss_mib_last") or 0.0)
        if base <= 0:
            return
        delta = end - base
        growth = delta / base
        if delta > float(cfg.get("rss_growth_min_mib", 32.0)) and growth > float(cfg["rss_growth_max"]):
            failed.append(f"{code}:{growth:.3f}")

    if ruleset in ("churn", "onboard"):
        for ph in meas_names:
            eval_phase_tenants(ph)
        check_throughput_and_outbox(meas_names)
        check_rss_growth(slo["churn"], "CHURN-RSS")
        f10 = [v for info in (red.get("first_requests") or {}).values() for v in info.get("lat_ms", [])]
        if f10 and pct_list(f10, 0.99) > slo["churn"]["first10_p99_ms_max"]:
            failed.append(f"CHURN-FIRST10:{pct_list(f10, 0.99):.1f}")
    elif ruleset == "soak":
        for ph in meas_names:
            eval_phase_tenants(ph)
        check_throughput_and_outbox(meas_names)
        check_resources()
        # Drift checks: last 3 windows vs first 3 windows (min 10-25)
        w_p99 = [((red.get("aggregate") or {}).get(ph) or {}).get("_write", {}).get("p99", 0.0) for ph in meas_names]
        if len(w_p99) >= 6 and statistics.mean(w_p99[:3]) > 0:
            if statistics.mean(w_p99[-3:]) > slo["soak"]["p99_drift_mult"] * statistics.mean(w_p99[:3]):
                failed.append(f"SOAK-P99-DRIFT:{statistics.mean(w_p99[-3:]):.1f}/{statistics.mean(w_p99[:3]):.1f}")
        check_rss_growth(slo["soak"], "SOAK-RSS")
        tbls = pg_aud.get("tables") or {}
        dead_min = int(slo["soak"].get("dead_tuple_min_count", 5000))
        for tname, ti in tbls.items():
            live = max(1, int(ti.get("live") or 0))
            dead = int(ti.get("dead") or 0)
            if dead >= dead_min and dead / live > slo["soak"]["dead_tuple_ratio_max"]:
                failed.append(f"SOAK-DEAD-TUP:{tname}")
    elif ruleset == "parity_spike":
        hp = ((red.get("aggregate") or {}).get("hold_peak") or {}).get("_write") or {}
        prev = slo["previous_batch"]
        extra_out["hold_peak"] = hp
        if hp.get("rps", 0) < 6125 or hp.get("fail", 0) > 0:
            failed.append(f"G-PARITY-3:rps={hp.get('rps')},fail={hp.get('fail')}")
        if hp.get("p99", 0) > 1.35 * prev["spike_hold_p99_ms"]:
            failed.append(f"G-PARITY-3-P99:{hp.get('p99')}")
    # overhead / noisy_char / spike_char / stress / stress_rec are characterization (only integrity/validity fail)

    if invalid:
        verdict = "INVALID"
    elif failed:
        verdict = "FAIL"
    else:
        verdict = "PASS"

    agg_meas = ((red.get("aggregate") or {}).get(meas_names[-1]) or {}) if meas_names else {}
    return {
        "id": tid, "ruleset": ruleset, "profile": manifest.get("profile"), "verdict": verdict,
        "hard_fail": hard_fail, "isolation_breach": iso_breach,
        "invalid_reasons": invalid, "failed_criteria": failed[:30],
        "failed_count": len(failed),
        "aggregate_write": agg_meas.get("_write", {}),
        "aggregate_read": agg_meas.get("_read", {}),
        "samplers": {k: v for k, v in samp.items() if k != "outbox_tenant_ages"},
        "extra": extra_out,
    }

def build_report(slo, temp_dir=TEMP_DIR):
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    state = load_json(temp_dir / "campaign_state.json", {}) or {}
    verdicts = {}
    if temp_dir.exists():
        for p in sorted(temp_dir.iterdir()):
            if p.is_dir() and (p / "manifest.json").exists():
                v = evaluate_test(p, slo)
                verdicts[v["id"]] = v
                json.dump(v, open(RESULTS_DIR / f"{v['id']}.json", "w", encoding="utf-8"), indent=2)

    prev = slo["previous_batch"]
    a01 = [verdicts[k]["calibration"]["c128_rps"] for k in ("A01-1", "A01-2", "A01-3") if k in verdicts]
    a02 = [verdicts[k]["calibration"]["c128_rps"] for k in ("A02-1", "A02-2", "A02-3") if k in verdicts]
    med_a01 = statistics.median(a01) if a01 else 0.0
    med_a02 = statistics.median(a02) if a02 else 0.0
    d_a02_a01 = ((med_a02 - med_a01) / med_a01 * 100.0) if med_a01 else 0.0
    d_a02_prev = ((med_a02 - prev["c128_rps"]) / prev["c128_rps"] * 100.0) if prev["c128_rps"] else 0.0

    lines = [
        "# Argus Forge Go Stack: Multi-Tenancy Test Results",
        "",
        "## 1. Environment and Post-Rewrite Benchmark Parity Gate",
        "",
        f"- Stack: `{state.get('stack')}` | Capacity: **N_CAP = {state.get('N_CAP')} tenants** (R_CAP = **{state.get('R_CAP')} req/s**, limiting criterion: `{state.get('limiting_criterion')}`)",
        "- Note: README Python numbers used a different topology and are non-comparable; parity is gated against the previous Go EC2 batch (`temp/ec2_spike_logs/`).",
        "",
        "| Benchmark | Previous Go EC2 Batch | Current `:tenancy` (P0) | Delta (%) | Gate |",
        "|---|---:|---:|---:|---|",
        f"| Calibration c128 (req/s) | {prev['c128_rps']:.1f} | {med_a02:.1f} (vs `:parity` {med_a01:.1f}, Δ {d_a02_a01:+.2f}%) | {d_a02_prev:+.2f}% | G-PARITY-1/2 |",
    ]
    if "A03" in verdicts:
        hp = verdicts["A03"].get("extra", {}).get("hold_peak", {})
        dr = ((hp.get("rps", 0) - prev["spike_hold_rps"]) / prev["spike_hold_rps"] * 100.0) if prev["spike_hold_rps"] else 0.0
        lines.append(f"| Spike Hold Peak (req/s / p50 / p99 / err) | {prev['spike_hold_rps']:.1f} / {prev['spike_hold_p50_ms']:.2f}ms / {prev['spike_hold_p99_ms']:.2f}ms / 0% | {hp.get('rps',0):.1f} / {hp.get('p50',0):.2f}ms / {hp.get('p99',0):.2f}ms / {hp.get('fail',0)} | {dr:+.2f}% | {verdicts['A03']['verdict']} |")

    lines.extend(["", "## 2. E1 Tenancy Overhead", "", "| Test | Profile | Write RPS | p50 (ms) | p99 (ms) | BE CPU% | DB CPU% | WAL B/req | Go RSS MiB |", "|---|---|---:|---:|---:|---:|---:|---:|---:|"])
    for tid, v in verdicts.items():
        if tid.startswith("E1"):
            w, s = v.get("aggregate_write", {}), v.get("samplers", {})
            nreq = max(1, int(w.get("n", 0)))
            wal_req = s.get("wal_bytes_delta", 0) / nreq
            lines.append(f"| {tid} | {v.get('profile')} | {w.get('rps',0):.1f} | {w.get('p50',0):.2f} | {w.get('p99',0):.2f} | {s.get('backend_cpu_mean',0):.1f} | {s.get('db_cpu_mean',0):.1f} | {wal_req:.1f} | {s.get('backend_rss_mib_max',0):.1f} |")

    lines.extend(["", "## 3. E2 Capacity Curve", "", "| Test | Write RPS | Write p99 | Read p99 | BE CPU% | DB CPU% | DB IOPS p95 | PgB wait | Pool acq ms | Verdict | Failed |", "|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---|"])
    for tid, v in verdicts.items():
        if tid.startswith("E2"):
            w, r, s = v.get("aggregate_write", {}), v.get("aggregate_read", {}), v.get("samplers", {})
            lines.append(f"| {tid} | {w.get('rps',0):.1f} | {w.get('p99',0):.2f} | {r.get('p99',0):.2f} | {s.get('backend_cpu_mean',0):.1f} | {s.get('db_cpu_mean',0):.1f} | {s.get('disk_iops_p95',0):.0f} | {s.get('pgb_cl_waiting_mean',0):.2f} | {s.get('pool_acquire_ms',0):.2f} | {v['verdict']} | {', '.join(v['failed_criteria'][:3])} |")

    lines.extend(["", "## 4. E3-E8 Summary (Noisy, Spike, Stress, Churn, Failure, Soak)", "", "| Test | Ruleset | Profile | Verdict | Key Metric / Recovery | Failed |", "|---|---|---|---|---|---|"])
    for tid, v in verdicts.items():
        if tid[:2] in ("E3", "E4", "E5", "E6", "E7", "E8"):
            rec = v.get("extra", {}).get("recovery")
            km = f"TTD={rec.get('ttd_s')}s TTR={rec.get('ttr_s')}s err={rec.get('error_budget')}" if rec else f"w_p99={v.get('aggregate_write',{}).get('p99',0)}ms"
            lines.append(f"| {tid} | {v['ruleset']} | {v.get('profile')} | {v['verdict']} | {km} | {', '.join(v['failed_criteria'][:3])} |")

    REPORT_PATH.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"REPORT_WRITTEN {REPORT_PATH} tests={len(verdicts)}")

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--test", default="")
    ap.add_argument("--verdict", action="store_true")
    ap.add_argument("--report", action="store_true")
    ap.add_argument("--temp-dir", default=str(TEMP_DIR))
    args = ap.parse_args()
    slo = load_json(SLO_PATH)
    if args.verdict:
        v = evaluate_test(Path(args.temp_dir) / args.test, slo)
        print("VERDICT_JSON:" + json.dumps(v))
    elif args.report:
        build_report(slo, Path(args.temp_dir))
    else:
        ap.error("Specify --verdict or --report")

if __name__ == "__main__":
    main()
