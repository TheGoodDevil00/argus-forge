#!/usr/bin/env python3
"""Generate, validate, and resolve the Argus Forge multi-tenancy test matrix."""
import argparse
import copy
import json
import math
import os
import re

PLACEHOLDER_RE = re.compile(r"^\{([A-Z_]+)(?:\*([0-9.]+))?\}$")
ALLOWED_VARS = {"C", "R_HIGH", "R_LOW", "R_CAP", "N_CAP", "N"}

def parse_secs(s):
    s = str(s).strip()
    m = re.match(r"^(\d+(?:\.\d+)?)(ms|s|m|h)$", s)
    if not m:
        raise ValueError(f"bad duration: {s}")
    v = float(m.group(1))
    unit = m.group(2)
    return int(round(v / 1000.0 if unit == "ms" else v if unit == "s" else v * 60 if unit == "m" else v * 3600))

def resolve_val(v, state):
    s = str(v)
    m = PLACEHOLDER_RE.match(s)
    if not m:
        return s
    var, mult = m.group(1), m.group(2)
    if var not in state or state[var] is None:
        raise KeyError(f"Unresolved placeholder {s}: missing {var} in state")
    val = float(state[var]) * (float(mult) if mult else 1.0)
    return str(max(1, int(round(val))))

def compute_phases(mode, env, faults=None):
    faults = faults or []
    if mode in ("mt_steady", "mt_churn"):
        r, w, m = parse_secs(env["RAMP"]), parse_secs(env["WARMUP"]), parse_secs(env["MEASURE"])
        out = [["ramp", 0, r, False]]
        if w > 0:
            out.append(["warm", r, r + w, False])
        out.append(["measure", r + w, r + w + m, True])
        return out
    if mode == "mt_failure":
        r, w, m = parse_secs(env["RAMP"]), parse_secs(env["WARMUP"]), parse_secs(env["MEASURE"])
        fd = int(faults[0]["duration"]) if faults else 0
        f_end = 240 + max(5, fd)
        end = r + w + m
        return [
            ["ramp", 0, r, False],
            ["warm", r, r + w, False],
            ["pre", r + w, 240, True],
            ["fault", 240, min(f_end, end), True],
            ["post", min(f_end, end), end, True],
        ]
    if mode == "mt_noisy":
        r = parse_secs(env["RAMP"])
        c, nz, rec = parse_secs(env["CONTROL"]), parse_secs(env["NOISE"]), parse_secs(env["RECOVERY"])
        return [
            ["ramp", 0, r, False],
            ["warm", r, r + 60, False],
            ["control", r + 60, r + c, True],
            ["noise", r + c, r + c + nz, True],
            ["recovery_first60", r + c + nz, r + c + nz + 60, True],
            ["recovery_rest", r + c + nz + 60, r + c + nz + rec, True],
        ]
    if mode in ("mt_spike_agg", "spike_profile"):
        w = parse_secs(env.get("WARMUP", env.get("WARMUP_DURATION", "2m")))
        ru = parse_secs(env.get("RAMP_UP", env.get("RAMP_UP_DURATION", "15s")))
        h = parse_secs(env.get("HOLD", env.get("HOLD_DURATION", "2m")))
        rd = parse_secs(env.get("RAMP_DOWN", env.get("RAMP_DOWN_DURATION", "1s")))
        rec = parse_secs(env.get("RECOVERY", env.get("RECOVERY_DURATION", "3m")))
        p0 = max(0, w - 60)
        p1, p2, p3, p4, p5 = w, w + ru, w + ru + h, w + ru + h + rd, w + ru + h + rd + rec
        out = []
        if p0 > 0:
            out.append(["warmup", 0, p0, False])
        out.extend([
            ["baseline", p0, p1, True],
            ["spike_ramp", p1, p2, False],
            ["hold_peak", p2, p3, True],
            ["ramp_down", p3, p4, False],
            ["recovery_first_30s", p4, min(p5, p4 + 30), True],
            ["recovery_steady", min(p5, p4 + 30), p5, True],
        ])
        return out
    if mode == "mt_spike_tenant":
        r = parse_secs(env["RAMP"])
        p, sd, po = parse_secs(env["PRE"]), parse_secs(env["SPIKE_DURATION"]), parse_secs(env["POST"])
        return [
            ["ramp", 0, r, False],
            ["warm", r, r + 60, False],
            ["control", r + 60, r + p, True],
            ["spike", r + p, r + p + sd, True],
            ["post_first60", r + p + sd, r + p + sd + 60, True],
            ["post_rest", r + p + sd + 60, r + p + sd + po, True],
        ]
    if mode == "mt_stress":
        # Concrete steps only computable once STRESS_START/STEP/MAX are integers.
        try:
            start, step, mx = int(env["STRESS_START"]), int(env["STRESS_STEP"]), int(env["STRESS_MAX"])
        except ValueError:
            return [["stress_placeholder", 0, 1, True]]
        hold = parse_secs(env["STEP_HOLD"])
        out = [["ramp_init", 0, 30, False]]
        t = 30
        r = start
        idx = 0
        while r <= mx:
            if idx > 0:
                out.append([f"ramp_{r}", t, t + 10, False])
                t += 10
            out.append([f"settle_{r}", t, t + 30, False])
            out.append([f"step_{r}", t + 30, t + hold, True])
            t += hold
            r += step
            idx += 1
        return out
    if mode == "mt_soak":
        total = int(env["SOAK_DURATION"])
        out = [["ramp", 0, 60, False], ["warm", 60, 600, False]]
        t = 600
        idx = 1
        while t < total:
            nxt = min(total, t + 300)
            out.append([f"w{idx:02d}", t, nxt, True])
            t = nxt
            idx += 1
        return out
    if mode == "mt_onboard":
        r = parse_secs(env["RAMP"])
        at, od, po = parse_secs(env["ONBOARD_AT"]), parse_secs(env["ONBOARD_DURATION"]), parse_secs(env["POST"])
        return [
            ["ramp", 0, r, False],
            ["warm", r, r + 60, False],
            ["pre", r + 60, r + at, True],
            ["onboard", r + at, r + at + od, True],
            ["post", r + at + od, r + at + od + po, True],
        ]
    return []

def entry(tid, suite, profile, image, script, env, ruleset, *, reset=True, watchdog=False,
          timeout_s=900, audit_tenant_match=True, faults=None, extra=None):
    faults = faults or []
    mode = env.get("SCENARIO_MODE", "")
    phases = compute_phases(mode, env, faults) if script in ("tenancy_bench.js", "orders_bench.js") and mode else []
    ten_raw = env.get("TENANTS", "1")
    try:
        tw = int(ten_raw) <= 200
    except ValueError:
        tw = True
    e = {
        "id": tid, "suite": suite, "profile": profile, "image": image, "script": script,
        "reset": reset, "watchdog": watchdog, "timeout_s": timeout_s, "ruleset": ruleset,
        "audit_tenant_match": audit_tenant_match, "tenant_windows": tw,
        "env": env, "phases": phases, "faults": faults,
    }
    if extra:
        e.update(extra)
    return e

def build_matrix():
    m = []
    # ---- Suite A: functional smoke, parity, E1 overhead ----
    m.append(entry("A00", "A", "P2", "tenancy", "smoke", {}, "smoke",
                   reset=True, timeout_s=300, audit_tenant_match=False))
    for i in (1, 2, 3):
        m.append(entry(f"A01-{i}", "A", "P0", "parity", "calibration", {}, "parity",
                       reset=True, timeout_s=300, audit_tenant_match=False))
        m.append(entry(f"A02-{i}", "A", "P0", "tenancy", "calibration", {}, "parity",
                       reset=True, timeout_s=300, audit_tenant_match=False))
    m.append(entry("A03", "A", "P0", "tenancy", "orders_bench.js", {
        "SCENARIO_MODE": "spike_profile", "BASELINE_RPS": "710", "SPIKE_RPS": "6250",
        "WARMUP_DURATION": "2m", "RAMP_UP_DURATION": "15s", "HOLD_DURATION": "2m",
        "RAMP_DOWN_DURATION": "1s", "RECOVERY_DURATION": "3m",
        "PREALLOCATED_VUS": "650", "MAX_VUS": "2200", "EMAIL_RATIO": "0.2",
    }, "parity_spike", reset=True, timeout_s=900, audit_tenant_match=False))

    def e1(tid, prof, n, dist, rate, qm="skip", th="1"):
        return entry(tid, "A", prof, "tenancy", "tenancy_bench.js", {
            "SCENARIO_MODE": "mt_steady", "TENANTS": str(n), "DIST": dist, "MIX": "parity",
            "TENANT_HEADER": th, "RATE": rate, "RAMP": "60s", "WARMUP": "60s", "MEASURE": "300s",
            "QUOTA_MODE": qm, "MAX_VUS": "1500",
        }, "overhead", reset=True, timeout_s=900, audit_tenant_match=(th == "1"))

    m.append(e1("E1-N0000", "P0", 1, "uniform", "{R_HIGH}", qm="skip", th="0"))
    for n in (1, 1000, 10, 250, 2, 500, 5, 100, 25, 50):
        m.append(e1(f"E1-N{n:04d}", "P1", n, "uniform", "{R_HIGH}"))
    m.append(e1("E1-N0001b", "P1", 1, "uniform", "{R_HIGH}"))
    for n in (10, 100, 1000):
        m.append(e1(f"E1Z-N{n:04d}", "P1", n, "zipf", "{R_HIGH}"))
    for n in (1, 100, 1000):
        m.append(e1(f"E1L-N{n:04d}", "P1", n, "uniform", "{R_LOW}"))
    for n in (1, 100, 1000):
        m.append(e1(f"E1I-N{n:04d}", "P2", n, "uniform", "{R_HIGH}", qm="loose"))
    m.append(e1("E1-N0000b", "P0", 1, "uniform", "{R_HIGH}", qm="skip", th="0"))

    # ---- Suite B: E2 capacity ----
    for n in range(40, 321, 40):
        m.append(entry(f"E2-N{n:03d}", "B", "P2", "tenancy", "tenancy_bench.js", {
            "SCENARIO_MODE": "mt_steady", "TENANTS": str(n), "DIST": "uniform", "MIX": "realistic",
            "RATE": str(n * 25), "RAMP": "60s", "WARMUP": "120s", "MEASURE": "360s",
            "QUOTA_MODE": "plan", "MAX_VUS": "2000" if n >= 240 else "1500",
        }, "capacity", reset=True, timeout_s=1200, audit_tenant_match=True))
    m.append(entry("E2F-TEMPLATE", "B", "P2", "tenancy", "tenancy_bench.js", {
        "SCENARIO_MODE": "mt_steady", "TENANTS": "{N}", "DIST": "uniform", "MIX": "realistic",
        "RATE": "{N*25}", "RAMP": "60s", "WARMUP": "120s", "MEASURE": "600s",
        "QUOTA_MODE": "plan", "MAX_VUS": "2000",
    }, "capacity", reset=True, timeout_s=1500, audit_tenant_match=True, extra={"template": True}))
    m.append(entry("E2C-TEMPLATE", "B", "P2", "tenancy", "tenancy_bench.js", {
        "SCENARIO_MODE": "mt_steady", "TENANTS": "{N}", "DIST": "uniform", "MIX": "realistic",
        "RATE": "{N*25}", "RAMP": "60s", "WARMUP": "120s", "MEASURE": "1800s",
        "QUOTA_MODE": "plan", "MAX_VUS": "2000",
    }, "capacity", reset=True, timeout_s=2700, audit_tenant_match=True, extra={"template": True}))
    for pct_lbl, mult in (("090", "0.9"), ("100", "1.0"), ("110", "1.1")):
        m.append(entry(f"E2T-{pct_lbl}", "B", "P2", "tenancy", "tenancy_bench.js", {
            "SCENARIO_MODE": "mt_steady", "TENANTS": "100", "DIST": "tiered", "MIX": "realistic",
            "RATE": f"{{R_CAP*{mult}}}", "RAMP": "60s", "WARMUP": "120s", "MEASURE": "360s",
            "QUOTA_MODE": "plan", "MAX_VUS": "2000",
        }, "capacity", reset=True, timeout_s=1200, audit_tenant_match=True))

    # ---- Suite C: E3 noisy neighbour, E4 spike, E5 stress ----
    noisy_specs = [
        ("FLOOD", "flood", "{R_CAP*0.5}", {}),
        ("EMAIL", "email", "{R_CAP*0.2}", {}),
        ("HOTKEY", "hotkey", "{R_CAP*0.1}", {}),
        ("BIG", "bigpayload", "300", {"PAD_BYTES": "65536"}),
        ("CONN", "connchurn", "500", {}),
    ]
    for code, kind, nrps, extra_env in noisy_specs:
        for prof in ("P1", "P2"):
            env = {
                "SCENARIO_MODE": "mt_noisy", "TENANTS": "50", "DIST": "zipf", "MIX": "realistic",
                "RATE": "{R_CAP*0.6}", "NOISY_TENANT": "t00005", "NOISE_KIND": kind,
                "NOISE_RPS": nrps, "RAMP": "60s", "CONTROL": "180s", "NOISE": "240s",
                "RECOVERY": "180s", "QUOTA_MODE": "plan" if prof == "P2" else "skip", "MAX_VUS": "2000",
            }
            env.update(extra_env)
            m.append(entry(f"E3-{code}-{prof}", "C", prof, "tenancy", "tenancy_bench.js", env,
                           "noisy" if prof == "P2" else "noisy_char", reset=True, timeout_s=1500,
                           audit_tenant_match=True))
    for i in (1, 2):
        m.append(entry(f"E4-AGG-{i}", "C", "P2", "tenancy", "tenancy_bench.js", {
            "SCENARIO_MODE": "mt_spike_agg", "TENANTS": "100", "DIST": "zipf", "MIX": "realistic",
            "BASELINE_RPS": "{R_CAP*0.3}", "SPIKE_RPS": "{R_CAP*1.2}",
            "QUOTA_BASIS_RPS": "{R_CAP*1.2}", "QUOTA_MODE": "plan",
            "WARMUP": "2m", "RAMP_UP": "15s", "HOLD": "2m", "RAMP_DOWN": "1s", "RECOVERY": "3m",
            "MAX_VUS": "2500",
        }, "spike_agg", reset=True, timeout_s=1200, audit_tenant_match=True))
    for prof in ("P2", "P1"):
        m.append(entry(f"E4-TEN-{prof}", "C", prof, "tenancy", "tenancy_bench.js", {
            "SCENARIO_MODE": "mt_spike_tenant", "TENANTS": "50", "DIST": "zipf", "MIX": "realistic",
            "RATE": "{R_CAP*0.7}", "SPIKE_TENANT": "t00010", "SPIKE_MULT": "20",
            "SPIKE_DURATION": "60s", "RAMP": "60s", "PRE": "180s", "POST": "240s",
            "QUOTA_MODE": "plan" if prof == "P2" else "skip", "MAX_VUS": "2000",
        }, "spike_tenant" if prof == "P2" else "spike_char", reset=True, timeout_s=1200,
            audit_tenant_match=True))
    for prof in ("P2", "P1"):
        m.append(entry(f"E5-STRESS-{prof}", "C", prof, "tenancy", "tenancy_bench.js", {
            "SCENARIO_MODE": "mt_stress", "TENANTS": "100", "DIST": "zipf", "MIX": "realistic",
            "STRESS_START": "{R_CAP*0.5}", "STRESS_STEP": "{R_CAP*0.1}", "STRESS_MAX": "{R_CAP*2.0}",
            "STEP_HOLD": "120s", "QUOTA_BASIS_RPS": "{R_CAP}",
            "QUOTA_MODE": "plan" if prof == "P2" else "skip", "MAX_VUS": "2500",
        }, "stress", reset=True, watchdog=True, timeout_s=3600, audit_tenant_match=True))
        m.append(entry(f"E5-REC-{prof}", "C", prof, "tenancy", "tenancy_bench.js", {
            "SCENARIO_MODE": "mt_steady", "TENANTS": "100", "DIST": "zipf", "MIX": "realistic",
            "RATE": "{R_CAP*0.5}", "RAMP": "10s", "WARMUP": "0s", "MEASURE": "300s",
            "QUOTA_BASIS_RPS": "{R_CAP}", "QUOTA_MODE": "plan" if prof == "P2" else "skip",
            "MAX_VUS": "1500",
        }, "stress_rec", reset=False, timeout_s=900, audit_tenant_match=False))

    # ---- Suite D: E7 churn & onboard, E8 failure recovery ----
    m.append(entry("E7-CHURN", "D", "P2", "tenancy", "tenancy_bench.js", {
        "SCENARIO_MODE": "mt_churn", "TENANTS": "100", "DIST": "uniform", "MIX": "realistic",
        "RATE": "{R_CAP*0.6}", "CHURN_PERIOD": "30", "CHURN_STEP": "10",
        "RAMP": "60s", "WARMUP": "60s", "MEASURE": "1200s",
        "QUOTA_MODE": "plan", "MAX_VUS": "2000",
    }, "churn", reset=True, timeout_s=2400, audit_tenant_match=False,
        extra={"compute_default_quota": "churn"}))
    m.append(entry("E7-ONBOARD", "D", "P2", "tenancy", "tenancy_bench.js", {
        "SCENARIO_MODE": "mt_onboard", "TENANTS": "100", "DIST": "zipf", "MIX": "realistic",
        "RATE": "{R_CAP*0.5}", "ONBOARD_TENANTS": "500", "ONBOARD_RPS": "{R_CAP*0.2}",
        "RAMP": "60s", "ONBOARD_AT": "180s", "ONBOARD_DURATION": "300s", "POST": "180s",
        "QUOTA_MODE": "plan", "MAX_VUS": "2000",
    }, "onboard", reset=True, timeout_s=1800, audit_tenant_match=True,
        extra={"compute_default_quota": "onboard"}))

    fault_specs = [
        ("E8-F1-PGB", "db", "pgb_restart", 0),
        ("E8-F2-PGKILL", "db", "pg_kill", 0),
        ("E8-F3-PGPAUSE", "db", "pg_pause", 20),
        ("E8-F4-DELAY", "backend", "net_delay", 120),
        ("E8-F5-LOSS", "backend", "net_loss", 120),
        ("E8-F6-SMTP", "backend", "smtp_stop", 120),
        ("E8-F7-GOKILL", "backend", "go_kill", 0),
        ("E8-F8-DISK", "db", "disk", 120),
        ("E8-F9-CPU", "backend", "cpu", 120),
        ("E8-F10-GORESTART", "backend", "go_restart", 0),
    ]
    for tid, host, kind, dur in fault_specs:
        meas = 420 + dur  # 120s pre + dur + 300s post
        m.append(entry(tid, "D", "P2F", "tenancy", "tenancy_bench.js", {
            "SCENARIO_MODE": "mt_failure", "TENANTS": "100", "DIST": "zipf", "MIX": "realistic",
            "RATE": "{R_CAP*0.6}", "RAMP": "60s", "WARMUP": "60s", "MEASURE": f"{meas}s",
            "QUOTA_MODE": "plan", "MAX_VUS": "2000",
        }, "failure", reset=True, timeout_s=1500, audit_tenant_match=True,
            faults=[{"host": host, "kind": kind, "start_delay": 255, "duration": dur}]))

    # ---- Suite E: E6 soak ----
    m.append(entry("E6-SOAK", "E", "P3", "tenancy", "tenancy_bench.js", {
        "SCENARIO_MODE": "mt_soak", "TENANTS": "200", "DIST": "zipf", "MIX": "realistic",
        "RATE": "{R_CAP*0.75}", "SOAK_AMP": "0.2", "SOAK_PERIOD": "1800", "SOAK_DURATION": "7200",
        "BURSTY_TENANTS": "t00002,t00003,t00004", "BURST_MULT": "3", "BURST_EVERY": "300",
        "BURST_DURATION": "30", "QUOTA_MODE": "plan",
        "QUOTA_OVERRIDE_MULT": "t00002,t00003,t00004:4", "MAX_VUS": "2500",
    }, "soak", reset=True, timeout_s=9000, audit_tenant_match=False))
    return m

def validate_matrix(matrix):
    ids = set()
    for e in matrix:
        tid = e["id"]
        assert tid not in ids, f"duplicate id {tid}"
        ids.add(tid)
        for k, v in e["env"].items():
            if "{" in str(v):
                m = PLACEHOLDER_RE.match(str(v))
                assert m and m.group(1) in ALLOWED_VARS, f"bad placeholder in {tid}.{k}={v}"
        if e["profile"] in ("P0", "P1") and e["script"] == "tenancy_bench.js":
            assert e["env"].get("QUOTA_MODE") in ("skip", "off"), f"{tid} P0/P1 must skip quotas"
        phases = e["phases"]
        if e["script"] == "tenancy_bench.js" and e["env"].get("SCENARIO_MODE") != "mt_stress":
            assert any(p[3] for p in phases), f"{tid} has no measure phase"
            for i in range(1, len(phases)):
                assert phases[i][1] >= phases[i - 1][2], f"overlapping phases in {tid}: {phases[i-1]} vs {phases[i]}"
            # Verify final phase end matches scenario duration.
            mode, env = e["env"]["SCENARIO_MODE"], e["env"]
            r = parse_secs(env["RAMP"]) if "RAMP" in env else 0
            if mode in ("mt_steady", "mt_failure", "mt_churn"):
                tot = r + parse_secs(env["WARMUP"]) + parse_secs(env["MEASURE"])
            elif mode == "mt_noisy":
                tot = r + parse_secs(env["CONTROL"]) + parse_secs(env["NOISE"]) + parse_secs(env["RECOVERY"])
            elif mode == "mt_spike_agg":
                tot = sum(parse_secs(env[k]) for k in ("WARMUP", "RAMP_UP", "HOLD", "RAMP_DOWN", "RECOVERY"))
            elif mode == "mt_spike_tenant":
                tot = r + parse_secs(env["PRE"]) + parse_secs(env["SPIKE_DURATION"]) + parse_secs(env["POST"])
            elif mode == "mt_soak":
                tot = int(env["SOAK_DURATION"])
            elif mode == "mt_onboard":
                tot = r + parse_secs(env["ONBOARD_AT"]) + parse_secs(env["ONBOARD_DURATION"]) + parse_secs(env["POST"])
            else:
                tot = phases[-1][2]
            assert phases[-1][2] == tot, f"{tid} phase end {phases[-1][2]} != scenario total {tot}"
    print(f"MATRIX_OK count={len(matrix)}")

def resolve_entry(matrix, tid, state, new_id=None, target_url=None, run_id=None):
    base = next((e for e in matrix if e["id"] == tid), None)
    if base is None:
        raise SystemExit(f"Test id not found: {tid}")
    e = copy.deepcopy(base)
    if new_id:
        e["id"] = new_id
    e.pop("template", None)
    for k, v in list(e["env"].items()):
        e["env"][k] = resolve_val(v, state)
    if target_url:
        e["env"]["TARGET_URL"] = target_url
    if run_id:
        e["env"]["RUN_ID"] = run_id
    cdq = e.get("compute_default_quota")
    if cdq == "churn":
        rate = int(e["env"]["RATE"])
        ten = int(e["env"]["TENANTS"])
        dq = max(5, math.ceil(2.0 * rate / ten))
        e["env"]["QUOTA_DEFAULT_RATE"] = str(dq)
        e["env"]["QUOTA_DEFAULT_BURST"] = str(max(20, dq))
        e["env"]["QUOTA_DEFAULT_INFLIGHT"] = "8"
    elif cdq == "onboard":
        orps = int(e["env"]["ONBOARD_RPS"])
        oten = int(e["env"]["ONBOARD_TENANTS"])
        dq = max(5, math.ceil(2.0 * orps / oten))
        e["env"]["QUOTA_DEFAULT_RATE"] = str(dq)
        e["env"]["QUOTA_DEFAULT_BURST"] = str(max(20, dq))
        e["env"]["QUOTA_DEFAULT_INFLIGHT"] = "8"
    if e["script"] in ("tenancy_bench.js", "orders_bench.js") and e["env"].get("SCENARIO_MODE"):
        e["phases"] = compute_phases(e["env"]["SCENARIO_MODE"], e["env"], e.get("faults"))
    if "TENANTS" in e["env"]:
        e["tenant_windows"] = int(e["env"]["TENANTS"]) <= 200
    return e

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.join("benchmarks", "tenancy", "test_matrix.json"))
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--resolve-entry", default="")
    ap.add_argument("--new-id", default="")
    ap.add_argument("--state", default="")
    ap.add_argument("--n-override", type=int, default=0)
    ap.add_argument("--target-url", default="")
    ap.add_argument("--run-id", default="")
    ap.add_argument("--out-dir", default="")
    args = ap.parse_args()

    matrix = build_matrix()
    if args.resolve_entry:
        state = json.load(open(args.state, encoding="utf-8")) if args.state and os.path.exists(args.state) else {}
        if args.n_override > 0:
            state["N"] = args.n_override
        res = resolve_entry(matrix, args.resolve_entry, state, args.new_id or None, args.target_url or None, args.run_id or None)
        os.makedirs(args.out_dir, exist_ok=True)
        with open(os.path.join(args.out_dir, "manifest.json"), "w", encoding="utf-8", newline="\n") as f:
            json.dump(res, f, indent=2)
        with open(os.path.join(args.out_dir, "env"), "w", encoding="utf-8", newline="\n") as f:
            for k, v in res["env"].items():
                f.write(f"{k}={v}\n")
        print(f"RESOLVED {res['id']} phases={len(res['phases'])}")
        return

    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    with open(args.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(matrix, f, indent=2)
    if args.check:
        validate_matrix(matrix)

if __name__ == "__main__":
    main()
