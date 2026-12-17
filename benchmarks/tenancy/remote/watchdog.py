#!/usr/bin/env python3
import json
import os
import sys
import time
import urllib.request

OUT = sys.argv[1]
env = {}
with open(os.path.join(OUT, "env"), encoding="utf-8") as f:
    for line in f:
        line = line.strip()
        if line and "=" in line and not line.startswith("#"):
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip()

target = env.get("TARGET_URL", "http://127.0.0.1:9001").rstrip("/")
max_vus = int(env.get("MAX_VUS", "2500"))

def get_json(url, timeout=3):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))

def stop_k6():
    body = json.dumps({"data": {"type": "status", "id": "default", "attributes": {"stopped": True}}}).encode()
    req = urllib.request.Request(
        "http://127.0.0.1:6565/v1/status", data=body, method="PATCH",
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=5) as r:
        return r.status

def hist_p99(delta_w, buckets_ms):
    tot = sum(delta_w)
    if tot <= 0:
        return 0.0
    tgt = int((tot * 99 + 99) // 100)
    acc = 0
    for i, c in enumerate(delta_w):
        acc += c
        if acc >= tgt:
            return float(buckets_ms[i]) if i < len(buckets_ms) else 10000.0
    return 10000.0

def k6_metric(name, saved_shape):
    try:
        j = get_json(f"http://127.0.0.1:6565/v1/metrics/{name}", timeout=2)
        if not saved_shape[0]:
            with open(os.path.join(OUT, "k6_api_shape.json"), "w", encoding="utf-8") as f:
                json.dump(j, f, indent=2)
            saved_shape[0] = True
        sample = j.get("data", {}).get("attributes", {}).get("sample", {})
        if "count" in sample:
            return float(sample["count"])
        if "value" in sample:
            return float(sample["value"])
        return 0.0
    except Exception:
        return None

prev_tot, prev_dropped = None, None
bad_streak = 0
history = []
saved_shape = [False]
polls_path = os.path.join(OUT, "watchdog_polls.jsonl")

while True:
    time.sleep(10)
    ts = time.time()
    try:
        st = get_json(f"{target}/admin/tenant-stats?totals_only=1", timeout=3)
    except Exception as e:
        rec = {"ts": ts, "error": str(e), "bad": True, "reason": "stats_unreachable"}
        with open(polls_path, "a", encoding="utf-8") as pf:
            pf.write(json.dumps(rec) + "\n")
        history.append(rec)
        bad_streak += 1
        if bad_streak >= 3:
            try:
                stop_k6()
            except Exception:
                pass
            json.dump({"stopped_at": ts, "reason": "stats_unreachable", "last_polls": history[-5:]},
                      open(os.path.join(OUT, "watchdog.json"), "w"), indent=2)
            sys.exit(0)
        continue

    tot = st.get("totals", {})
    buckets = st.get("buckets_ms", [])
    dropped = k6_metric("dropped_iterations", saved_shape)
    vus = k6_metric("vus", saved_shape)

    reasons = []
    d_req = d_5xx = d_drop = 0
    p99 = 0.0
    if prev_tot is not None:
        d_req = max(0, int(tot.get("req", 0)) - int(prev_tot.get("req", 0)))
        d_5xx = max(0, int(tot.get("s5xx", 0)) - int(prev_tot.get("s5xx", 0)))
        w_cur, w_prev = tot.get("w", []), prev_tot.get("w", [])
        dw = [max(0, w_cur[i] - w_prev[i]) for i in range(min(len(w_cur), len(w_prev)))]
        p99 = hist_p99(dw, buckets)
        if d_req > 0 and (d_5xx / d_req) > 0.05:
            reasons.append(f"5xx_rate={d_5xx/d_req:.3f}")
        if p99 > 2000.0:
            reasons.append(f"p99_ms={p99:.1f}")
        if dropped is not None and prev_dropped is not None:
            d_drop = max(0.0, dropped - prev_dropped)
            if (d_req + d_drop) > 0 and d_drop > 0.05 * (d_req + d_drop):
                reasons.append(f"dropped={d_drop:.0f}")
        if vus is not None and vus >= 0.95 * max_vus:
            reasons.append(f"vus={vus:.0f}/{max_vus}")

    prev_tot = tot
    if dropped is not None:
        prev_dropped = dropped

    bad = len(reasons) > 0
    bad_streak = bad_streak + 1 if bad else 0
    rec = {"ts": ts, "d_req": d_req, "d_5xx": d_5xx, "p99_ms": p99, "d_drop": d_drop,
           "vus": vus, "bad": bad, "streak": bad_streak, "reasons": reasons}
    with open(polls_path, "a", encoding="utf-8") as pf:
        pf.write(json.dumps(rec) + "\n")
    history.append(rec)
    if len(history) > 20:
        history = history[-20:]
    if bad_streak >= 3:
        try:
            stop_k6()
        except Exception:
            pass
        json.dump({"stopped_at": ts, "reason": ",".join(reasons), "last_polls": history[-5:]},
                  open(os.path.join(OUT, "watchdog.json"), "w"), indent=2)
        sys.exit(0)
