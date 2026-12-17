#!/usr/bin/env python3
import csv
import json
import math
import os
import sys
from urllib.parse import parse_qsl

OUT = sys.argv[1]
B0, RATIO = 0.05, 1.04
LR = math.log(RATIO)
WRITE = {"create", "create_email", "replay", "conflict"}
READ = {"read", "probe"}


def bucket(v):
    return 0 if v <= B0 else int(math.log(v / B0) / LR) + 1


def bval(b):
    return B0 if b == 0 else B0 * (RATIO ** (b - 0.5))


class H:
    __slots__ = ("n", "fail", "sum", "mx", "b", "st")

    def __init__(s):
        s.n = 0
        s.fail = 0
        s.sum = 0.0
        s.mx = 0.0
        s.b = {}
        s.st = {}

    def add(s, v, failed, status):
        s.n += 1
        s.sum += v
        if v > s.mx:
            s.mx = v
        if failed:
            s.fail += 1
        k = bucket(v)
        s.b[k] = s.b.get(k, 0) + 1
        s.st[status] = s.st.get(status, 0) + 1

    def pct(s, p):
        if not s.n:
            return 0.0
        tgt = math.ceil(p * s.n)
        acc = 0
        for k in sorted(s.b):
            acc += s.b[k]
            if acc >= tgt:
                return round(min(bval(k), s.mx), 3)
        return round(s.mx, 3)

    def out(s, dur, hist=False):
        o = {
            "n": s.n,
            "fail": s.fail,
            "rps": round(s.n / dur, 3) if dur > 0 else 0.0,
            "mean": round(s.sum / s.n, 3) if s.n else 0.0,
            "p50": s.pct(0.5),
            "p95": s.pct(0.95),
            "p99": s.pct(0.99),
            "p999": s.pct(0.999),
            "max": round(s.mx, 3),
            "statuses": s.st,
        }
        if hist:
            o["hist"] = s.b
        return o


def load(name, default=None):
    p = os.path.join(OUT, name)
    if not os.path.exists(p):
        return default
    with open(p, encoding="utf-8") as f:
        return json.load(f)


manifest = load("manifest.json", {})
meta = load("meta.json", {})
phases = manifest.get("phases", [])
tenant_windows = manifest.get("tenant_windows", False)
t0 = (meta.get("t0_ms") or 0) / 1000.0


def get(d, k):
    v = d.get(k)
    return v if v is not None else d.setdefault(k, H())


agg, tier, ten, tl, tlt, tw, admin = {}, {}, {}, {}, {}, {}, {}
first, dropped = {}, {}
rows = []  # only used when t0 unknown (orders_bench.js); bounded by test size

rdr = csv.reader(sys.stdin)
hdr = next(rdr)
ix = {h: i for i, h in enumerate(hdr)}
iM, iT, iV = ix["metric_name"], ix["timestamp"], ix["metric_value"]
iS, iE, iSc = ix.get("status"), ix.get("expected_response"), ix.get("scenario")
iX, iTen, iCls, iTier = ix.get("extra_tags"), ix.get("tenant"), ix.get("cls"), ix.get("tier")


def tags(row):
    if iTen is not None:
        return (
            row[iTen] or "_none",
            (row[iCls] if iCls is not None else "") or "create",
            (row[iTier] if iTier is not None else "") or "_none",
        )
    x = dict(parse_qsl(row[iX])) if iX is not None and row[iX] else {}
    return x.get("tenant", "_none"), x.get("cls", "create"), x.get("tier", "_none")


def ts_sec(s):
    x = float(s)
    if x > 1e14:
        return x / 1e6
    if x > 1e11:
        return x / 1e3
    return x


def phase_of(rel):
    for p in phases:
        if p[1] <= rel < p[2]:
            return p[0]
    return None


def consume(rel, row):
    v = float(row[iV])
    status = row[iS] if iS is not None else ""
    failed = iE is not None and row[iE] == "false"
    tenant, cls, tr = tags(row)
    if cls == "admin":
        get(admin, "all").add(v, failed, status)
        return
    grp = "write" if cls in WRITE else ("read" if cls in READ else "other")
    ph = phase_of(rel)
    if ph is not None:
        get(agg, (ph, cls)).add(v, failed, status)
        get(agg, (ph, "_" + grp)).add(v, failed, status)
        get(tier, (ph, tr, cls)).add(v, failed, status)
        get(tier, (ph, tr, "_" + grp)).add(v, failed, status)
        get(ten, (ph, tenant, cls)).add(v, failed, status)
        get(ten, (ph, tenant, "_" + grp)).add(v, failed, status)
    w10 = int(math.floor(rel / 10.0))
    get(tl, (w10, grp)).add(v, failed, status)
    get(tlt, (w10, tr, grp)).add(v, failed, status)
    if tenant_windows and grp == "write":
        get(tw, (int(math.floor(rel / 60.0)), tenant)).add(v, failed, status)
    f = first.get(tenant)
    if f is None:
        first[tenant] = [round(rel, 3), [v]]
    elif len(f[1]) < 10:
        f[1].append(v)


for row in rdr:
    m = row[iM]
    if m == "http_req_duration":
        ts = ts_sec(row[iT])
        if t0 > 0:
            consume(ts - t0, row)
        else:
            rows.append((ts, row))
    elif m == "dropped_iterations":
        ts = ts_sec(row[iT])
        sc = row[iSc] if iSc is not None else ""
        key = (phase_of(ts - t0) if t0 > 0 else None, sc)
        dropped[key] = dropped.get(key, 0) + int(float(row[iV]))

if rows:
    t0 = min(r[0] for r in rows)
    for ts, row in rows:
        consume(ts - t0, row)

pdur = {p[0]: max(1e-9, p[2] - p[1]) for p in phases}


def nest(d, keyfn, durfn, hist=False):
    out = {}
    for k, h in d.items():
        cur = out
        path = keyfn(k)
        for part in path[:-1]:
            cur = cur.setdefault(str(part), {})
        cur[str(path[-1])] = h.out(durfn(k), hist)
    return out


res = {
    "t0": t0,
    "phases_def": phases,
    "aggregate": nest(agg, lambda k: (k[0], k[1]), lambda k: pdur[k[0]]),
    "tiers": nest(tier, lambda k: (k[0], k[1], k[2]), lambda k: pdur[k[0]], hist=True),
    "tenants": nest(ten, lambda k: (k[0], k[1], k[2]), lambda k: pdur[k[0]], hist=True),
    "timeline_10s": nest(tl, lambda k: (k[0], k[1]), lambda k: 10.0),
    "timeline_10s_tier": nest(tlt, lambda k: (k[0], k[1], k[2]), lambda k: 10.0),
    "tenant_windows_60s": nest(tw, lambda k: (k[1], k[0]), lambda k: 60.0),
    "first_requests": {
        t: {"first_rel_s": f[0], "lat_ms": [round(x, 3) for x in f[1]]} for t, f in first.items()
    },
    "dropped": {f"{k[0]}|{k[1]}": v for k, v in dropped.items()},
    "admin": {k: h.out(1.0) for k, h in admin.items()},
}
with open(os.path.join(OUT, "reduced.json"), "w", encoding="utf-8") as out_f:
    json.dump(res, out_f)
print("REDUCED", OUT, "phases", len(phases), "tenants", len({k[1] for k in ten}))
