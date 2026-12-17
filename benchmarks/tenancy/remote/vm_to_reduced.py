#!/usr/bin/env python3
"""Export VictoriaMetrics time series for a test window into Argus Forge reduced.json and *_metrics.jsonl."""
import argparse
import bisect
import collections
import functools
import json
import math
import re
import urllib.parse
import urllib.request
from collections.abc import Iterable
from pathlib import Path
from typing import Any

B0 = 0.05
RATIO = 1.04
MAX_MS = 120000.0
LN_RATIO = math.log(RATIO)
N_BINS = int(math.ceil(math.log(MAX_MS / B0) / LN_RATIO)) + 1

DISK_DEV_RE = re.compile(r"^(nvme\d+n\d+|xvd[a-z]+|vd[a-z]+|sd[a-z]+)$")


def bin_index_for_ms(ms: float) -> int:
    if ms <= B0:
        return 0
    idx = int(math.floor(math.log(ms / B0) / LN_RATIO))
    return min(max(0, idx), N_BINS - 1)


def bin_bounds_ms(idx: int) -> tuple[float, float]:
    return B0 * (RATIO ** idx), B0 * (RATIO ** (idx + 1))


def bin_midpoint_ms(idx: int) -> float:
    return B0 * (RATIO ** (idx + 0.5))


def parse_vmrange(vr: str) -> tuple[float, float]:
    parts = vr.split("...")
    if len(parts) != 2:
        return 0.0, 0.0
    try:
        lo = float(parts[0])
        hi = float(parts[1])
    except ValueError:
        return 0.0, 0.0
    if not math.isfinite(hi):
        hi = MAX_MS
    if hi <= 0.0:
        return 0.0, B0 * 0.5
    if not math.isfinite(lo) or lo <= 0.0:
        lo = B0 * 0.5
    if hi < lo:
        hi = lo
    return lo, hi


@functools.lru_cache(maxsize=16384)
def vmrange_weights(vr: str) -> tuple[tuple[int, float], ...]:
    """Project an OTel vmrange [lo, hi] onto canonical log bins (B0=0.05, RATIO=1.04)."""
    lo, hi = parse_vmrange(vr)
    if hi <= lo:
        return ((0, 1.0),)
    if hi <= B0:
        return ((0, 1.0),)
    i_start = bin_index_for_ms(max(lo, B0))
    i_end = bin_index_for_ms(min(hi, MAX_MS))
    if i_start >= i_end:
        return ((i_start, 1.0),)

    lo_clamped = max(lo, B0 * 0.5)
    total_log = math.log(hi / lo_clamped)
    if total_log <= 0.0:
        return ((i_start, 1.0),)

    weights: list[tuple[int, float]] = []
    acc = 0.0
    for idx in range(i_start, i_end + 1):
        b_lo, b_hi = bin_bounds_ms(idx)
        ov_lo = max(lo_clamped, b_lo if idx > 0 else lo_clamped)
        ov_hi = min(hi, b_hi if idx < N_BINS - 1 else hi)
        if ov_hi > ov_lo:
            w = math.log(ov_hi / ov_lo) / total_log
            if w > 1e-9:
                weights.append((idx, w))
                acc += w
    if not weights or acc <= 0.0:
        return ((i_start, 1.0),)
    if abs(acc - 1.0) > 1e-6:
        weights = [(idx, w / acc) for idx, w in weights]
    return tuple(weights)


def fetch_vm_export(vm_url: str, match_expr: str, start_s: float, end_s: float) -> list[dict[str, Any]]:
    params = urllib.parse.urlencode({
        "match[]": match_expr,
        "start": f"{start_s:.3f}",
        "end": f"{end_s:.3f}",
    })
    url = f"{vm_url.rstrip('/')}/api/v1/export?{params}"
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    rows: list[dict[str, Any]] = []
    with urllib.request.urlopen(req, timeout=120) as resp:
        for raw in resp:
            line = raw.decode("utf-8", errors="replace").strip()
            if line:
                rows.append(json.loads(line))
    return rows


def load_export_file(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            s = line.strip()
            if s:
                rows.append(json.loads(s))
    return rows


def _parse_pts(row: dict[str, Any]) -> list[tuple[int, float]]:
    pts: list[tuple[int, float]] = []
    for ts_ms, val in zip(row.get("timestamps") or [], row.get("values") or [], strict=False):
        if val is None:
            continue
        try:
            vf = float(val)
        except (TypeError, ValueError):
            continue
        if math.isfinite(vf):
            pts.append((int(ts_ms), vf))
    pts.sort(key=lambda p: p[0])
    return pts


def _val_at_or_before(pts: list[tuple[int, float]], ts_ms: int) -> float:
    if not pts:
        return 0.0
    idx = bisect.bisect_right(pts, (ts_ms, float("inf"))) - 1
    if idx < 0:
        return 0.0
    return pts[idx][1]


def summarize_hist(bins: dict[int, float], fail: float, statuses: dict[str, int], duration_s: float, sum_ms: float | None = None) -> dict[str, Any]:
    total = sum(bins.values())
    if total <= 0.0:
        return {
            "n": 0, "fail": int(round(fail)), "rps": 0.0, "mean": 0.0,
            "p50": 0.0, "p95": 0.0, "p99": 0.0, "p999": 0.0, "max": 0.0,
            "statuses": statuses, "hist": {},
        }

    ordered = sorted((i, c) for i, c in bins.items() if c > 0.0)
    est_sum = sum(bin_midpoint_ms(i) * c for i, c in ordered)
    mean_ms = (sum_ms / total) if (sum_ms is not None and sum_ms > 0.0) else (est_sum / total)

    def pct(q: float) -> float:
        target = total * q
        cum = 0.0
        for idx, cnt in ordered:
            nxt = cum + cnt
            if nxt >= target:
                frac = (target - cum) / cnt if cnt > 0 else 0.0
                b_lo, b_hi = bin_bounds_ms(idx)
                return b_lo + frac * (b_hi - b_lo)
            cum = nxt
        return bin_bounds_ms(ordered[-1][0])[1]

    max_ms = bin_bounds_ms(ordered[-1][0])[1]
    hist_out = {str(i): round(c, 4) if abs(c - round(c)) > 1e-4 else int(round(c)) for i, c in ordered}
    n_int = int(round(total))
    dur = max(0.001, duration_s)
    return {
        "n": n_int,
        "fail": int(round(fail)),
        "rps": round(n_int / dur, 2),
        "mean": round(mean_ms, 3),
        "p50": round(pct(0.50), 3),
        "p95": round(pct(0.95), 3),
        "p99": round(pct(0.99), 3),
        "p999": round(pct(0.999), 3),
        "max": round(max_ms, 3),
        "statuses": {k: int(round(v)) for k, v in statuses.items() if v > 0},
        "hist": hist_out,
    }


def _add_bins(dst: dict[int, float], src: dict[int, float], sign: float = 1.0) -> None:
    for k, v in src.items():
        nv = dst.get(k, 0.0) + sign * v
        if nv <= 1e-9:
            dst.pop(k, None)
        else:
            dst[k] = nv


def build_reduced(
    manifest: dict[str, Any],
    meta: dict[str, Any],
    start_epoch: float | None,
    bucket_rows: list[dict[str, Any]],
    sum_rows: list[dict[str, Any]],
    dropped_rows: list[dict[str, Any]],
) -> dict[str, Any]:
    phases_def = manifest.get("phases") or []
    tid = str(manifest.get("id") or meta.get("run_id") or "")

    # Filter to run_id when present
    def match_run(m: dict[str, str]) -> bool:
        rid = m.get("run_id", "")
        return not tid or not rid or rid == tid

    # Index sum series by signature
    SigKey = tuple[str, str, str, str, str, str]  # tenant, tier, cls, method, status, expected_response
    sum_series: dict[SigKey, list[tuple[int, float]]] = {}
    all_ts_ms: list[int] = []
    for row in sum_rows:
        m = row.get("metric") or {}
        if not match_run(m):
            continue
        cls = m.get("cls", "")
        if cls in ("admin", "") and m.get("tenant") == "_admin" and not cls:
            cls = "admin"
        sig: SigKey = (
            m.get("tenant", "_unknown"),
            m.get("tier", "unknown"),
            cls or "unknown",
            m.get("method", "POST"),
            m.get("status", "200"),
            m.get("expected_response", "true"),
        )
        pts = _parse_pts(row)
        if sig in sum_series:
            # Merge duplicate sums if labeldrop collided harmlessly
            merged: dict[int, float] = dict(sum_series[sig])
            for ts_ms, val in pts:
                merged[ts_ms] = merged.get(ts_ms, 0.0) + val
            sum_series[sig] = sorted(merged.items())
        else:
            sum_series[sig] = pts

    # Group bucket series into per-signature timestamp snapshots of canonical bins
    snap_raw: dict[SigKey, dict[int, dict[int, float]]] = collections.defaultdict(lambda: collections.defaultdict(dict))
    for row in bucket_rows:
        m = row.get("metric") or {}
        if not match_run(m):
            continue
        vr = m.get("vmrange", "")
        if not vr:
            continue
        cls = m.get("cls", "") or ("admin" if m.get("tenant") == "_admin" else "unknown")
        sig: SigKey = (
            m.get("tenant", "_unknown"),
            m.get("tier", "unknown"),
            cls,
            m.get("method", "POST"),
            m.get("status", "200"),
            m.get("expected_response", "true"),
        )
        weights = vmrange_weights(vr)
        for t_i, v_f in _parse_pts(row):
            all_ts_ms.append(t_i)
            bmap = snap_raw[sig][t_i]
            if v_f > 0.0:
                for b_idx, w in weights:
                    bmap[b_idx] = bmap.get(b_idx, 0.0) + v_f * w

    snapshots: dict[SigKey, list[tuple[int, dict[int, float]]]] = {
        sig: sorted(ts_map.items()) for sig, ts_map in snap_raw.items()
    }

    if meta.get("t0_ms"):
        t0 = float(meta["t0_ms"]) / 1000.0
    elif start_epoch:
        t0 = float(start_epoch)
    elif all_ts_ms:
        t0 = min(all_ts_ms) / 1000.0
    else:
        t0 = 0.0
    t0_ms = int(round(t0 * 1000.0))

    # Dropped iterations snapshots
    dropped_snaps: list[tuple[int, float]] = []
    if dropped_rows:
        per_ts: dict[int, float] = {}
        for row in dropped_rows:
            m = row.get("metric") or {}
            if not match_run(m):
                continue
            for t_i, v_f in _parse_pts(row):
                per_ts[t_i] = per_ts.get(t_i, 0.0) + v_f
        dropped_snaps = sorted(per_ts.items())

    def collect_window(start_ms: int, end_ms: int, include_tail: bool = False) -> list[tuple[SigKey, dict[int, float], float, float]]:
        eff_end = end_ms + (30000 if include_tail else 0)
        out: list[tuple[SigKey, dict[int, float], float, float]] = []
        for sig, pts in snapshots.items():
            if not pts:
                continue
            ts_list = [p[0] for p in pts]
            end_i = bisect.bisect_right(ts_list, eff_end) - 1
            if end_i < 0:
                continue
            end_ts, end_bins = pts[end_i]
            if end_ts <= start_ms:
                continue
            start_i = bisect.bisect_right(ts_list, start_ms) - 1
            start_bins = pts[start_i][1] if start_i >= 0 else {}
            exact_cnt = max(0.0, sum(end_bins.values()) - sum(start_bins.values()))
            if exact_cnt <= 1e-6:
                continue
            diff: dict[int, float] = {}
            for k, v in end_bins.items():
                dv = v - start_bins.get(k, 0.0)
                if dv > 1e-6:
                    diff[k] = dv
            d_sum_bins = sum(diff.values())
            if d_sum_bins <= 1e-6:
                continue
            if abs(d_sum_bins - exact_cnt) > 1e-6:
                scale_f = exact_cnt / d_sum_bins
                diff = {k: v * scale_f for k, v in diff.items()}
            s_pts = sum_series.get(sig, [])
            d_sum = max(0.0, _val_at_or_before(s_pts, end_ts) - (_val_at_or_before(s_pts, pts[start_i][0]) if start_i >= 0 else 0.0))
            cnt = exact_cnt
            fail = cnt if sig[5] != "true" else 0.0
            out.append((sig, diff, fail, d_sum))
        return out

    def summarize_group(items: list[tuple[SigKey, dict[int, float], float, float]], key_fn, dur_s: float) -> dict[Any, dict[str, dict[str, Any]]]:
        # Accumulate per (outer_key, cls_group) -> [bins, fail, sum_ms, statuses]
        acc: dict[tuple[Any, str], list[Any]] = {}

        def add(outer: Any, grp: str, bins: dict[int, float], fail: float, d_sum: float, status: str) -> None:
            k = (outer, grp)
            slot = acc.get(k)
            if slot is None:
                slot = [{}, 0.0, 0.0, collections.Counter()]
                acc[k] = slot
            _add_bins(slot[0], bins, 1.0)
            slot[1] += fail
            slot[2] += d_sum
            slot[3][status] += sum(bins.values())

        for sig, diff, fail, d_sum in items:
            tenant, tier, cls, method, status, _ = sig
            if cls == "admin" or tenant == "_admin":
                continue
            outer = key_fn(sig)
            add(outer, cls, diff, fail, d_sum, status)
            if method == "POST" and cls not in ("replay", "conflict", "admin"):
                add(outer, "_write", diff, fail, d_sum, status)
            elif cls == "read":
                add(outer, "_read", diff, fail, d_sum, status)

        res: dict[Any, dict[str, dict[str, Any]]] = collections.defaultdict(dict)
        for (outer, grp), (bins, fail, d_sum, statuses) in acc.items():
            res[outer][grp] = summarize_hist(bins, fail, dict(statuses), dur_s, sum_ms=d_sum)
        return dict(res)

    max_phase_end = max((p[2] for p in phases_def), default=0)
    aggregate: dict[str, Any] = {}
    tiers: dict[str, Any] = {}
    tenants: dict[str, Any] = {}
    admin: dict[str, Any] = {}
    dropped: dict[str, int] = {}

    for pname, ps, pe, _ in phases_def:
        w_start = t0_ms + int(round(ps * 1000))
        w_end = t0_ms + int(round(pe * 1000))
        dur_s = max(0.001, float(pe - ps))
        is_tail = (pe == max_phase_end)
        items = collect_window(w_start, w_end, include_tail=is_tail)

        agg_map = summarize_group(items, lambda _s: "_", dur_s).get("_", {})
        aggregate[pname] = agg_map
        tiers[pname] = summarize_group(items, lambda s: s[1], dur_s)
        tenants[pname] = summarize_group(items, lambda s: s[0], dur_s)

        adm_items = [it for it in items if it[0][2] == "admin" or it[0][0] == "_admin"]
        if adm_items:
            adm_acc = summarize_group(
                [((s[0], s[1], "req", s[3], s[4], s[5]), d, f, ds) for s, d, f, ds in adm_items],
                lambda _s: "_", dur_s,
            )
            admin[pname] = adm_acc.get("_", {})
        else:
            admin[pname] = {}

        d_end = _val_at_or_before(dropped_snaps, w_end + (30000 if is_tail else 0))
        d_start = _val_at_or_before(dropped_snaps, w_start)
        dropped[pname] = int(round(max(0.0, d_end - d_start)))

    # Timelines (10s and 60s tenant windows)
    timeline_10s: dict[str, Any] = {}
    timeline_10s_tier: dict[str, Any] = {}
    tenant_windows_60s: dict[str, Any] = {}
    if max_phase_end > 0:
        b10 = 0
        while b10 < max_phase_end:
            be = min(max_phase_end, b10 + 10)
            items = collect_window(t0_ms + b10 * 1000, t0_ms + be * 1000, include_tail=(be == max_phase_end))
            agg10 = summarize_group(items, lambda _s: "_", float(be - b10)).get("_", {})
            if agg10:
                timeline_10s[str(b10)] = agg10
            t10 = summarize_group(items, lambda s: s[1], float(be - b10))
            if t10:
                timeline_10s_tier[str(b10)] = t10
            b10 += 10

        if manifest.get("tenant_windows", True):
            tw_raw: dict[str, dict[str, Any]] = collections.defaultdict(dict)
            b60 = 0
            while b60 < max_phase_end:
                be = min(max_phase_end, b60 + 60)
                items = collect_window(t0_ms + b60 * 1000, t0_ms + be * 1000, include_tail=(be == max_phase_end))
                per_t = summarize_group(items, lambda s: s[0], float(be - b60))
                for t_id, stats_map in per_t.items():
                    tw_raw[t_id][str(b60)] = stats_map
                b60 += 60
            tenant_windows_60s = dict(tw_raw)

    # First requests per tenant (up to 10 sample latencies from earliest snapshot)
    first_requests: dict[str, dict[str, Any]] = {}
    tenant_first_ts: dict[str, tuple[int, dict[int, float]]] = {}
    for sig, pts in snapshots.items():
        tenant, _, cls, method, _, _ = sig
        if cls in ("admin", "replay", "conflict") or tenant == "_admin" or method != "POST":
            continue
        for ts_ms, bins in pts:
            if sum(bins.values()) > 0.0:
                cur = tenant_first_ts.get(tenant)
                if cur is None or ts_ms < cur[0]:
                    tenant_first_ts[tenant] = (ts_ms, dict(bins))
                elif ts_ms == cur[0]:
                    _add_bins(cur[1], bins, 1.0)
                break
    for tenant, (ts_ms, bins) in sorted(tenant_first_ts.items()):
        samples: list[float] = []
        for idx in sorted(bins.keys()):
            rep = max(1, int(round(bins[idx])))
            mid = round(bin_midpoint_ms(idx), 3)
            for _ in range(min(rep, 10 - len(samples))):
                samples.append(mid)
            if len(samples) >= 10:
                break
        first_requests[tenant] = {
            "first_rel_s": round((ts_ms / 1000.0) - t0, 3),
            "lat_ms": samples,
        }

    return {
        "t0": round(t0, 6),
        "phases_def": phases_def,
        "aggregate": aggregate,
        "tiers": tiers,
        "tenants": tenants,
        "admin": admin,
        "dropped": dropped,
        "timeline_10s": timeline_10s,
        "timeline_10s_tier": timeline_10s_tier,
        "tenant_windows_60s": tenant_windows_60s,
        "first_requests": first_requests,
    }


def _series_points_by_ts(rows: list[dict[str, Any]], metric_filter=None) -> list[tuple[dict[str, str], list[tuple[int, float]]]]:
    out = []
    for row in rows:
        m = row.get("metric") or {}
        if metric_filter and not metric_filter(m):
            continue
        pts = _parse_pts(row)
        out.append((m, pts))
    return out


def _align_5s_grid(rows_list: Iterable[list[dict[str, Any]]]) -> list[int]:
    buckets: set[int] = set()
    for rows in rows_list:
        for row in rows:
            for ts_ms in row.get("timestamps") or []:
                buckets.add(int(round(int(ts_ms) / 5000.0) * 5000))
    return sorted(buckets)


def build_sampler_jsonl(
    node_rows: list[dict[str, Any]],
    be_rows: list[dict[str, Any]],
    pg_rows: list[dict[str, Any]],
    pgb_rows: list[dict[str, Any]],
    k6_vus_rows: list[dict[str, Any]],
    tid: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    grid = _align_5s_grid((node_rows, be_rows, pg_rows, pgb_rows))
    if not grid:
        return [], [], []

    # Pre-index node CPU & Mem & Disk by role
    cpu_series: dict[tuple[str, str], list[tuple[int, float]]] = collections.defaultdict(list)
    mem_total: dict[str, list[tuple[int, float]]] = collections.defaultdict(list)
    mem_avail: dict[str, list[tuple[int, float]]] = collections.defaultdict(list)
    disk_series: dict[tuple[str, str, str], list[tuple[int, float]]] = collections.defaultdict(list)

    for row in node_rows:
        m = row.get("metric") or {}
        name = m.get("__name__", "")
        role = m.get("role", "")
        pts = _parse_pts(row)
        if not role or not pts:
            continue
        if name == "node_cpu_seconds_total":
            mode = m.get("mode", "")
            # sum across CPUs per mode
            cur = dict(cpu_series[(role, mode)])
            for t, v in pts:
                cur[t] = cur.get(t, 0.0) + v
            cpu_series[(role, mode)] = sorted(cur.items())
        elif name == "node_memory_MemTotal_bytes":
            mem_total[role] = pts
        elif name == "node_memory_MemAvailable_bytes":
            mem_avail[role] = pts
        elif name.startswith("node_disk_"):
            dev = m.get("device", "")
            if DISK_DEV_RE.match(dev):
                disk_series[(role, dev, name)] = pts

    def cpu_pcts(role: str) -> dict[int, tuple[float, float]]:
        modes = [mode for (r, mode) in cpu_series.keys() if r == role]
        if not modes:
            return {ts: (100.0, 0.0) for ts in grid}
        per_ts_raw: dict[int, tuple[float, float, float]] = {}
        for ts in grid:
            tot = sum(_val_at_or_before(cpu_series[(role, md)], ts + 2500) for md in modes)
            idle = _val_at_or_before(cpu_series[(role, "idle")], ts + 2500) if (role, "idle") in cpu_series else 0.0
            iow = _val_at_or_before(cpu_series[(role, "iowait")], ts + 2500) if (role, "iowait") in cpu_series else 0.0
            per_ts_raw[ts] = (tot, idle, iow)
        out: dict[int, tuple[float, float]] = {}
        for i, ts in enumerate(grid):
            if i == 0:
                continue
            p_tot, p_idle, p_iow = per_ts_raw[grid[i - 1]]
            c_tot, c_idle, c_iow = per_ts_raw[ts]
            dt = c_tot - p_tot
            if dt > 1e-6:
                out[ts] = (
                    round(max(0.0, min(100.0, 100.0 * (c_idle - p_idle) / dt)), 2),
                    round(max(0.0, min(100.0, 100.0 * (c_iow - p_iow) / dt)), 2),
                )
            else:
                out[ts] = out.get(grid[i - 1], (100.0, 0.0))
        if len(grid) >= 2 and grid[0] not in out:
            out[grid[0]] = out[grid[1]]
        elif grid:
            out.setdefault(grid[0], (100.0, 0.0))
        return out

    be_cpu = cpu_pcts("backend")
    db_cpu = cpu_pcts("db")
    lg_cpu = cpu_pcts("loadgen")

    # Index backend metrics
    be_map: dict[str, list[tuple[int, float]]] = {}
    gov_throttled: list[tuple[int, float]] = []
    for row in be_rows:
        m = row.get("metric") or {}
        name = m.get("__name__", "")
        pts = _parse_pts(row)
        if name in ("argus_governor_rejected_rate_total", "argus_governor_rejected_inflight_total"):
            gov_throttled.extend(pts)
        elif name:
            be_map[name] = pts

    # Index PG metrics
    pg_simple: dict[str, list[tuple[int, float]]] = {}
    pg_act_series: dict[str, list[tuple[int, float]]] = {}
    pg_outbox_series: dict[str, list[tuple[int, float]]] = {}
    pg_outbox_age: dict[str, list[tuple[int, float]]] = {}
    pg_tenant_pending: dict[str, list[tuple[int, float]]] = {}
    pg_tenant_age: dict[str, list[tuple[int, float]]] = {}
    for row in pg_rows:
        m = row.get("metric") or {}
        name = m.get("__name__", "")
        pts = _parse_pts(row)
        if name == "pg_stat_activity_count" and m.get("datname", "argus_forge") in ("argus_forge", ""):
            st = m.get("state") or "unknown"
            cur = dict(pg_act_series.get(st, []))
            for t, v in pts:
                cur[t] = cur.get(t, 0.0) + v
            pg_act_series[st] = sorted(cur.items())
        elif name == "pg_stat_database_deadlocks" and m.get("datname", "argus_forge") in ("argus_forge", ""):
            pg_simple[name] = pts
        elif name == "argus_pg_wal_bytes":
            pg_simple[name] = pts
        elif name == "argus_outbox_count":
            pg_outbox_series[m.get("status", "PENDING")] = pts
        elif name == "argus_outbox_oldest_age_seconds":
            pg_outbox_age[m.get("status", "PENDING")] = pts
        elif name == "argus_outbox_tenant_pending":
            pg_tenant_pending[m.get("tenant", "")] = pts
        elif name == "argus_outbox_tenant_oldest_age_seconds":
            pg_tenant_age[m.get("tenant", "")] = pts

    # Index PgBouncer metrics by (database, user, metric_name)
    pgb_pools_series: dict[tuple[str, str, str], list[tuple[int, float]]] = {}
    for row in pgb_rows:
        m = row.get("metric") or {}
        name = m.get("__name__", "")
        if not name.startswith("pgbouncer_pools_"):
            continue
        db_n = m.get("database", "argus_forge")
        usr = m.get("user", "argus")
        pts = _parse_pts(row)
        pgb_pools_series[(db_n, usr, name)] = pts

    # Index k6 VUs (combine across rows/scenarios cleanly)
    vus_by_ts: dict[int, float] = {}
    for row in k6_vus_rows:
        m = row.get("metric") or {}
        rid = m.get("run_id", "")
        if tid and rid and rid != tid:
            continue
        for t_i, v_f in _parse_pts(row):
            if t_i not in vus_by_ts or v_f > vus_by_ts[t_i]:
                vus_by_ts[t_i] = v_f
    k6_vus_pts: list[tuple[int, float]] = sorted(vus_by_ts.items())

    be_out: list[dict[str, Any]] = []
    db_out: list[dict[str, Any]] = []
    lg_out: list[dict[str, Any]] = []
    db_devs = sorted({dev for (r, dev, _) in disk_series.keys() if r == "db"})
    prev_start_ts = None

    for i, ts_ms in enumerate(grid):
        ts_s = round(ts_ms / 1000.0, 3)
        q_ms = ts_ms + 2500

        # Backend record: process start_time changes only on process restart
        st_now = _val_at_or_before(be_map.get("argus_go_start_time_seconds", []), q_ms) if "argus_go_start_time_seconds" in be_map else None
        restarted = (prev_start_ts is not None and st_now is not None and abs(st_now - prev_start_ts) > 1.0)
        if st_now is not None:
            prev_start_ts = st_now
        acq_ns = int(round(_val_at_or_before(be_map.get("argus_db_pool_acquire_duration_seconds_total", []), q_ms) * 1e9))
        be_rec: dict[str, Any] = {
            "ts": ts_s,
            "host": "backend",
            "cpu": {"id": be_cpu[ts_ms][0]},
            "mem": {
                "total": int(round(_val_at_or_before(mem_total["backend"], q_ms) / 1024.0)),
                "avail": int(round(_val_at_or_before(mem_avail["backend"], q_ms) / 1024.0)),
            },
            "go": {
                "rss_kb": int(round(_val_at_or_before(be_map.get("argus_go_process_resident_memory_bytes", []), q_ms) / 1024.0)),
                "fds": int(round(_val_at_or_before(be_map.get("argus_go_process_open_fds", []), q_ms))),
            },
            "runtime": {
                "goroutines": int(round(_val_at_or_before(be_map.get("argus_go_goroutines", []), q_ms))),
                "pool": {
                    "acquire_count": int(round(_val_at_or_before(be_map.get("argus_db_pool_acquire_total", []), q_ms))),
                    "acquire_duration_ns": acq_ns,
                    "empty_acquire": int(round(_val_at_or_before(be_map.get("argus_db_pool_empty_acquire_total", []), q_ms))),
                },
            },
            "mailpit": {
                "accepted": int(round(_val_at_or_before(be_map.get("argus_mailpit_messages_accepted_total", []), q_ms))),
                "uptime": int(round(_val_at_or_before(be_map.get("argus_mailpit_uptime_seconds", []), q_ms))),
            },
            "containers": ["/argus-go 1 false true false"] if restarted else [],
        }
        be_out.append(be_rec)

        # DB disk I/O deltas
        io_list: list[dict[str, Any]] = []
        if i > 0:
            p_q = grid[i - 1] + 2500
            dt_s = max(0.001, (ts_ms - grid[i - 1]) / 1000.0)
            for dev in db_devs:
                dr = max(0.0, _val_at_or_before(disk_series.get(("db", dev, "node_disk_reads_completed_total"), []), q_ms)
                         - _val_at_or_before(disk_series.get(("db", dev, "node_disk_reads_completed_total"), []), p_q))
                dw = max(0.0, _val_at_or_before(disk_series.get(("db", dev, "node_disk_writes_completed_total"), []), q_ms)
                         - _val_at_or_before(disk_series.get(("db", dev, "node_disk_writes_completed_total"), []), p_q))
                drb = max(0.0, _val_at_or_before(disk_series.get(("db", dev, "node_disk_read_bytes_total"), []), q_ms)
                          - _val_at_or_before(disk_series.get(("db", dev, "node_disk_read_bytes_total"), []), p_q))
                dwb = max(0.0, _val_at_or_before(disk_series.get(("db", dev, "node_disk_written_bytes_total"), []), q_ms)
                          - _val_at_or_before(disk_series.get(("db", dev, "node_disk_written_bytes_total"), []), p_q))
                dio = max(0.0, _val_at_or_before(disk_series.get(("db", dev, "node_disk_io_time_seconds_total"), []), q_ms)
                          - _val_at_or_before(disk_series.get(("db", dev, "node_disk_io_time_seconds_total"), []), p_q))
                dwt = max(0.0, _val_at_or_before(disk_series.get(("db", dev, "node_disk_write_time_seconds_total"), []), q_ms)
                          - _val_at_or_before(disk_series.get(("db", dev, "node_disk_write_time_seconds_total"), []), p_q))
                io_list.append({
                    "dev": dev,
                    "r/s": round(dr / dt_s, 2),
                    "w/s": round(dw / dt_s, 2),
                    "rkB/s": round(drb / 1024.0 / dt_s, 2),
                    "wkB/s": round(dwb / 1024.0 / dt_s, 2),
                    "util": round(min(100.0, 100.0 * dio / dt_s), 2),
                    "w_await": round(1000.0 * dwt / dw, 3) if dw > 0 else 0.0,
                })

        ob_tenants: dict[str, dict[str, Any]] = {}
        for t_id, pts in pg_tenant_pending.items():
            if not t_id:
                continue
            n_pend = int(round(_val_at_or_before(pts, q_ms)))
            age_s = round(_val_at_or_before(pg_tenant_age.get(t_id, []), q_ms), 2)
            if n_pend > 0 or age_s > 0:
                ob_tenants[t_id] = {"n": n_pend, "age_s": age_s}

        pgb_lines = ["database|user|cl_active|cl_waiting|sv_active|sv_idle|maxwait"]
        db_user_pairs = sorted({(d, u) for (d, u, _) in pgb_pools_series.keys() if d != "pgbouncer"})
        for db_n, usr in db_user_pairs:
            ca = int(round(_val_at_or_before(pgb_pools_series.get((db_n, usr, "pgbouncer_pools_client_active_connections"), []), q_ms)))
            cw = int(round(_val_at_or_before(pgb_pools_series.get((db_n, usr, "pgbouncer_pools_client_waiting_connections"), []), q_ms)))
            sa = int(round(_val_at_or_before(pgb_pools_series.get((db_n, usr, "pgbouncer_pools_server_active_connections"), []), q_ms)))
            si = int(round(_val_at_or_before(pgb_pools_series.get((db_n, usr, "pgbouncer_pools_server_idle_connections"), []), q_ms)))
            mw = round(_val_at_or_before(pgb_pools_series.get((db_n, usr, "pgbouncer_pools_client_maxwait_seconds"), []), q_ms), 3)
            pgb_lines.append(f"{db_n}|{usr}|{ca}|{cw}|{sa}|{si}|{mw}")

        db_rec: dict[str, Any] = {
            "ts": ts_s,
            "host": "db",
            "cpu": {"id": db_cpu[ts_ms][0], "wa": db_cpu[ts_ms][1]},
            "mem": {
                "total": int(round(_val_at_or_before(mem_total["db"], q_ms) / 1024.0)),
                "avail": int(round(_val_at_or_before(mem_avail["db"], q_ms) / 1024.0)),
            },
            "io": io_list,
            "pg": {
                "act": {st: int(round(_val_at_or_before(pts, q_ms))) for st, pts in pg_act_series.items()},
                "db": {"deadlocks": int(round(_val_at_or_before(pg_simple.get("pg_stat_database_deadlocks", []), q_ms)))},
                "wal": {"wal_bytes": int(round(_val_at_or_before(pg_simple.get("argus_pg_wal_bytes", []), q_ms)))},
                "outbox": {
                    "PENDING": int(round(_val_at_or_before(pg_outbox_series.get("PENDING", []), q_ms))),
                    "PROCESSING": int(round(_val_at_or_before(pg_outbox_series.get("PROCESSING", []), q_ms))),
                    "oldest_age_s": round(_val_at_or_before(pg_outbox_age.get("PENDING", []), q_ms), 2),
                },
                "outbox_tenants": ob_tenants,
            },
            "pgb_pools": pgb_lines,
            "docker": [],
            "containers": [],
        }
        db_out.append(db_rec)

        # LoadGen record
        vus_now = int(round(_val_at_or_before(k6_vus_pts, q_ms)))
        lg_rec: dict[str, Any] = {
            "ts": ts_s,
            "host": "loadgen",
            "cpu": {"id": lg_cpu[ts_ms][0]},
            "mem": {
                "total": int(round(_val_at_or_before(mem_total["loadgen"], q_ms) / 1024.0)),
                "avail": int(round(_val_at_or_before(mem_avail["loadgen"], q_ms) / 1024.0)),
            },
            "k6": [{"id": "vus", "sample": {"value": vus_now}}],
        }
        lg_out.append(lg_rec)

    return be_out, db_out, lg_out


def write_jsonl(path: Path, rows: list[dict[str, Any]]) -> None:
    with path.open("w", encoding="utf-8", newline="\n") as fh:
        for r in rows:
            fh.write(json.dumps(r) + "\n")


def main() -> None:
    ap = argparse.ArgumentParser(description="Convert VictoriaMetrics test window to Argus Forge reduced.json and *_metrics.jsonl.")
    ap.add_argument("--vm-url", default="http://127.0.0.1:8428")
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--tid", default="")
    ap.add_argument("--start", type=float, required=True)
    ap.add_argument("--end", type=float, required=True)
    ap.add_argument("--export-dir", default="", help="Optional directory of pre-exported JSONL files for offline testing.")
    args = ap.parse_args()

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    manifest = json.loads((out_dir / "manifest.json").read_text(encoding="utf-8"))
    meta_p = out_dir / "meta.json"
    meta = json.loads(meta_p.read_text(encoding="utf-8")) if meta_p.exists() else {}
    ep_p = out_dir / "start_epoch"
    start_epoch = float(ep_p.read_text(encoding="utf-8").strip()) if ep_p.exists() and ep_p.read_text(encoding="utf-8").strip() else None
    tid = args.tid or str(manifest.get("id") or "")

    if args.export_dir:
        ed = Path(args.export_dir)
        bucket_rows = load_export_file(ed / "k6_bucket.jsonl")
        sum_rows = load_export_file(ed / "k6_sum.jsonl")
        dropped_rows = load_export_file(ed / "k6_dropped.jsonl")
        vus_rows = load_export_file(ed / "k6_vus.jsonl")
        node_rows = load_export_file(ed / "node.jsonl")
        be_rows = load_export_file(ed / "backend.jsonl")
        pg_rows = load_export_file(ed / "postgres.jsonl")
        pgb_rows = load_export_file(ed / "pgbouncer.jsonl")
    else:
        rf = f'{{__name__="k6_http_req_duration_milliseconds_bucket",run_id="{tid}"}}' if tid else 'k6_http_req_duration_milliseconds_bucket'
        sf = f'{{__name__="k6_http_req_duration_milliseconds_sum",run_id="{tid}"}}' if tid else 'k6_http_req_duration_milliseconds_sum'
        df = f'{{__name__="k6_dropped_iterations_total",run_id="{tid}"}}' if tid else 'k6_dropped_iterations_total'
        vf = f'{{__name__="k6_vus",run_id="{tid}"}}' if tid else 'k6_vus'
        bucket_rows = fetch_vm_export(args.vm_url, rf, args.start, args.end)
        sum_rows = fetch_vm_export(args.vm_url, sf, args.start, args.end)
        dropped_rows = fetch_vm_export(args.vm_url, df, args.start, args.end)
        vus_rows = fetch_vm_export(args.vm_url, vf, args.start, args.end)
        node_rows = fetch_vm_export(args.vm_url, '{job="node"}', args.start, args.end)
        be_rows = fetch_vm_export(args.vm_url, '{job="argus-backend"}', args.start, args.end)
        pg_rows = fetch_vm_export(args.vm_url, '{job="postgres"}', args.start, args.end)
        pgb_rows = fetch_vm_export(args.vm_url, '{job="pgbouncer"}', args.start, args.end)

    reduced = build_reduced(manifest, meta, start_epoch, bucket_rows, sum_rows, dropped_rows)
    (out_dir / "reduced.json").write_text(json.dumps(reduced), encoding="utf-8")

    be_out, db_out, lg_out = build_sampler_jsonl(node_rows, be_rows, pg_rows, pgb_rows, vus_rows, tid)
    write_jsonl(out_dir / "backend_metrics.jsonl", be_out)
    write_jsonl(out_dir / "db_metrics.jsonl", db_out)
    write_jsonl(out_dir / "loadgen_metrics.jsonl", lg_out)
    print(
        f"VM_REDUCED_OK tid={tid} buckets={len(bucket_rows)} "
        f"be={len(be_out)} db={len(db_out)} lg={len(lg_out)}"
    )


if __name__ == "__main__":
    main()
