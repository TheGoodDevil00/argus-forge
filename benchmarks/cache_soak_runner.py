#!/usr/bin/env python3
"""Cloudflare Edge CDN <-> AWS Origin correctness, Zipfian hit-ratio soak, and egress benchmark.

Runs on the remote EC2 host so large per-request NDJSON logs stay remote and are reduced
in O(1) streaming memory into compact JSON/Markdown summaries downloaded locally.
"""

from __future__ import annotations

import argparse
import bisect
import concurrent.futures
import gzip
import http.client
import json
import os
import random
import threading
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse


def _parse_base_url(url: str) -> tuple[str, int, bool, str]:
    parsed = urlparse(url)
    is_https = parsed.scheme.lower() == "https"
    host = parsed.hostname or ""
    port = parsed.port or (443 if is_https else 80)
    prefix = parsed.path.rstrip("/")
    return host, port, is_https, prefix


class KeepAliveClient:
    """Thread-local HTTP/HTTPS keep-alive helper measuring raw wire bytes."""

    def __init__(self, base_url: str, timeout: float = 15.0) -> None:
        self.host, self.port, self.is_https, self.prefix = _parse_base_url(base_url)
        self.timeout = timeout
        self._conn: http.client.HTTPConnection | None = None

    def _ensure_conn(self) -> http.client.HTTPConnection:
        if self._conn is None:
            if self.is_https:
                self._conn = http.client.HTTPSConnection(self.host, self.port, timeout=self.timeout)
            else:
                self._conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
        return self._conn

    def _reset_conn(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None

    def request(
        self,
        method: str,
        path: str,
        *,
        headers: dict[str, str] | None = None,
        body: bytes | None = None,
    ) -> dict[str, Any]:
        full_path = f"{self.prefix}{path}" if self.prefix else path
        req_headers = {
            "Host": self.host,
            "Accept": "application/json",
            "Accept-Encoding": "gzip",
            "Connection": "keep-alive",
        }
        if headers:
            req_headers.update(headers)
        if body is not None and "Content-Length" not in req_headers:
            req_headers["Content-Length"] = str(len(body))

        t0 = time.perf_counter()
        last_err: Exception | None = None
        for attempt in range(2):
            conn = self._ensure_conn()
            try:
                conn.request(method, full_path, body=body, headers=req_headers)
                resp = conn.getresponse()
                raw_body = resp.read()
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                hdr_pairs = resp.getheaders()
                hdr_map = {k.lower(): v for k, v in hdr_pairs}
                hdr_bytes = (
                    len(f"HTTP/1.1 {resp.status} {resp.reason}\r\n".encode("utf-8"))
                    + sum(len(f"{k}: {v}\r\n".encode("utf-8")) for k, v in hdr_pairs)
                    + 2
                )

                decoded_body = raw_body
                if hdr_map.get("content-encoding", "").lower() == "gzip" and raw_body:
                    try:
                        decoded_body = gzip.decompress(raw_body)
                    except Exception:
                        pass

                return {
                    "status": resp.status,
                    "headers": hdr_map,
                    "raw_body_bytes": len(raw_body),
                    "header_bytes": hdr_bytes,
                    "wire_bytes": len(raw_body) + hdr_bytes,
                    "decoded_body": decoded_body,
                    "latency_ms": elapsed_ms,
                }
            except Exception as exc:
                last_err = exc
                self._reset_conn()
                if attempt == 0:
                    continue
        raise RuntimeError(f"HTTP {method} {full_path} failed: {last_err}")


def run_correctness(args: argparse.Namespace) -> dict[str, Any]:
    edge_client = KeepAliveClient(args.edge_url)
    origin_client = KeepAliveClient(args.origin_url)

    run_id = f"corr-{int(time.time())}"
    purge_ttls = [60, 120, 300, 600, 3600]
    expiry_ttls = [2, 3, 4, 5, 8]
    iterations = max(20, int(args.iterations))

    results: list[dict[str, Any]] = []
    passed = 0
    failed = 0

    for idx in range(iterations):
        mode = "purge" if idx % 2 == 0 else "ttl_expiry"
        ttl_s = (
            purge_ttls[(idx // 2) % len(purge_ttls)]
            if mode == "purge"
            else expiry_ttls[(idx // 2) % len(expiry_ttls)]
        )
        sku = f"sku-corr-{idx:03d}"
        item_path = f"/catalog/items/{sku}?ttl={ttl_s}&run_id={run_id}"

        # 1. Prime cache (cold MISS)
        r1 = edge_client.request("GET", item_path)
        j1 = json.loads(r1["decoded_body"])
        v1 = int(j1["version"])
        cf1 = r1["headers"].get("cf-cache-status", "NONE")

        # 2. Confirm warm HIT before mutation
        r2 = edge_client.request("GET", item_path)
        j2 = json.loads(r2["decoded_body"])
        v2 = int(j2["version"])
        cf2 = r2["headers"].get("cf-cache-status", "NONE")

        # 3. Mutate origin resource -> version advances v1 -> v_mut
        mut_resp = origin_client.request("POST", f"/catalog/mutate/{sku}", body=b"")
        mut_json = json.loads(mut_resp["decoded_body"])
        v_mut = int(mut_json["version"])

        # 4. Read through CDN before purge/expiry -> verifies cached isolation (still v1 / HIT)
        r3 = edge_client.request("GET", item_path)
        j3 = json.loads(r3["decoded_body"])
        v3 = int(j3["version"])
        cf3 = r3["headers"].get("cf-cache-status", "NONE")

        # 5. Invalidate via programmatic purge OR wait for natural TTL expiry
        purge_status = None
        if mode == "purge":
            pr = edge_client.request(
                "POST",
                "/__purge",
                headers={"Content-Type": "application/json", "X-Purge-Token": args.purge_token},
                body=json.dumps({"pathPrefixes": [f"/catalog/items/{sku}"]}).encode("utf-8"),
            )
            purge_status = pr["status"]
            time.sleep(2.0)
        else:
            time.sleep(ttl_s + 1.5)

        # 6. Fetch through CDN after invalidation -> must surface new version v_mut
        r4 = edge_client.request("GET", item_path)
        j4 = json.loads(r4["decoded_body"])
        v4 = int(j4["version"])
        cf4 = r4["headers"].get("cf-cache-status", "NONE")

        # 7. Next fetch should HIT on updated version v_mut
        r5 = edge_client.request("GET", item_path)
        j5 = json.loads(r5["decoded_body"])
        v5 = int(j5["version"])
        cf5 = r5["headers"].get("cf-cache-status", "NONE")

        ok = (
            r1["status"] == 200
            and r2["status"] == 200
            and r4["status"] == 200
            and r5["status"] == 200
            and v1 == v2 == v3
            and v_mut == v1 + 1
            and cf2 == "HIT"
            and cf3 == "HIT"
            and v4 == v_mut
            and v5 == v_mut
            and cf4 in ("MISS", "EXPIRED", "REVALIDATED")
            and cf5 == "HIT"
        )
        if mode == "purge":
            ok = ok and (purge_status == 200)

        if ok:
            passed += 1
        else:
            failed += 1

        row = {
            "iteration": idx + 1,
            "mode": mode,
            "ttl_seconds": ttl_s,
            "sku": sku,
            "ok": ok,
            "versions": {
                "prime": v1,
                "warm": v2,
                "pre_invalidation": v3,
                "mutated": v_mut,
                "post_invalidation": v4,
                "re_warmed": v5,
            },
            "cf_cache_status": {
                "prime": cf1,
                "warm": cf2,
                "pre_invalidation": cf3,
                "post_invalidation": cf4,
                "re_warmed": cf5,
            },
            "purge_http_status": purge_status,
        }
        results.append(row)
        print(
            f"[{idx+1:02d}/{iterations}] mode={mode:<10} ttl={ttl_s:<4}s sku={sku} "
            f"cf={cf1}->{cf2}->{cf3}->{cf4}->{cf5} v={v1}->{v_mut}->{v4} ok={ok}",
            flush=True,
        )

    summary = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "run_id": run_id,
        "edge_url": args.edge_url,
        "origin_url": args.origin_url,
        "iterations_total": iterations,
        "passed": passed,
        "failed": failed,
        "pass_rate_pct": round((passed / iterations) * 100.0, 2),
        "ttl_levels_tested_seconds": sorted({r["ttl_seconds"] for r in results}),
        "modes": {
            "purge_passed": sum(1 for r in results if r["mode"] == "purge" and r["ok"]),
            "ttl_expiry_passed": sum(1 for r in results if r["mode"] == "ttl_expiry" and r["ok"]),
        },
        "results": results,
    }

    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / "correctness_summary.json"
    md_path = out_dir / "correctness_summary.md"
    json_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    md_path.write_text(_render_correctness_md(summary), encoding="utf-8")
    print(f"Correctness summary written to {json_path} (passed={passed}/{iterations})", flush=True)
    return summary


def _render_correctness_md(summary: dict[str, Any]) -> str:
    lines = [
        "# Cloudflare Edge Cache Correctness Summary",
        "",
        f"- **Run ID:** `{summary['run_id']}`",
        f"- **Edge URL:** `{summary['edge_url']}`",
        f"- **Origin URL:** `{summary['origin_url']}`",
        f"- **Iterations:** `{summary['passed']}/{summary['iterations_total']}` passed (`{summary['pass_rate_pct']}%`)",
        f"- **TTLs tested (s):** `{summary['ttl_levels_tested_seconds']}`",
        "",
        "| # | Mode | TTL (s) | SKU | `cf-cache-status` (`prime -> warm -> pre -> post -> rewarm`) | Versions (`v1 -> v_mut -> post`) | Result |",
        "|---:|---|---:|---|---|---|---|",
    ]
    for r in summary["results"]:
        cf = r["cf_cache_status"]
        vs = r["versions"]
        cf_chain = f"{cf['prime']} -> {cf['warm']} -> {cf['pre_invalidation']} -> {cf['post_invalidation']} -> {cf['re_warmed']}"
        v_chain = f"v{vs['prime']} -> v{vs['mutated']} -> v{vs['post_invalidation']}"
        lines.append(
            f"| {r['iteration']} | `{r['mode']}` | {r['ttl_seconds']} | `{r['sku']}` | `{cf_chain}` | `{v_chain}` | {'PASS' if r['ok'] else 'FAIL'} |"
        )
    return "\n".join(lines) + "\n"


def _build_zipf_cdf(n: int, exponent: float) -> list[float]:
    weights = [1.0 / ((k + 1) ** exponent) for k in range(n)]
    total = sum(weights)
    cdf: list[float] = []
    acc = 0.0
    for w in weights:
        acc += w / total
        cdf.append(acc)
    cdf[-1] = 1.0
    return cdf


def _ttl_for_rank(rank: int) -> int:
    if rank < 50:
        return 180
    if rank < 300:
        return 300
    return 600


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    pos = (len(sorted_vals) - 1) * (pct / 100.0)
    lo = int(pos)
    hi = min(len(sorted_vals) - 1, lo + 1)
    frac = pos - lo
    return round(sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac, 2)


def run_soak(args: argparse.Namespace) -> dict[str, Any]:
    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    raw_log_path = out_dir / "raw_requests.ndjson"
    timeline_path = out_dir / "timeline.ndjson"
    origin_stats_path = out_dir / "origin_final_stats.json"
    meta_path = out_dir / "run_metadata.json"

    edge_host = KeepAliveClient(args.edge_url)
    origin_ctl = KeepAliveClient(args.origin_url)

    origin_ctl.request("POST", "/catalog/reset?reset_versions=1", body=b"")
    run_id = f"soak-{int(time.time())}"

    try:
        edge_host.request(
            "POST",
            "/__purge",
            headers={"Content-Type": "application/json", "X-Purge-Token": args.purge_token},
            body=json.dumps({"pathPrefixes": ["/catalog/items/"]}).encode("utf-8"),
        )
    except Exception:
        pass

    cdf = _build_zipf_cdf(args.items, args.zipf_s)
    duration_s = float(args.duration)
    workers = max(1, int(args.concurrency))
    per_worker_interval = workers / float(args.rps) if args.rps > 0 else 0.0

    start_wall = time.time()
    deadline = start_wall + duration_s
    stop_event = threading.Event()
    log_lock = threading.Lock()
    live_counters = {"reqs": 0, "hits": 0, "edge_wire_bytes": 0}

    meta = {
        "run_id": run_id,
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "edge_url": args.edge_url,
        "origin_url": args.origin_url,
        "target_duration_s": duration_s,
        "target_rps": args.rps,
        "concurrency": workers,
        "catalog_items": args.items,
        "zipf_exponent": args.zipf_s,
    }
    meta_path.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")

    with (
        open(raw_log_path, "w", encoding="utf-8", buffering=65536) as raw_fp,
        open(timeline_path, "w", encoding="utf-8", buffering=1) as tl_fp,
    ):
        sample_interval = 60.0 if duration_s >= 600 else max(5.0, duration_s / 12.0)

        def sampler_loop() -> None:
            client = KeepAliveClient(args.origin_url)
            prev_reqs = 0
            prev_hits = 0
            prev_edge_b = 0
            prev_orig_b = 0
            prev_orig_r = 0
            while not stop_event.wait(sample_interval):
                now = time.time()
                with log_lock:
                    cur_reqs = live_counters["reqs"]
                    cur_hits = live_counters["hits"]
                    cur_edge_b = live_counters["edge_wire_bytes"]
                try:
                    st = json.loads(client.request("GET", "/catalog/stats")["decoded_body"])
                    orig_b = int(st.get("total_wire_bytes", 0))
                    orig_r = int(st.get("requests", 0))
                except Exception:
                    orig_b = prev_orig_b
                    orig_r = prev_orig_r

                d_reqs = max(0, cur_reqs - prev_reqs)
                d_hits = max(0, cur_hits - prev_hits)
                d_edge_b = max(0, cur_edge_b - prev_edge_b)
                d_orig_b = max(0, orig_b - prev_orig_b)
                d_orig_r = max(0, orig_r - prev_orig_r)

                snap = {
                    "elapsed_s": round(now - start_wall, 1),
                    "cum_edge_reqs": cur_reqs,
                    "cum_edge_hits": cur_hits,
                    "cum_hit_ratio_pct": round((cur_hits / cur_reqs) * 100.0, 2) if cur_reqs else 0.0,
                    "window_edge_reqs": d_reqs,
                    "window_edge_hits": d_hits,
                    "window_hit_ratio_pct": round((d_hits / d_reqs) * 100.0, 2) if d_reqs else 0.0,
                    "window_edge_bytes_per_req": round(d_edge_b / d_reqs, 1) if d_reqs else 0.0,
                    "window_origin_bytes_per_edge_req": round(d_orig_b / d_reqs, 1) if d_reqs else 0.0,
                    "window_origin_reqs": d_orig_r,
                }
                tl_fp.write(json.dumps(snap, separators=(",", ":")) + "\n")
                prev_reqs, prev_hits, prev_edge_b = cur_reqs, cur_hits, cur_edge_b
                prev_orig_b, prev_orig_r = orig_b, orig_r

        sampler = threading.Thread(target=sampler_loop, daemon=True)
        sampler.start()

        def worker_fn(worker_idx: int) -> None:
            rng = random.Random(0xA4605 + worker_idx)
            client = KeepAliveClient(args.edge_url)
            next_tick = start_wall + (worker_idx * (per_worker_interval / workers if per_worker_interval else 0.0))
            buf_lines: list[str] = []
            buf_hits = 0
            buf_bytes = 0
            buf_count = 0

            while not stop_event.is_set():
                now = time.time()
                if now >= deadline:
                    break
                if per_worker_interval > 0 and next_tick > now:
                    time.sleep(min(0.25, next_tick - now))
                    continue
                if per_worker_interval > 0:
                    next_tick += per_worker_interval

                rank = bisect.bisect_left(cdf, rng.random())
                if rank >= args.items:
                    rank = args.items - 1
                sku = f"sku-{rank:04d}"
                ttl_s = _ttl_for_rank(rank)
                path = f"/catalog/items/{sku}?ttl={ttl_s}&run_id={run_id}"

                try:
                    res = client.request("GET", path)
                    cf_stat = res["headers"].get("cf-cache-status", "UNKNOWN").upper()
                    status = int(res["status"])
                    wire_b = int(res["wire_bytes"])
                    lat_ms = float(res["latency_ms"])
                except Exception:
                    cf_stat = "ERR"
                    status = 0
                    wire_b = 0
                    lat_ms = 0.0

                is_hit = cf_stat in ("HIT", "REVALIDATED")
                buf_lines.append(
                    json.dumps(
                        {
                            "t": round(time.time() - start_wall, 2),
                            "r": rank,
                            "st": status,
                            "cf": cf_stat,
                            "wb": wire_b,
                            "ms": round(lat_ms, 2),
                        },
                        separators=(",", ":"),
                    )
                    + "\n"
                )
                buf_count += 1
                if is_hit:
                    buf_hits += 1
                buf_bytes += wire_b

                if buf_count >= 8:
                    chunk = "".join(buf_lines)
                    buf_lines.clear()
                    with log_lock:
                        raw_fp.write(chunk)
                        live_counters["reqs"] += buf_count
                        live_counters["hits"] += buf_hits
                        live_counters["edge_wire_bytes"] += buf_bytes
                    buf_count = 0
                    buf_hits = 0
                    buf_bytes = 0

            if buf_count > 0:
                chunk = "".join(buf_lines)
                with log_lock:
                    raw_fp.write(chunk)
                    live_counters["reqs"] += buf_count
                    live_counters["hits"] += buf_hits
                    live_counters["edge_wire_bytes"] += buf_bytes

        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            futs = [pool.submit(worker_fn, i) for i in range(workers)]
            for f in futs:
                f.result()

        stop_event.set()
        sampler.join(timeout=5.0)

    final_origin = json.loads(origin_ctl.request("GET", "/catalog/stats")["decoded_body"])
    final_origin["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
    origin_stats_path.write_text(json.dumps(final_origin, indent=2) + "\n", encoding="utf-8")

    return summarize_dir(out_dir)


def summarize_dir(out_dir: Path) -> dict[str, Any]:
    raw_log_path = out_dir / "raw_requests.ndjson"
    timeline_path = out_dir / "timeline.ndjson"
    origin_stats_path = out_dir / "origin_final_stats.json"
    meta_path = out_dir / "run_metadata.json"

    meta = json.loads(meta_path.read_text(encoding="utf-8")) if meta_path.exists() else {}
    origin_stats = json.loads(origin_stats_path.read_text(encoding="utf-8")) if origin_stats_path.exists() else {}
    timeline = (
        [json.loads(line) for line in timeline_path.read_text(encoding="utf-8").splitlines() if line.strip()]
        if timeline_path.exists()
        else []
    )

    cf_counts: Counter[str] = Counter()
    status_counts: Counter[int] = Counter()
    total_reqs = 0
    edge_wire_bytes_total = 0
    distinct_ranks: set[int] = set()
    top1pct_reqs = 0
    top10pct_reqs = 0
    catalog_items = int(meta.get("catalog_items", 1500))
    top1_cutoff = max(1, catalog_items // 100)
    top10_cutoff = max(1, catalog_items // 10)

    hit_lats: list[float] = []
    miss_lats: list[float] = []
    max_t = 0.0

    # Stream raw NDJSON line by line so multi-hundred-MB logs stay in constant memory (apart from latency samples bounded if huge).
    with open(raw_log_path, "r", encoding="utf-8") as fp:
        for line in fp:
            if not line.strip():
                continue
            row = json.loads(line)
            total_reqs += 1
            cf = str(row["cf"])
            st = int(row["st"])
            rank = int(row["r"])
            wb = int(row["wb"])
            ms = float(row["ms"])
            t_s = float(row["t"])
            if t_s > max_t:
                max_t = t_s

            cf_counts[cf] += 1
            status_counts[st] += 1
            edge_wire_bytes_total += wb
            distinct_ranks.add(rank)
            if rank < top1_cutoff:
                top1pct_reqs += 1
            if rank < top10_cutoff:
                top10pct_reqs += 1

            # Downsample latency reservoir at high counts while preserving exactness up to 250k samples per bucket
            if cf in ("HIT", "REVALIDATED"):
                if len(hit_lats) < 250_000:
                    hit_lats.append(ms)
            elif cf in ("MISS", "EXPIRED"):
                if len(miss_lats) < 250_000:
                    miss_lats.append(ms)

    hit_lats.sort()
    miss_lats.sort()

    edge_hits = cf_counts["HIT"] + cf_counts["REVALIDATED"]
    errors = sum(cnt for code, cnt in status_counts.items() if code == 0 or code >= 400)
    origin_reqs = int(origin_stats.get("requests", 0))
    origin_wire_bytes = int(origin_stats.get("total_wire_bytes", 0))

    edge_bytes_per_req = (edge_wire_bytes_total / total_reqs) if total_reqs else 0.0
    origin_bytes_per_edge_req = (origin_wire_bytes / total_reqs) if total_reqs else 0.0
    origin_bytes_per_origin_req = (origin_wire_bytes / origin_reqs) if origin_reqs else 0.0
    egress_saved_bytes = max(0, edge_wire_bytes_total - origin_wire_bytes)
    egress_offload_pct = (
        ((edge_wire_bytes_total - origin_wire_bytes) / edge_wire_bytes_total) * 100.0
        if edge_wire_bytes_total > 0
        else 0.0
    )

    aws_rate_per_gb = 0.09
    uncached_est_bytes_per_req = origin_bytes_per_origin_req or edge_bytes_per_req
    cost_per_1m_uncached = (uncached_est_bytes_per_req * 1_000_000 / (1024 ** 3)) * aws_rate_per_gb
    cost_per_1m_cdn = (origin_bytes_per_edge_req * 1_000_000 / (1024 ** 3)) * aws_rate_per_gb
    linear_origin_cost_reduction_pct = (
        (1.0 - (origin_bytes_per_edge_req / uncached_est_bytes_per_req)) * 100.0
        if uncached_est_bytes_per_req > 0
        else 0.0
    )

    raw_log_mb = round(raw_log_path.stat().st_size / (1024 * 1024), 2) if raw_log_path.exists() else 0.0

    summary = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "metadata": meta,
        "raw_log_size_mb": raw_log_mb,
        "elapsed_seconds": round(max_t, 2),
        "traffic": {
            "total_edge_requests": total_reqs,
            "http_200": status_counts.get(200, 0),
            "errors": errors,
            "achieved_rps": round(total_reqs / max(1.0, max_t), 2),
            "distinct_skus_queried": len(distinct_ranks),
            "top_1pct_skus_share_pct": round((top1pct_reqs / total_reqs) * 100.0, 2) if total_reqs else 0.0,
            "top_10pct_skus_share_pct": round((top10pct_reqs / total_reqs) * 100.0, 2) if total_reqs else 0.0,
        },
        "cache": {
            "cf_status_counts": dict(cf_counts),
            "overall_hit_ratio_pct": round((edge_hits / total_reqs) * 100.0, 2) if total_reqs else 0.0,
            "cold_first_window_hit_ratio_pct": timeline[0]["window_hit_ratio_pct"] if timeline else None,
            "settled_last_window_hit_ratio_pct": timeline[-1]["window_hit_ratio_pct"] if timeline else None,
        },
        "latency_ms": {
            "hit_p50": _percentile(hit_lats, 50),
            "hit_p95": _percentile(hit_lats, 95),
            "hit_p99": _percentile(hit_lats, 99),
            "miss_p50": _percentile(miss_lats, 50),
            "miss_p95": _percentile(miss_lats, 95),
            "miss_p99": _percentile(miss_lats, 99),
        },
        "egress": {
            "origin_requests": origin_reqs,
            "origin_wire_bytes_total": origin_wire_bytes,
            "origin_body_bytes_total": int(origin_stats.get("body_bytes", 0)),
            "origin_header_bytes_total": int(origin_stats.get("header_bytes", 0)),
            "edge_wire_bytes_total": edge_wire_bytes_total,
            "edge_bytes_per_req": round(edge_bytes_per_req, 2),
            "origin_bytes_per_origin_req": round(origin_bytes_per_origin_req, 2),
            "origin_bytes_per_edge_req": round(origin_bytes_per_edge_req, 2),
            "egress_saved_bytes": egress_saved_bytes,
            "origin_egress_reduction_vs_edge_pct": round(egress_offload_pct, 2),
            "linear_origin_cost_reduction_pct": round(linear_origin_cost_reduction_pct, 2),
            "est_aws_egress_usd_per_1m_reqs_uncached": round(cost_per_1m_uncached, 4),
            "est_aws_egress_usd_per_1m_reqs_with_cdn": round(cost_per_1m_cdn, 4),
        },
        "timeline": timeline,
    }

    summary_json = out_dir / "cache_soak_summary.json"
    summary_md = out_dir / "cache_soak_summary.md"
    summary_json.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    summary_md.write_text(_render_soak_md(summary), encoding="utf-8")
    print(
        f"Summary generated at {summary_json} (raw_log={raw_log_mb} MiB -> summary={summary_json.stat().st_size} bytes)",
        flush=True,
    )
    return summary


def _render_soak_md(s: dict[str, Any]) -> str:
    t = s["traffic"]
    c = s["cache"]
    l = s["latency_ms"]
    e = s["egress"]
    lines = [
        "# Cloudflare Edge Hit-Ratio & Origin-vs-Edge Egress Summary",
        "",
        f"- **Generated (UTC):** `{s['generated_at_utc']}`",
        f"- **Elapsed:** `{s['elapsed_seconds']}s` | **Raw Remote Log:** `{s['raw_log_size_mb']} MiB` (kept remote)",
        f"- **Total Edge Requests:** `{t['total_edge_requests']}` (`{t['achieved_rps']} req/s`, `{t['errors']}` errors)",
        f"- **Zipfian Skew:** `{t['distinct_skus_queried']}` distinct SKUs; Top 1% share = `{t['top_1pct_skus_share_pct']}%`, Top 10% share = `{t['top_10pct_skus_share_pct']}%`",
        "",
        "## Cache Hit Ratio",
        f"- **Overall Hit Ratio (`HIT + REVALIDATED`):** `{c['overall_hit_ratio_pct']}%`",
        f"- **Cold Start First Window -> Settled Last Window:** `{c['cold_first_window_hit_ratio_pct']}%` -> `{c['settled_last_window_hit_ratio_pct']}%`",
        f"- **Status Counts:** `{json.dumps(c['cf_status_counts'])}`",
        "",
        "## Latency (`ms`)",
        f"- **Edge `HIT`:** p50=`{l['hit_p50']}` ms | p95=`{l['hit_p95']}` ms | p99=`{l['hit_p99']}` ms",
        f"- **Edge `MISS/EXPIRED`:** p50=`{l['miss_p50']}` ms | p95=`{l['miss_p95']}` ms | p99=`{l['miss_p99']}` ms",
        "",
        "## Linear Bytes Egress (Origin vs Edge)",
        "| Metric | Value |",
        "|---|---:|",
        f"| Origin requests | {e['origin_requests']} |",
        f"| Bytes leaving AWS origin | {e['origin_wire_bytes_total']} B |",
        f"| Bytes served at Cloudflare edge | {e['edge_wire_bytes_total']} B |",
        f"| **Edge bytes / request** | **{e['edge_bytes_per_req']} B/req** |",
        f"| **Origin bytes / origin miss** | **{e['origin_bytes_per_origin_req']} B/miss** |",
        f"| **Origin egress bytes / CDN request (linear cost metric)** | **{e['origin_bytes_per_edge_req']} B/req** |",
        f"| Origin egress reduction vs uncached direct origin | **{e['linear_origin_cost_reduction_pct']}%** |",
        f"| Origin wire bytes vs Edge wire bytes offload | **{e['origin_egress_reduction_vs_edge_pct']}%** |",
        f"| Est. AWS egress @ $0.09/GB per 1M reqs (uncached -> CDN) | `${e['est_aws_egress_usd_per_1m_reqs_uncached']}` -> `${e['est_aws_egress_usd_per_1m_reqs_with_cdn']}` |",
        "",
        "## Timeline Windows (Cold -> Settled)",
        "| Elapsed (s) | Window Reqs | Window Hit Ratio (%) | Cum Hit Ratio (%) | Edge B/req | Origin B/edge-req | Origin Misses |",
        "|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for w in s["timeline"]:
        lines.append(
            f"| {w['elapsed_s']} | {w['window_edge_reqs']} | {w['window_hit_ratio_pct']} | {w['cum_hit_ratio_pct']} | {w['window_edge_bytes_per_req']} | {w['window_origin_bytes_per_edge_req']} | {w['window_origin_reqs']} |"
        )
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description="Cloudflare Edge CDN correctness, Zipfian soak, and egress benchmark.")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_corr = sub.add_parser("correctness", help="Verify cache purge & plain TTL expiry correctness across 20+ loops.")
    p_corr.add_argument("--edge-url", required=True)
    p_corr.add_argument("--origin-url", required=True)
    p_corr.add_argument("--purge-token", default=os.environ.get("ARGUS_PURGE_TOKEN", "REDACTED_PURGE_TOKEN"))
    p_corr.add_argument("--iterations", type=int, default=24)
    p_corr.add_argument("--output-dir", default="/opt/argus/cache_bench")

    p_soak = sub.add_parser("soak", help="Run skewed Zipfian GET mix soak (default 90 min = 5400s).")
    p_soak.add_argument("--edge-url", required=True)
    p_soak.add_argument("--origin-url", required=True)
    p_soak.add_argument("--purge-token", default=os.environ.get("ARGUS_PURGE_TOKEN", "REDACTED_PURGE_TOKEN"))
    p_soak.add_argument("--duration", type=int, default=5400)
    p_soak.add_argument("--rps", type=float, default=50.0)
    p_soak.add_argument("--concurrency", type=int, default=16)
    p_soak.add_argument("--items", type=int, default=1500)
    p_soak.add_argument("--zipf-s", type=float, default=1.15)
    p_soak.add_argument("--output-dir", default="/opt/argus/cache_bench")

    p_sum = sub.add_parser("summarize", help="Reduce remote raw NDJSON logs into compact summary files.")
    p_sum.add_argument("--output-dir", default="/opt/argus/cache_bench")

    args = parser.parse_args()
    if args.cmd == "correctness":
        res = run_correctness(args)
        if res["failed"] > 0:
            raise SystemExit(1)
    elif args.cmd == "soak":
        run_soak(args)
    elif args.cmd == "summarize":
        summarize_dir(Path(args.output_dir))


if __name__ == "__main__":
    main()
