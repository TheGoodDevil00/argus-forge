#!/usr/bin/env python3
"""Lightweight versioned catalog origin server for Cloudflare CDN correctness and egress benchmarks."""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

DEFAULT_ITEM_COUNT = 1500
# Skew payload sizes (approx 2 KB .. 12 KB raw JSON) to reflect varied API/catalog objects.
SIZE_TIERS = (2048, 4096, 8192, 12288)


class CatalogState:
    def __init__(self, item_count: int = DEFAULT_ITEM_COUNT, log_path: Path | None = None) -> None:
        self._lock = threading.Lock()
        self._item_count = item_count
        self._versions: dict[str, int] = {}
        self._updated_at: dict[str, str] = {}
        now_iso = datetime.now(timezone.utc).isoformat()
        for idx in range(item_count):
            sku = f"sku-{idx:04d}"
            self._versions[sku] = 1
            self._updated_at[sku] = now_iso

        self._log_path = log_path
        self._log_fp = None
        if log_path is not None:
            log_path.parent.mkdir(parents=True, exist_ok=True)
            self._log_fp = open(log_path, "a", encoding="utf-8", buffering=1)

        self.reset_metrics(reset_versions=False)

    def reset_metrics(self, *, reset_versions: bool = False) -> None:
        with self._lock:
            self._started_at = time.time()
            self._requests = 0
            self._status_200 = 0
            self._gzip_responses = 0
            self._body_bytes = 0
            self._uncompressed_body_bytes = 0
            self._header_bytes = 0
            self._wire_bytes_total = 0
            if reset_versions:
                now_iso = datetime.now(timezone.utc).isoformat()
                for sku in list(self._versions.keys()):
                    self._versions[sku] = 1
                    self._updated_at[sku] = now_iso
            if self._log_fp is not None and self._log_path is not None:
                self._log_fp.close()
                self._log_fp = open(self._log_path, "w", encoding="utf-8", buffering=1)

    def get_item(self, sku: str, *, ttl_s: int, run_id: str) -> dict[str, Any]:
        with self._lock:
            version = self._versions.setdefault(sku, 1)
            updated_at = self._updated_at.setdefault(
                sku, datetime.now(timezone.utc).isoformat()
            )

        idx = 0
        if sku.startswith("sku-") and sku[4:].isdigit():
            idx = int(sku[4:])
        target_bytes = SIZE_TIERS[idx % len(SIZE_TIERS)]

        seed = f"{sku}:v{version}:{updated_at}".encode("utf-8")
        digest = hashlib.sha256(seed).hexdigest()
        # Deterministic realistic mixed-entropy JSON fields so gzip mirrors real catalog payloads (~1.5-5 KB on wire).
        chunks = [digest]
        prev = digest.encode("utf-8")
        needed_hex_len = max(128, (target_bytes - 256) // 2)
        while sum(len(c) for c in chunks) < needed_hex_len:
            prev = hashlib.sha256(prev).hexdigest()
            chunks.append(prev)
            prev = prev.encode("utf-8")
        description = "".join(chunks)[:needed_hex_len]

        return {
            "sku": sku,
            "version": version,
            "updated_at": updated_at,
            "ttl_seconds": ttl_s,
            "run_id": run_id,
            "checksum": digest[:16],
            "price_cents": 1990 + (idx % 50) * 100,
            "stock": 100 + (idx % 25),
            "attributes": {
                "az_locality": "ap-south-1a",
                "tier": f"tier-{idx % len(SIZE_TIERS)}",
                "description": description,
            },
        }

    def mutate_item(self, sku: str) -> dict[str, Any]:
        with self._lock:
            new_ver = self._versions.get(sku, 1) + 1
            now_iso = datetime.now(timezone.utc).isoformat()
            self._versions[sku] = new_ver
            self._updated_at[sku] = now_iso
        return {"sku": sku, "version": new_ver, "updated_at": now_iso}

    def record_content_egress(
        self,
        *,
        sku: str,
        version: int,
        gzipped: bool,
        uncompressed_body_bytes: int,
        body_bytes: int,
        header_bytes: int,
    ) -> int:
        wire_total = body_bytes + header_bytes
        with self._lock:
            self._requests += 1
            self._status_200 += 1
            if gzipped:
                self._gzip_responses += 1
            self._uncompressed_body_bytes += uncompressed_body_bytes
            self._body_bytes += body_bytes
            self._header_bytes += header_bytes
            self._wire_bytes_total += wire_total
            if self._log_fp is not None:
                self._log_fp.write(
                    f"{time.time():.3f}\t200\t{sku}\t{version}\t{int(gzipped)}\t{uncompressed_body_bytes}\t{body_bytes}\t{header_bytes}\t{wire_total}\n"
                )
        return wire_total

    def snapshot_metrics(self) -> dict[str, Any]:
        with self._lock:
            elapsed = max(0.001, time.time() - self._started_at)
            reqs = self._requests
            return {
                "elapsed_seconds": round(elapsed, 3),
                "requests": reqs,
                "status_200": self._status_200,
                "gzip_responses": self._gzip_responses,
                "uncompressed_body_bytes": self._uncompressed_body_bytes,
                "body_bytes": self._body_bytes,
                "header_bytes": self._header_bytes,
                "total_wire_bytes": self._wire_bytes_total,
                "avg_wire_bytes_per_origin_req": round(self._wire_bytes_total / reqs, 2) if reqs else 0.0,
            }


def make_handler(state: CatalogState) -> type[BaseHTTPRequestHandler]:
    class CatalogHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send_json(self, status: int, data: dict[str, Any], extra_headers: dict[str, str] | None = None) -> None:
            raw = json.dumps(data, separators=(",", ":")).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(raw)))
            if extra_headers:
                for k, v in extra_headers.items():
                    self.send_header(k, v)
            self.end_headers()
            self.wfile.write(raw)

        def do_HEAD(self) -> None:
            self._handle_get(send_body=False)

        def do_GET(self) -> None:
            self._handle_get(send_body=True)

        def _handle_get(self, *, send_body: bool) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            qs = parse_qs(parsed.query)

            if path == "/catalog/healthz":
                self._send_json(200, {"healthy": True, "service": "argus-catalog-origin"})
                return

            if path == "/catalog/stats":
                self._send_json(200, state.snapshot_metrics())
                return

            if path.startswith("/catalog/items/"):
                sku = path[len("/catalog/items/") :].strip("/")
                if not sku:
                    self._send_json(400, {"error": "missing sku"})
                    return
                try:
                    ttl_s = max(1, min(86400, int(qs.get("ttl", ["60"])[0])))
                except ValueError:
                    ttl_s = 60
                run_id = qs.get("run_id", ["default"])[0][:64]

                payload_obj = state.get_item(sku, ttl_s=ttl_s, run_id=run_id)
                raw = json.dumps(payload_obj, separators=(",", ":")).encode("utf-8")
                uncompressed_len = len(raw)

                accept_enc = (self.headers.get("Accept-Encoding") or "").lower()
                gzipped = "gzip" in accept_enc and uncompressed_len > 1024
                body = gzip.compress(raw, compresslevel=6) if gzipped else raw

                tags = f"catalog,{sku},run-{run_id}"
                headers_list = [
                    ("Content-Type", "application/json; charset=utf-8"),
                    ("Cache-Control", f"public, max-age={ttl_s}"),
                    ("Cache-Tag", tags),
                    ("ETag", f'"v{payload_obj["version"]}-{payload_obj["checksum"][:8]}"'),
                    ("Vary", "Accept-Encoding"),
                    ("X-Origin-Version", str(payload_obj["version"])),
                    ("X-Origin-SKU", sku),
                    ("X-Origin-Updated-At", str(payload_obj["updated_at"])),
                    ("Content-Length", str(len(body))),
                ]
                if gzipped:
                    headers_list.append(("Content-Encoding", "gzip"))

                # Measure HTTP status line + headers byte footprint for accurate wire accounting.
                header_text = "HTTP/1.1 200 OK\r\n" + "".join(
                    f"{k}: {v}\r\n" for k, v in headers_list
                ) + "\r\n"
                est_header_bytes = len(header_text.encode("utf-8")) + 48
                wire_bytes = state.record_content_egress(
                    sku=sku,
                    version=int(payload_obj["version"]),
                    gzipped=gzipped,
                    uncompressed_body_bytes=uncompressed_len,
                    body_bytes=len(body),
                    header_bytes=est_header_bytes,
                )

                self.send_response(200)
                for k, v in headers_list:
                    self.send_header(k, v)
                self.send_header("X-Origin-Bytes", str(wire_bytes))
                self.end_headers()
                if send_body:
                    self.wfile.write(body)
                return

            self._send_json(404, {"error": "not found"})

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            qs = parse_qs(parsed.query)
            content_len = int(self.headers.get("Content-Length") or "0")
            if content_len > 0:
                self.rfile.read(min(content_len, 1024 * 1024))

            if path == "/catalog/reset":
                reset_vers = qs.get("reset_versions", ["0"])[0] in ("1", "true", "yes")
                state.reset_metrics(reset_versions=reset_vers)
                self._send_json(200, {"ok": True, "reset_versions": reset_vers})
                return

            if path.startswith("/catalog/mutate/"):
                sku = path[len("/catalog/mutate/") :].strip("/")
                if not sku:
                    self._send_json(400, {"error": "missing sku"})
                    return
                res = state.mutate_item(sku)
                self._send_json(200, {"ok": True, **res})
                return

            self._send_json(404, {"error": "not found"})

    return CatalogHandler


def main() -> None:
    parser = argparse.ArgumentParser(description="Argus Forge versioned catalog origin for CDN tests.")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=9005)
    parser.add_argument("--items", type=int, default=DEFAULT_ITEM_COUNT)
    parser.add_argument("--log-path", default=os.environ.get("ARGUS_CATALOG_LOG", "/tmp/origin_access.tsv"))
    args = parser.parse_args()

    state = CatalogState(item_count=args.items, log_path=Path(args.log_path))
    server = ThreadingHTTPServer((args.host, args.port), make_handler(state))
    print(f"argus-catalog-origin listening on {args.host}:{args.port} (items={args.items})")
    server.serve_forever()


if __name__ == "__main__":
    main()
