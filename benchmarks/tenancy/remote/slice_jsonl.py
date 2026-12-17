#!/usr/bin/env python3
import json
import os
import sys

inp, out, start, end = sys.argv[1], sys.argv[2], float(sys.argv[3]), float(sys.argv[4])
os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
n = 0
with open(out, "w", encoding="utf-8") as w:
    if os.path.exists(inp):
        with open(inp, encoding="utf-8", errors="replace") as r:
            for line in r:
                s = line.strip()
                if not s:
                    continue
                try:
                    ts = float(json.loads(s).get("ts", -1))
                except Exception:
                    continue
                if start <= ts <= end:
                    w.write(s + "\n")
                    n += 1
print(f"SLICED {out} lines={n}")
