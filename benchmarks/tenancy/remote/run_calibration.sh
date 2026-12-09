#!/bin/bash
set -uo pipefail
TID=$1; BIP=$2; BUCKET=$3
OUT=/opt/k6/out/$TID
mkdir -p $OUT && chmod 777 $OUT
date +%s.%N > $OUT/start_epoch
URL="http://${BIP}:9001"

run_one() {
  local mode=$1 dur=$2 rid=$3
  curl -fsS -X POST "$URL/admin/reset" >/dev/null
  docker run --rm --name k6-run --network host \
    -v /opt/argus/remote/k6:/scripts:ro \
    -e TARGET_URL="$URL" -e SCENARIO_MODE="$mode" -e DURATION="$dur" -e RUN_ID="$rid" \
    grafana/k6:2.4.0 run /scripts/orders_bench.js > "$OUT/${mode}.log" 2>&1
  echo $? > "$OUT/${mode}.exit"
  grep -h 'K6_SUMMARY_JSON:' "$OUT/${mode}.log" | tail -n1 | sed 's/^.*K6_SUMMARY_JSON://' > "$OUT/${mode}.json" || true
}

run_one warmup 5s "${TID}-warmup"
run_one steady_c64 15s "${TID}-c64"
run_one steady_c128 15s "${TID}-c128"

python3 - "$OUT" <<'PYEOF'
import json, os, sys
out = sys.argv[1]
c64 = json.load(open(os.path.join(out, "steady_c64.json")))
c128 = json.load(open(os.path.join(out, "steady_c128.json")))
cal = {
    "c64": c64,
    "c128": c128,
    "c64_rps": c64.get("rps", 0.0),
    "c128_rps": c128.get("rps", 0.0),
    "ceiling_rps": max(c64.get("rps", 0.0), c128.get("rps", 0.0)),
}
json.dump(cal, open(os.path.join(out, "calibration.json"), "w"), indent=2)
PYEOF
echo 0 > $OUT/exit_code
date +%s.%N > $OUT/end_epoch
aws s3 cp $OUT s3://$BUCKET/soak/tenancy/$TID/ --recursive --quiet
touch $OUT/DONE
