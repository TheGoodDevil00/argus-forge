#!/bin/bash
OUT=/var/log/argus/loadgen_metrics.jsonl
while true; do
  T0=$(date +%s); TS=$(date +%s.%N)
  VM=$(vmstat 1 2 | tail -n1 | awk '{printf "{\"r\":%s,\"b\":%s,\"us\":%s,\"sy\":%s,\"id\":%s,\"wa\":%s,\"st\":%s}",$1,$2,$13,$14,$15,$16,$17}')
  MEM=$(free -b | awk '/^Mem:/ {printf "{\"total\":%s,\"used\":%s,\"avail\":%s}",$2,$3,$7}')
  K6=$(curl -fsS -m 2 http://127.0.0.1:6565/v1/metrics 2>/dev/null | jq -c '[.data[] | select(.id|test("^(vus|vus_max|http_reqs|dropped_iterations|http_req_failed|iterations)$")) | {id:.id, sample:.attributes.sample}]' 2>/dev/null); [ -z "$K6" ] && K6=null
  echo "{\"ts\":$TS,\"host\":\"loadgen\",\"cpu\":$VM,\"mem\":$MEM,\"k6\":$K6}" >> $OUT
  S=$(( 5 - ($(date +%s) - T0) )); [ $S -gt 0 ] && sleep $S
done
