#!/bin/bash
set -uo pipefail
TID=$1; SCRIPT=$2; BUCKET=$3
CTRL_VM_ADDR="${4:-${CTRL_VM_ADDR:-}}"
if [ -z "$CTRL_VM_ADDR" ] && [ -f /opt/argus/ctrl_vm_addr ]; then
  CTRL_VM_ADDR=$(tr -d '[:space:]' < /opt/argus/ctrl_vm_addr)
fi

D=/opt/k6/tests/$TID; OUT=/opt/k6/out/$TID
mkdir -p $OUT && chmod 777 $OUT
cp $D/manifest.json $D/env $OUT/
date +%s.%N > $OUT/start_epoch
WD=$(jq -r '.watchdog // false' $D/manifest.json)
if [ "$WD" = "true" ]; then setsid nohup python3 /opt/argus/remote/watchdog.py $OUT > $OUT/watchdog.log 2>&1 < /dev/null & fi

if [ -n "$CTRL_VM_ADDR" ]; then
  docker run --rm --name k6-run --network host \
    -v /opt/argus/remote/k6:/scripts:ro -v $OUT:/out \
    --env-file $D/env \
    -e K6_FEATURES=native-histograms \
    -e OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION=base2_exponential_bucket_histogram \
    -e K6_OTEL_EXPORTER_PROTOCOL=http/protobuf \
    -e K6_OTEL_HTTP_EXPORTER_ENDPOINT=$CTRL_VM_ADDR \
    -e K6_OTEL_HTTP_EXPORTER_URL_PATH=/opentelemetry/v1/metrics \
    -e K6_OTEL_HTTP_EXPORTER_INSECURE=true \
    -e K6_OTEL_METRIC_PREFIX=k6_ \
    -e K6_OTEL_EXPORT_INTERVAL=5s \
    grafana/k6:2.4.0 run \
    --address 127.0.0.1:6565 \
    --summary-mode=compact \
    --tag run_id=$TID \
    --system-tags=status,method,name,scenario,expected_response,error_code \
    --out opentelemetry /scripts/$SCRIPT > $OUT/k6.log 2>&1
  echo $? > $OUT/exit_code
  date +%s.%N > $OUT/end_epoch
  pkill -f "watchdog.py $OUT" || true
else
  docker run --rm --name k6-run --network host \
    -v /opt/argus/remote/k6:/scripts:ro -v $OUT:/out \
    --env-file $D/env -e K6_CSV_TIME_FORMAT=unix_milli \
    grafana/k6:2.4.0 run \
    --address 127.0.0.1:6565 \
    --summary-mode=compact \
    --system-tags=status,method,name,scenario,expected_response,error_code \
    --out csv=/out/k6.csv.gz /scripts/$SCRIPT > $OUT/k6.log 2>&1
  echo $? > $OUT/exit_code
  date +%s.%N > $OUT/end_epoch
  pkill -f "watchdog.py $OUT" || true
  { zcat $OUT/k6.csv.gz | head -n1; zcat $OUT/k6.csv.gz | grep -E '^(http_req_duration|dropped_iterations),'; } \
    | python3 /opt/argus/remote/reduce_tenancy.py $OUT > $OUT/reduce.log 2>&1
fi

grep -h 'K6_SUMMARY_JSON:' $OUT/k6.log | tail -n1 > $OUT/k6_summary_line.txt || true
aws s3 cp $OUT s3://$BUCKET/soak/tenancy/$TID/ --recursive --quiet
touch $OUT/DONE
