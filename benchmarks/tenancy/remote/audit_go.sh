#!/bin/bash
set -euo pipefail
TID=$1; BUCKET=$2
OUT=/var/log/argus/audit_go_${TID}.json
CT=$(docker inspect -f '{"restart_count":{{.RestartCount}},"oom_killed":{{.State.OOMKilled}},"running":{{.State.Running}},"started_at":"{{.State.StartedAt}}"}' argus-go 2>/dev/null || echo 'null')
HZ=$(curl -fsS -m 3 http://127.0.0.1:9001/healthz 2>/dev/null || echo 'null')
RT=$(curl -fsS -m 3 http://127.0.0.1:9001/admin/runtime 2>/dev/null || echo 'null')
TS=$(curl -fsS -m 5 'http://127.0.0.1:9001/admin/tenant-stats?min_req=1' 2>/dev/null || echo 'null')
PID=$(docker inspect -f '{{.State.Pid}}' argus-go 2>/dev/null || echo 0)
NOFILE=$(awk '/Max open files/ {print $4}' /proc/$PID/limits 2>/dev/null || echo 0)
jq -n --argjson container "$CT" --argjson healthz "$HZ" --argjson runtime "$RT" \
  --argjson tenant_stats "$TS" --argjson nofile_limit "${NOFILE:-0}" \
  '{container:$container, healthz:$healthz, runtime:$runtime, tenant_stats:$tenant_stats, nofile_limit:$nofile_limit}' > "$OUT"
aws s3 cp "$OUT" "s3://${BUCKET}/soak/tenancy/${TID}/audit_go.json" --quiet
echo "AUDIT_GO_DONE $TID restarts=$(jq -r '.container.restart_count // -1' $OUT) nofile=$NOFILE"
