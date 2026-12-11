#!/bin/bash
set -euo pipefail
TID=$1; BUCKET=$2
OUT=/var/log/argus/audit_go_${TID}.json
TMPD=$(mktemp -d)
trap 'rm -rf "$TMPD"' EXIT
docker inspect -f '{"restart_count":{{.RestartCount}},"oom_killed":{{.State.OOMKilled}},"running":{{.State.Running}},"started_at":"{{.State.StartedAt}}"}' argus-go > "$TMPD/ct.json" 2>/dev/null || echo 'null' > "$TMPD/ct.json"
curl -fsS -m 5 http://127.0.0.1:9001/healthz > "$TMPD/hz.json" 2>/dev/null || echo 'null' > "$TMPD/hz.json"
curl -fsS -m 5 http://127.0.0.1:9001/admin/runtime > "$TMPD/rt.json" 2>/dev/null || echo 'null' > "$TMPD/rt.json"
curl -fsS -m 15 'http://127.0.0.1:9001/admin/tenant-stats?min_req=1' > "$TMPD/ts.json" 2>/dev/null || echo 'null' > "$TMPD/ts.json"
curl -fsS -m 5 http://127.0.0.1:8025/api/v1/info > "$TMPD/mp.json" 2>/dev/null || echo 'null' > "$TMPD/mp.json"
PID=$(docker inspect -f '{{.State.Pid}}' argus-go 2>/dev/null || echo 0)
NOFILE=$(awk '/Max open files/ {print $4}' /proc/$PID/limits 2>/dev/null || echo 0)
python3 - "$TMPD" "$OUT" "${NOFILE:-0}" <<'PYEOF'
import json, pathlib, sys
tmpd = pathlib.Path(sys.argv[1])
def load(name):
    txt = (tmpd / name).read_text(encoding='utf-8', errors='replace').strip()
    if not txt:
        return None
    try:
        return json.loads(txt)
    except Exception:
        return None
out = {
    "container": load("ct.json"),
    "healthz": load("hz.json"),
    "runtime": load("rt.json"),
    "tenant_stats": load("ts.json"),
    "mailpit": load("mp.json"),
    "nofile_limit": int(sys.argv[3]) if sys.argv[3].isdigit() else 0,
}
pathlib.Path(sys.argv[2]).write_text(json.dumps(out), encoding='utf-8')
PYEOF
aws s3 cp "$OUT" "s3://${BUCKET}/soak/tenancy/${TID}/audit_go.json" --quiet
echo "AUDIT_GO_DONE $TID restarts=$(jq -r '.container.restart_count // -1' "$OUT") nofile=$NOFILE"
