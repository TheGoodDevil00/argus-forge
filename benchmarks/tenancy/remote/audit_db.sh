#!/bin/bash
set -euo pipefail
TID=$1; BUCKET=$2; MATCH=${3:-0}
sleep 60
OUT=/var/log/argus/audit_${TID}.json

MATCH_SQL="0"
if [ "$MATCH" = "1" ]; then
  MATCH_SQL="(SELECT count(*) FROM (
    SELECT split_part(sku, '|', 1) AS t, count(*) AS c FROM hetzner_bench_orders GROUP BY 1
  ) o FULL OUTER JOIN (
    SELECT split_part(key, ':', 1) AS t, count(*) AS c FROM argus_idempotency_keys WHERE status = 'COMPLETED' GROUP BY 1
  ) k USING (t) WHERE COALESCE(o.c, -1) <> COALESCE(k.c, -1))"
fi

SQL="SELECT json_build_object(
  'ts', EXTRACT(EPOCH FROM now()),
  'orders_count', (SELECT count(*) FROM hetzner_bench_orders),
  'idem_by_status', (SELECT COALESCE(json_object_agg(status, c), '{}'::json) FROM (SELECT status, count(*) c FROM argus_idempotency_keys GROUP BY status) i),
  'outbox_by_status', (SELECT COALESCE(json_object_agg(status, c), '{}'::json) FROM (SELECT status, count(*) c FROM argus_outbox_events GROUP BY status) o),
  'outbox_expired_processing', (SELECT count(*) FROM argus_outbox_events WHERE status = 'PROCESSING' AND lease_until < now()),
  'tenant_mismatch', ${MATCH_SQL},
  'deadlocks', (SELECT deadlocks FROM pg_stat_database WHERE datname = 'argus_forge'),
  'tables', (SELECT COALESCE(json_object_agg(relname, json_build_object('live', n_live_tup, 'dead', n_dead_tup, 'size', pg_total_relation_size(relid))), '{}'::json)
             FROM pg_stat_user_tables WHERE relname IN ('hetzner_bench_orders', 'argus_idempotency_keys', 'argus_outbox_events')),
  'sync_commit', current_setting('synchronous_commit'),
  'fsync', current_setting('fsync')
);"

TMPD=$(mktemp -d)
trap 'rm -rf "$TMPD"' EXIT
docker exec argus-postgres psql -U argus -d argus_forge -X -q -t -A -c "$SQL" | tr -d '\n' > "$TMPD/pg.json"
curl -fsS -m 5 http://127.0.0.1:8025/api/v1/info > "$TMPD/mp.json" 2>/dev/null || echo 'null' > "$TMPD/mp.json"
docker inspect -f '{{.Name}} {{.RestartCount}} {{.State.OOMKilled}} {{.State.Running}}' argus-postgres argus-pgbouncer 2>/dev/null | jq -R -s -c 'split("\n")|map(select(length>0))' > "$TMPD/ct.json" || echo '[]' > "$TMPD/ct.json"
python3 - "$TMPD" "$OUT" <<'PYEOF'
import json, os, sys
tmpd, out_path = sys.argv[1], sys.argv[2]
def rj(name):
    with open(os.path.join(tmpd, name), encoding="utf-8", errors="replace") as f:
        s = f.read().strip()
    if not s:
        return None
    try:
        return json.loads(s)
    except json.JSONDecodeError:
        return None
with open(out_path, "w", encoding="utf-8") as f:
    json.dump({"pg": rj("pg.json"), "mailpit": rj("mp.json"), "containers": rj("ct.json")}, f)
PYEOF
aws s3 cp "$OUT" "s3://${BUCKET}/soak/tenancy/${TID}/audit_db.json" --quiet
echo "AUDIT_DB_DONE $TID orders=$(jq -r '.pg.orders_count' $OUT) mismatch=$(jq -r '.pg.tenant_mismatch' $OUT)"
