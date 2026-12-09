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

PG_JSON=$(docker exec argus-postgres psql -U argus -d argus_forge -X -q -t -A -c "$SQL" | tr -d '\n')
MP_JSON=$(curl -fsS -m 5 http://127.0.0.1:8025/api/v1/info 2>/dev/null || echo 'null')
CT_JSON=$(docker inspect -f '{{.Name}} {{.RestartCount}} {{.State.OOMKilled}} {{.State.Running}}' argus-postgres argus-pgbouncer argus-mailpit 2>/dev/null | jq -R -s -c 'split("\n")|map(select(length>0))')
jq -n --argjson pg "$PG_JSON" --argjson mp "$MP_JSON" --argjson ct "$CT_JSON" \
  '{pg:$pg, mailpit:$mp, containers:$ct}' > "$OUT"
aws s3 cp "$OUT" "s3://${BUCKET}/soak/tenancy/${TID}/audit_db.json" --quiet
echo "AUDIT_DB_DONE $TID orders=$(jq -r '.pg.orders_count' $OUT) mismatch=$(jq -r '.pg.tenant_mismatch' $OUT)"
