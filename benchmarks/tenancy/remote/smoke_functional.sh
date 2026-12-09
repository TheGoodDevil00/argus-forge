#!/bin/bash
set -uo pipefail
BIP=${1:?backend IP required}
URL="http://${BIP}:9001"
FAIL=0

check() {
  local name=$1 ok=$2 detail=${3:-}
  if [ "$ok" = "1" ]; then
    echo "PASS $name"
  else
    echo "FAIL $name ($detail)"
    FAIL=1
  fi
}

# 1. Missing X-Tenant-Id -> 400
C=$(curl -s -o /tmp/b -w '%{http_code}' -X POST "$URL/orders" \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: sm-0' -d '{"sku":"plan-1","send_email":false}')
check "missing_tenant_400" "$([ "$C" = "400" ] && echo 1 || echo 0)" "code=$C body=$(cat /tmp/b)"

# 2. Invalid X-Tenant-Id -> 400
C=$(curl -s -o /tmp/b -w '%{http_code}' -X POST "$URL/orders" \
  -H 'Content-Type: application/json' -H 'X-Tenant-Id: BAD!' -H 'Idempotency-Key: sm-1' -d '{"sku":"plan-1","send_email":false}')
check "invalid_tenant_400" "$([ "$C" = "400" ] && echo 1 || echo 0)" "code=$C body=$(cat /tmp/b)"

# 3. smoke-a create -> 201
C=$(curl -s -o /tmp/b -w '%{http_code}' -X POST "$URL/orders" \
  -H 'Content-Type: application/json' -H 'X-Tenant-Id: smoke-a' -H 'Idempotency-Key: k1' -d '{"sku":"plan-1","send_email":false}')
ID_A=$(jq -r '.order_id // empty' /tmp/b)
check "smoke_a_create_201" "$([ "$C" = "201" ] && [ -n "$ID_A" ] && echo 1 || echo 0)" "code=$C id=$ID_A"

# 4. smoke-b same key -> 201 and distinct order_id
C=$(curl -s -o /tmp/b -w '%{http_code}' -X POST "$URL/orders" \
  -H 'Content-Type: application/json' -H 'X-Tenant-Id: smoke-b' -H 'Idempotency-Key: k1' -d '{"sku":"plan-2","send_email":false}')
ID_B=$(jq -r '.order_id // empty' /tmp/b)
check "smoke_b_no_cross_conflict" "$([ "$C" = "201" ] && [ -n "$ID_B" ] && [ "$ID_B" != "$ID_A" ] && echo 1 || echo 0)" "code=$C id_a=$ID_A id_b=$ID_B"

# 5. smoke-a replay -> 201 same order_id
C=$(curl -s -o /tmp/b -w '%{http_code}' -X POST "$URL/orders" \
  -H 'Content-Type: application/json' -H 'X-Tenant-Id: smoke-a' -H 'Idempotency-Key: k1' -d '{"sku":"plan-1","send_email":false}')
ID_A2=$(jq -r '.order_id // empty' /tmp/b)
check "smoke_a_replay_201" "$([ "$C" = "201" ] && [ "$ID_A2" = "$ID_A" ] && echo 1 || echo 0)" "code=$C id1=$ID_A id2=$ID_A2"

# 6. smoke-a conflict -> 409
C=$(curl -s -o /tmp/b -w '%{http_code}' -X POST "$URL/orders" \
  -H 'Content-Type: application/json' -H 'X-Tenant-Id: smoke-a' -H 'Idempotency-Key: k1' -d '{"sku":"plan-2","send_email":false}')
check "smoke_a_conflict_409" "$([ "$C" = "409" ] && echo 1 || echo 0)" "code=$C"

# 7. GET own order -> 200 with unprefixed sku
C=$(curl -s -o /tmp/b -w '%{http_code}' "$URL/orders/$ID_A" -H 'X-Tenant-Id: smoke-a')
SKU=$(jq -r '.sku // empty' /tmp/b)
check "smoke_a_read_own" "$([ "$C" = "200" ] && [ "$SKU" = "plan-1" ] && echo 1 || echo 0)" "code=$C sku=$SKU"

# 8. Cross-tenant GET -> 404
C=$(curl -s -o /tmp/b8 -w '%{http_code}' "$URL/orders/$ID_A" -H 'X-Tenant-Id: smoke-b')
check "cross_tenant_read_404" "$([ "$C" = "404" ] && echo 1 || echo 0)" "code=$C body=$(cat /tmp/b8)"

# 9. Non-existent GET -> 404 with identical body (no existence leak)
C=$(curl -s -o /tmp/b9 -w '%{http_code}' "$URL/orders/999999999" -H 'X-Tenant-Id: smoke-a')
check "nonexistent_404_same_body" "$([ "$C" = "404" ] && cmp -s /tmp/b8 /tmp/b9 && echo 1 || echo 0)" "code=$C"

# 10. Quota enforcement -> 429 with Retry-After
C=$(curl -s -o /tmp/b -w '%{http_code}' -X POST "$URL/admin/quotas" \
  -H 'Content-Type: application/json' -d '{"default":{},"tenants":{"smoke-c":{"rate":2,"burst":2}}}')
GOT429=0; GOTRA=0
for i in $(seq 1 10); do
  CODE=$(curl -s -D /tmp/h -o /tmp/b -w '%{http_code}' -X POST "$URL/orders" \
    -H 'Content-Type: application/json' -H 'X-Tenant-Id: smoke-c' -H "Idempotency-Key: qc-$i" -d '{"sku":"plan-1","send_email":false}')
  if [ "$CODE" = "429" ]; then
    GOT429=1
    grep -iq '^retry-after:' /tmp/h && GOTRA=1
  fi
done
check "quota_429_retry_after" "$([ "$C" = "200" ] && [ "$GOT429" = "1" ] && [ "$GOTRA" = "1" ] && echo 1 || echo 0)" "post=$C got429=$GOT429 ra=$GOTRA"

# 11. /admin/tenant-stats lists smoke-a, smoke-b, smoke-c
curl -fsS "$URL/admin/tenant-stats" > /tmp/ts
HAS_ALL=$(jq -r '(.tenants | has("smoke-a") and has("smoke-b") and has("smoke-c"))' /tmp/ts 2>/dev/null || echo false)
check "tenant_stats_lists_tenants" "$([ "$HAS_ALL" = "true" ] && echo 1 || echo 0)" "has_all=$HAS_ALL"

# 12. Purge smoke-b -> 202, completes with orders_rows >= 1, GET -> 404
C=$(curl -s -o /tmp/b -w '%{http_code}' -X POST "$URL/admin/tenants/smoke-b/purge")
PURGED=0
for i in $(seq 1 30); do
  curl -fsS "$URL/admin/tenant-stats" > /tmp/ts
  OK=$(jq -r '[.purges[] | select(.tenant=="smoke-b" and (.orders_rows // 0) >= 1)] | length > 0' /tmp/ts 2>/dev/null || echo false)
  if [ "$OK" = "true" ]; then PURGED=1; break; fi
  sleep 1
done
C_AFTER=$(curl -s -o /tmp/b -w '%{http_code}' "$URL/orders/$ID_B" -H 'X-Tenant-Id: smoke-b')
check "purge_smoke_b" "$([ "$C" = "202" ] && [ "$PURGED" = "1" ] && [ "$C_AFTER" = "404" ] && echo 1 || echo 0)" "post=$C purged=$PURGED after=$C_AFTER"

# 13. Clear quotas + reset -> 200
C1=$(curl -s -o /tmp/b -w '%{http_code}' -X POST "$URL/admin/quotas" -H 'Content-Type: application/json' -d '{"default":{},"tenants":{}}')
C2=$(curl -s -o /tmp/b -w '%{http_code}' -X POST "$URL/admin/reset")
check "clear_quotas_and_reset" "$([ "$C1" = "200" ] && [ "$C2" = "200" ] && echo 1 || echo 0)" "quotas=$C1 reset=$C2"

exit $FAIL
