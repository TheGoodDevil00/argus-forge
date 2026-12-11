#!/bin/bash
OUT=/var/log/argus/db_metrics.jsonl
SQL=/opt/argus/remote/db_sample.sql
TMP_DIR=$(mktemp -d /tmp/sampler_db.XXXXXX)
cleanup() { rm -rf "$TMP_DIR"; }
trap cleanup EXIT TERM INT

while true; do
  T0=$(date +%s); TS=$(date +%s.%N)
  # Stage 1: sample OS CPU/disk/mem before spawning container/psql subprocesses (avoids observer bias).
  vmstat 1 2 | tail -n1 > "$TMP_DIR/vm" &
  iostat -dxy -o JSON 1 1 > "$TMP_DIR/io" 2>/dev/null &
  wait
  VM=$(awk '{printf "{\"r\":%s,\"b\":%s,\"us\":%s,\"sy\":%s,\"id\":%s,\"wa\":%s,\"st\":%s}",$1,$2,$13,$14,$15,$16,$17}' "$TMP_DIR/vm")
  [ -z "$VM" ] && VM='{}'
  IO=$(jq -c '[.sysstat.hosts[0].statistics[0].disk[] | select(.disk_device|test("^(nvme|xvd)"))]' "$TMP_DIR/io" 2>/dev/null || echo '[]')
  [ -z "$IO" ] && IO='[]'
  MEM=$(free -b | awk '/^Mem:/ {printf "{\"total\":%s,\"used\":%s,\"avail\":%s}",$2,$3,$7}')
  [ -z "$MEM" ] && MEM='{}'

  # Stage 2: keep timeouts strictly bounded so 5s ticks never slip under 94% DB CPU.
  (timeout 2.8 docker exec -i argus-postgres psql -U argus -d argus_forge -X -q -t -A < "$SQL" 2>/dev/null | tr -d '\n' > "$TMP_DIR/pg") &
  (timeout 2.5 docker exec -e PGPASSWORD=argus argus-postgres psql -h argus-pgbouncer -p 5432 -U argus -d pgbouncer -X -A -F, -P footer=off -c "SHOW POOLS;" 2>/dev/null | jq -R -s -c 'split("\n")|map(select(length>0))' > "$TMP_DIR/p1") &
  (timeout 2.5 docker exec -e PGPASSWORD=argus argus-postgres psql -h argus-pgbouncer -p 5432 -U argus -d pgbouncer -X -A -F, -P footer=off -c "SHOW STATS;" 2>/dev/null | jq -R -s -c 'split("\n")|map(select(length>0))' > "$TMP_DIR/p2") &
  (timeout 2.5 docker stats --no-stream --format '{{json .}}' 2>/dev/null | jq -s -c 'map({name:.Name,cpu:.CPUPerc,mem:.MemUsage,memp:.MemPerc,blk:.BlockIO})' > "$TMP_DIR/ds") &
  (timeout 2.5 docker inspect -f '{{.Name}} {{.RestartCount}} {{.State.OOMKilled}} {{.State.Running}} {{.State.Paused}}' argus-postgres argus-pgbouncer 2>/dev/null | jq -R -s -c 'split("\n")|map(select(length>0))' > "$TMP_DIR/ct") &
  wait

  PG=$(cat "$TMP_DIR/pg" 2>/dev/null); [ -z "$PG" ] && PG=null
  P1=$(cat "$TMP_DIR/p1" 2>/dev/null); [ -z "$P1" ] && P1=null
  P2=$(cat "$TMP_DIR/p2" 2>/dev/null); [ -z "$P2" ] && P2=null
  DS=$(cat "$TMP_DIR/ds" 2>/dev/null); [ -z "$DS" ] && DS=null
  CT=$(cat "$TMP_DIR/ct" 2>/dev/null); [ -z "$CT" ] && CT='[]'
  MP=null
  echo "{\"ts\":$TS,\"host\":\"db\",\"cpu\":$VM,\"mem\":$MEM,\"io\":$IO,\"pg\":$PG,\"pgb_pools\":$P1,\"pgb_stats\":$P2,\"docker\":$DS,\"mailpit\":$MP,\"containers\":$CT}" >> "$OUT"
  S=$(( 5 - ($(date +%s) - T0) )); [ $S -gt 0 ] && sleep $S
done
