#!/bin/bash
OUT=/var/log/argus/db_metrics.jsonl
SQL=/opt/argus/remote/db_sample.sql
while true; do
  T0=$(date +%s); TS=$(date +%s.%N)
  vmstat 1 2 | tail -n1 > /tmp/s_vm & iostat -dxy -o JSON 1 1 > /tmp/s_io 2>/dev/null & wait
  VM=$(awk '{printf "{\"r\":%s,\"b\":%s,\"us\":%s,\"sy\":%s,\"id\":%s,\"wa\":%s,\"st\":%s}",$1,$2,$13,$14,$15,$16,$17}' /tmp/s_vm)
  IO=$(jq -c '[.sysstat.hosts[0].statistics[0].disk[] | select(.disk_device|test("^(nvme|xvd)"))]' /tmp/s_io 2>/dev/null || echo '[]')
  MEM=$(free -b | awk '/^Mem:/ {printf "{\"total\":%s,\"used\":%s,\"avail\":%s}",$2,$3,$7}')
  PG=$(timeout 4 docker exec -i argus-postgres psql -U argus -d argus_forge -X -q -t -A < $SQL 2>/dev/null | tr -d '\n'); [ -z "$PG" ] && PG=null
  P1=$(timeout 3 docker exec -e PGPASSWORD=argus argus-postgres psql -h argus-pgbouncer -p 5432 -U argus -d pgbouncer -X -A -F, -P footer=off -c "SHOW POOLS;" 2>/dev/null | jq -R -s -c 'split("\n")|map(select(length>0))'); [ -z "$P1" ] && P1=null
  P2=$(timeout 3 docker exec -e PGPASSWORD=argus argus-postgres psql -h argus-pgbouncer -p 5432 -U argus -d pgbouncer -X -A -F, -P footer=off -c "SHOW STATS;" 2>/dev/null | jq -R -s -c 'split("\n")|map(select(length>0))'); [ -z "$P2" ] && P2=null
  DS=$(timeout 4 docker stats --no-stream --format '{{json .}}' 2>/dev/null | jq -s -c 'map({name:.Name,cpu:.CPUPerc,mem:.MemUsage,memp:.MemPerc,blk:.BlockIO})'); [ -z "$DS" ] && DS=null
  MP=$(curl -fsS -m 2 http://127.0.0.1:8025/api/v1/info 2>/dev/null | jq -c '{messages:.Messages,accepted:.RuntimeStats.SMTPAccepted,uptime:.RuntimeStats.Uptime}' 2>/dev/null); [ -z "$MP" ] && MP=null
  CT=$(docker inspect -f '{{.Name}} {{.RestartCount}} {{.State.OOMKilled}} {{.State.Running}} {{.State.Paused}}' argus-postgres argus-pgbouncer argus-mailpit 2>/dev/null | jq -R -s -c 'split("\n")|map(select(length>0))')
  echo "{\"ts\":$TS,\"host\":\"db\",\"cpu\":$VM,\"mem\":$MEM,\"io\":$IO,\"pg\":$PG,\"pgb_pools\":$P1,\"pgb_stats\":$P2,\"docker\":$DS,\"mailpit\":$MP,\"containers\":$CT}" >> $OUT
  S=$(( 5 - ($(date +%s) - T0) )); [ $S -gt 0 ] && sleep $S
done
