#!/bin/bash
OUT=/var/log/argus/backend_metrics.jsonl
TSO=/var/log/argus/tenant_stats.jsonl
i=0
while true; do
  T0=$(date +%s); TS=$(date +%s.%N)
  vmstat 1 2 | tail -n1 > /tmp/s_vm & iostat -dxy -o JSON 1 1 > /tmp/s_io 2>/dev/null & wait
  VM=$(awk '{printf "{\"r\":%s,\"b\":%s,\"us\":%s,\"sy\":%s,\"id\":%s,\"wa\":%s,\"st\":%s}",$1,$2,$13,$14,$15,$16,$17}' /tmp/s_vm)
  IO=$(jq -c '[.sysstat.hosts[0].statistics[0].disk[] | select(.disk_device|test("^(nvme|xvd)"))]' /tmp/s_io 2>/dev/null || echo '[]')
  MEM=$(free -b | awk '/^Mem:/ {printf "{\"total\":%s,\"used\":%s,\"avail\":%s}",$2,$3,$7}')
  PID=$(docker inspect -f '{{.State.Pid}}' argus-go 2>/dev/null || echo 0)
  RSS=$(awk '/VmRSS/ {print $2}' /proc/$PID/status 2>/dev/null); RSS=${RSS:-0}
  THR=$(awk '/Threads/ {print $2}' /proc/$PID/status 2>/dev/null); THR=${THR:-0}
  FDS=$(ls /proc/$PID/fd 2>/dev/null | wc -l)
  S9001=$(ss -Htan state established '( sport = :9001 )' | wc -l)
  S6432=$(ss -Htan state established '( dport = :6432 )' | wc -l)
  TW=$(ss -Htan state time-wait | wc -l)
  NET=$(nstat -az TcpRetransSegs TcpExtListenOverflows TcpExtListenDrops TcpActiveOpens TcpPassiveOpens 2>/dev/null | awk '$1 !~ /^#/ {printf "%s\"%s\":%s", (n++?",":""), $1, $2}')
  RT=$(curl -fsS -m 2 http://127.0.0.1:9001/admin/runtime 2>/dev/null); [ -z "$RT" ] && RT=null
  MP=$(curl -fsS -m 2 http://127.0.0.1:8025/api/v1/info 2>/dev/null | jq -c '{messages:.Messages,accepted:.RuntimeStats.SMTPAccepted,uptime:.RuntimeStats.Uptime}' 2>/dev/null); [ -z "$MP" ] && MP=null
  CT=$(docker inspect -f '{{.RestartCount}} {{.State.OOMKilled}} {{.State.Running}}' argus-go 2>/dev/null | jq -R -c . ); [ -z "$CT" ] && CT=null
  CTS=$(docker inspect -f '{{.Name}} {{.RestartCount}} {{.State.OOMKilled}} {{.State.Running}} {{.State.Paused}}' argus-go argus-mailpit 2>/dev/null | jq -R -s -c 'split("\n")|map(select(length>0))'); [ -z "$CTS" ] && CTS='[]'
  echo "{\"ts\":$TS,\"host\":\"backend\",\"cpu\":$VM,\"mem\":$MEM,\"io\":$IO,\"go\":{\"pid\":$PID,\"rss_kb\":$RSS,\"threads\":$THR,\"fds\":$FDS},\"socks\":{\"est_9001\":$S9001,\"est_6432\":$S6432,\"timewait\":$TW},\"net\":{${NET}},\"runtime\":$RT,\"mailpit\":$MP,\"container\":$CT,\"containers\":$CTS}" >> $OUT
  if [ $((i % 2)) -eq 0 ]; then
    TJ=$(curl -fsS -m 10 'http://127.0.0.1:9001/admin/tenant-stats?min_req=1' 2>/dev/null)
    [ -n "$TJ" ] && echo "{\"ts\":$TS,\"stats\":$TJ}" >> $TSO
  fi
  i=$((i+1))
  S=$(( 5 - ($(date +%s) - T0) )); [ $S -gt 0 ] && sleep $S
done
