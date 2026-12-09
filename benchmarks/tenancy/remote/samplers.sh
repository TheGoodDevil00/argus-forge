#!/bin/bash
set -euo pipefail
ACT=$1; ROLE=$2
case "$ACT" in
  start)
    pkill -f "/opt/argus/remote/sampler_${ROLE}.sh" || true
    setsid nohup bash "/opt/argus/remote/sampler_${ROLE}.sh" >/var/log/argus/sampler_${ROLE}.err 2>&1 < /dev/null &
    sleep 1
    pgrep -af "sampler_${ROLE}.sh"
    ;;
  stop)
    pkill -f "/opt/argus/remote/sampler_${ROLE}.sh" || true
    ;;
  *) echo "usage: samplers.sh start|stop db|backend|loadgen" >&2; exit 2 ;;
esac
