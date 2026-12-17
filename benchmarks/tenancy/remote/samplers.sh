#!/bin/bash
set -euo pipefail
CMD="${1:-}"
ROLE="${2:-backend}"

stop_exporters() {
  pkill -f '/opt/argus/remote/sampler_' 2>/dev/null || true
  docker rm -f argus-node-exporter argus-pg-exporter argus-pgb-exporter 2>/dev/null || true
}

start_exporters() {
  stop_exporters
  docker run -d --name argus-node-exporter --restart unless-stopped \
    --net=host --pid=host \
    -v /:/host:ro,rslave \
    prom/node-exporter:v1.12.1 \
    --path.rootfs=/host \
    --web.listen-address=:9100

  if [ "$ROLE" = "db" ]; then
    docker run -d --name argus-pg-exporter --restart unless-stopped \
      --network argus-net -p 0.0.0.0:9187:9187 \
      -v /opt/argus/remote/ctrl/pg_queries.yml:/etc/pg_queries.yml:ro \
      -e DATA_SOURCE_URI=argus-postgres:5432/argus_forge?sslmode=disable \
      -e DATA_SOURCE_USER=argus \
      -e DATA_SOURCE_PASS=argus \
      prometheuscommunity/postgres-exporter:v0.21.1 \
      --extend.query-path=/etc/pg_queries.yml

    docker run -d --name argus-pgb-exporter --restart unless-stopped \
      --network argus-net -p 0.0.0.0:9127:9127 \
      -e PGBOUNCER_EXPORTER_CONNECTION_STRING=postgres://argus:argus@argus-pgbouncer:5432/pgbouncer?sslmode=disable \
      prometheuscommunity/pgbouncer-exporter:v0.12.1
  fi

  for i in $(seq 1 20); do
    if curl -sf http://127.0.0.1:9100/metrics >/dev/null 2>&1; then break; fi
    sleep 1
  done
  if [ "$ROLE" = "db" ]; then
    for port in 9187 9127; do
      for i in $(seq 1 20); do
        if curl -sf "http://127.0.0.1:${port}/metrics" >/dev/null 2>&1; then break; fi
        sleep 1
      done
    done
  fi
  echo "EXPORTERS_STARTED role=$ROLE"
}

case "$CMD" in
  start|restart) start_exporters ;;
  stop) stop_exporters; echo "EXPORTERS_STOPPED" ;;
  *) echo "usage: $0 {start|restart|stop} <db|backend|loadgen>" >&2; exit 1 ;;
esac
