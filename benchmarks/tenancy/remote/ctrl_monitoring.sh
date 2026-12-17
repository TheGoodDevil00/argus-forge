#!/bin/bash
set -euo pipefail
CMD="${1:-ensure}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
CTRL_SRC="${SCRIPT_DIR}/ctrl"
VM_ROOT="/opt/argus/vm"
GF_ROOT="/opt/argus/grafana"

init_dirs() {
  mkdir -p "$VM_ROOT/data" "$VM_ROOT/conf" "$VM_ROOT/targets" \
           "$GF_ROOT/data" "$GF_ROOT/provisioning/datasources" \
           "$GF_ROOT/provisioning/dashboards" "$GF_ROOT/provisioning/dashboards-json"
  chmod 777 "$VM_ROOT/data" "$GF_ROOT/data" || true
  cp -f "$CTRL_SRC/vm/scrape.yml" "$VM_ROOT/conf/scrape.yml"
  cp -f "$CTRL_SRC/vm/relabel.yml" "$VM_ROOT/conf/relabel.yml"
  cp -f "$CTRL_SRC/grafana/provisioning/datasources/victoriametrics.yml" "$GF_ROOT/provisioning/datasources/"
  cp -f "$CTRL_SRC/grafana/provisioning/dashboards/provider.yml" "$GF_ROOT/provisioning/dashboards/"
  cp -f "$CTRL_SRC/grafana/dashboards/tenancy-overview.json" "$GF_ROOT/provisioning/dashboards-json/"
  for f in targets_node.json targets_backend.json targets_db.json targets_pgbouncer.json; do
    [ -f "$VM_ROOT/targets/$f" ] || printf '[]\n' > "$VM_ROOT/targets/$f"
  done
}

write_targets_json() {
  local path="$1"
  local content="$2"
  printf '%s\n' "$content" > "${path}.tmp"
  mv -f "${path}.tmp" "$path"
}

ensure_docker() {
  if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
    return 0
  fi
  for i in $(seq 1 60); do
    if command -v docker >/dev/null 2>&1; then
      systemctl enable --now docker >/dev/null 2>&1 || true
      if docker info >/dev/null 2>&1; then
        return 0
      fi
    elif [ "$i" -ge 15 ] && ! pgrep -x dnf >/dev/null 2>&1; then
      dnf install -y docker >/dev/null 2>&1 || true
      systemctl enable --now docker >/dev/null 2>&1 || true
    fi
    sleep 2
  done
  docker info
}

case "$CMD" in
  ensure)
    ensure_docker
    init_dirs
    if ! docker ps --format '{{.Names}}' | grep -qx 'argus-vm'; then
      docker rm -f argus-vm 2>/dev/null || true
      docker run -d --name argus-vm --restart unless-stopped --network host \
        -v "$VM_ROOT/data:/storage" \
        -v "$VM_ROOT/conf:/etc/vm:ro" \
        -v "$VM_ROOT/targets:/etc/vm-targets:ro" \
        victoriametrics/victoria-metrics:v1.158.0 \
        -storageDataPath=/storage \
        -httpListenAddr=:8428 \
        -retentionPeriod=7d \
        -memory.allowedPercent=45 \
        -opentelemetry.usePrometheusNaming \
        -search.latencyOffset=5s \
        -relabelConfig=/etc/vm/relabel.yml \
        -promscrape.config=/etc/vm/scrape.yml \
        -promscrape.fileSDCheckInterval=5s
    fi
    if ! docker ps --format '{{.Names}}' | grep -qx 'argus-grafana'; then
      docker rm -f argus-grafana 2>/dev/null || true
      docker run -d --name argus-grafana --restart unless-stopped --network host \
        -e GF_AUTH_ANONYMOUS_ENABLED=true \
        -e GF_AUTH_ANONYMOUS_ORG_ROLE=Admin \
        -e GF_AUTH_DISABLE_LOGIN_FORM=false \
        -e GF_DATABASE_WAL=true \
        -e GF_SECURITY_ALLOW_EMBEDDING=true \
        -e ARGUS_VM_URL=http://127.0.0.1:8428 \
        -v "$GF_ROOT/data:/var/lib/grafana" \
        -v "$GF_ROOT/provisioning:/etc/grafana/provisioning:ro" \
        grafana/grafana:13.4.0
    fi
    for i in $(seq 1 30); do
      if curl -sf http://127.0.0.1:8428/health >/dev/null 2>&1; then break; fi
      sleep 1
    done
    for i in $(seq 1 30); do
      if curl -sf http://127.0.0.1:3000/api/health >/dev/null 2>&1; then break; fi
      sleep 1
    done
    curl -sf -X POST http://127.0.0.1:8428/-/reload >/dev/null 2>&1 || true
    echo "CTRL_MONITORING_READY"
    ;;
  set-targets)
    DB_IP="${2:?db_ip required}"
    BE_IP="${3:?be_ip required}"
    LG_IP="${4:?lg_ip required}"
    init_dirs
    write_targets_json "$VM_ROOT/targets/targets_node.json" \
      "[{\"targets\":[\"${DB_IP}:9100\"],\"labels\":{\"role\":\"db\"}},{\"targets\":[\"${BE_IP}:9100\"],\"labels\":{\"role\":\"backend\"}},{\"targets\":[\"${LG_IP}:9100\"],\"labels\":{\"role\":\"loadgen\"}}]"
    write_targets_json "$VM_ROOT/targets/targets_backend.json" \
      "[{\"targets\":[\"${BE_IP}:9001\"],\"labels\":{\"role\":\"backend\"}}]"
    write_targets_json "$VM_ROOT/targets/targets_db.json" \
      "[{\"targets\":[\"${DB_IP}:9187\"],\"labels\":{\"role\":\"db\"}}]"
    write_targets_json "$VM_ROOT/targets/targets_pgbouncer.json" \
      "[{\"targets\":[\"${DB_IP}:9127\"],\"labels\":{\"role\":\"db\"}}]"
    curl -sf -X POST http://127.0.0.1:8428/-/reload >/dev/null 2>&1 || true
    echo "CTRL_TARGETS_SET db=$DB_IP be=$BE_IP lg=$LG_IP"
    ;;
  clear-targets)
    init_dirs
    for f in targets_node.json targets_backend.json targets_db.json targets_pgbouncer.json; do
      write_targets_json "$VM_ROOT/targets/$f" "[]"
    done
    curl -sf -X POST http://127.0.0.1:8428/-/reload >/dev/null 2>&1 || true
    echo "CTRL_TARGETS_CLEARED"
    ;;
  stop)
    docker rm -f argus-vm argus-grafana 2>/dev/null || true
    echo "CTRL_MONITORING_STOPPED"
    ;;
  *)
    echo "usage: $0 {ensure|set-targets <db_ip> <be_ip> <lg_ip>|clear-targets|stop}" >&2
    exit 1
    ;;
esac
