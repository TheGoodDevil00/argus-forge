#!/bin/bash
set -euo pipefail
ROLE=$1; BUCKET=$2; HOURS=$3
for i in $(seq 1 60); do
  if command -v docker >/dev/null 2>&1 && systemctl is-active --quiet docker; then break; fi
  sleep 2
done
dnf install -y sysstat jq fio iproute-tc >/dev/null 2>&1 || dnf install -y sysstat jq fio >/dev/null
sysctl -w net.core.somaxconn=4096 net.ipv4.tcp_tw_reuse=1 >/dev/null
mkdir -p /opt/argus /var/log/argus
# Re-armable failsafe: shuts down (=terminate, shutdown behaviour is set by orchestrator) after the deadline.
awk -v now="$(date +%s)" -v h="$HOURS" 'BEGIN{printf "%d\n", now + h*3600}' > /opt/argus/deadline
cat > /opt/argus/failsafe.sh <<'EOF'
#!/bin/bash
while true; do
  d=$(cat /opt/argus/deadline 2>/dev/null || echo 0)
  if [ "$d" -gt 0 ] && [ "$(date +%s)" -gt "$d" ]; then /sbin/shutdown -h now; fi
  sleep 60
done
EOF
chmod +x /opt/argus/failsafe.sh
pkill -f /opt/argus/failsafe.sh || true
setsid nohup /opt/argus/failsafe.sh >/dev/null 2>&1 < /dev/null &
echo "ROLE=$ROLE AMI=$(curl -s -H "X-aws-ec2-metadata-token: $(curl -s -X PUT http://169.254.169.254/latest/api/token -H 'X-aws-ec2-metadata-token-ttl-seconds: 60')" http://169.254.169.254/latest/meta-data/ami-id) KERNEL=$(uname -r)"
lscpu | grep -E 'Model name|^CPU\(s\):'
chronyc tracking | grep -E 'System time|Last offset' || true
