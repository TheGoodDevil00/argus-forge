#!/bin/bash
set -euo pipefail
PROFILE=$1; TAG=$2; DBIP=$3; BUCKET=$4
if ! docker image inspect argus-go-bench:$TAG >/dev/null 2>&1; then
  aws s3 cp s3://$BUCKET/go/argus-go-bench-$TAG.tar.gz /tmp/img.tar.gz
  docker load -i /tmp/img.tar.gz && rm -f /tmp/img.tar.gz
fi
if ! docker inspect argus-mailpit >/dev/null 2>&1; then
  docker run -d --name argus-mailpit --memory=512m --restart unless-stopped \
    -p 127.0.0.1:1025:1025 -p 127.0.0.1:8025:8025 \
    -e MP_MAX_MESSAGES=5000 \
    axllent/mailpit:v1.34.1 >/dev/null
  for i in $(seq 1 30); do curl -fsS http://127.0.0.1:8025/api/v1/info >/dev/null 2>&1 && break; sleep 1; done
fi
docker rm -f argus-go >/dev/null 2>&1 || true
docker run -d --name argus-go --network host --restart unless-stopped \
  --env-file /opt/argus/remote/profiles/$PROFILE.env \
  argus-go-bench:$TAG \
  --mode http_e2e_server --host 0.0.0.0 --port 9001 \
  --dsn "postgresql://argus:argus@${DBIP}:6432/argus_forge" \
  --pgbouncer --smtp-host 127.0.0.1 --smtp-port 1025 >/dev/null
for i in $(seq 1 60); do curl -fsS http://127.0.0.1:9001/healthz >/dev/null 2>&1 && break; sleep 1; done
curl -fsS http://127.0.0.1:9001/healthz; echo
echo "PROFILE=$PROFILE TAG=$TAG IMAGE=$(docker inspect -f '{{.Image}}' argus-go)"
echo "$PROFILE $TAG" > /opt/argus/current_profile
