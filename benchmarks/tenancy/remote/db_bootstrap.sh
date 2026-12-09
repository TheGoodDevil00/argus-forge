#!/bin/bash
set -euo pipefail
for i in $(seq 1 40); do
  if command -v docker >/dev/null 2>&1 && systemctl is-active --quiet docker; then break; fi
  sleep 2
done
sysctl -w net.core.somaxconn=4096 net.ipv4.tcp_tw_reuse=1 >/dev/null || true

docker network create argus-net 2>/dev/null || true
docker rm -f argus-postgres argus-pgbouncer argus-mailpit 2>/dev/null || true

docker run -d --name argus-postgres --network argus-net --memory=4096m --restart unless-stopped \
  -p 127.0.0.1:5432:5432 \
  -e POSTGRES_USER=argus \
  -e POSTGRES_PASSWORD=argus \
  -e POSTGRES_DB=argus_forge \
  postgres:16-alpine \
  -c shared_buffers=1GB \
  -c effective_cache_size=3GB \
  -c work_mem=8MB \
  -c maintenance_work_mem=256MB \
  -c wal_buffers=16MB \
  -c max_wal_size=4GB \
  -c min_wal_size=1GB \
  -c checkpoint_completion_target=0.9 \
  -c wal_compression=pglz \
  -c synchronous_commit=on \
  -c fsync=on \
  -c commit_delay=500 \
  -c commit_siblings=5 \
  -c max_connections=200 \
  -c random_page_cost=1.1 \
  -c effective_io_concurrency=200 \
  -c autovacuum_vacuum_scale_factor=0.1 \
  -c autovacuum_analyze_scale_factor=0.1 \
  -c autovacuum_analyze_threshold=10000

for i in $(seq 1 40); do
  if docker exec argus-postgres pg_isready -U argus -d argus_forge >/dev/null 2>&1; then break; fi
  sleep 1
done
docker exec argus-postgres psql -U argus -d argus_forge -c "ALTER ROLE argus SET statement_timeout = '15s'; ALTER ROLE argus SET lock_timeout = '5s';"

docker run -d --name argus-pgbouncer --network argus-net --memory=512m --restart unless-stopped \
  -p 0.0.0.0:6432:5432 \
  -e DB_USER=argus \
  -e DB_PASSWORD=argus \
  -e DB_HOST=argus-postgres \
  -e DB_NAME=argus_forge \
  -e POOL_MODE=transaction \
  -e AUTH_TYPE=scram-sha-256 \
  -e MAX_CLIENT_CONN=400 \
  -e DEFAULT_POOL_SIZE=32 \
  -e RESERVE_POOL_SIZE=10 \
  -e RESERVE_POOL_TIMEOUT=2 \
  -e MAX_PREPARED_STATEMENTS=200 \
  -e SERVER_FAST_CLOSE=0 \
  -e ADMIN_USERS=postgres,argus \
  edoburu/pgbouncer:v1.26.1-p0

docker run -d --name argus-mailpit --network argus-net --memory=512m --restart unless-stopped \
  -p 0.0.0.0:1025:1025 -p 127.0.0.1:8025:8025 \
  -e MP_MAX_MESSAGES=5000 \
  axllent/mailpit:v1.34.1

lscpu | grep -E 'Model name|CPU\(s\):' || true
docker exec argus-postgres psql -U argus -d argus_forge -t -A -c "SHOW synchronous_commit;" -c "SHOW fsync;" | tr '\n' ' '
echo ""
docker exec argus-postgres psql -U argus -d argus_forge -t -A -c "SELECT version();"
for c in argus-postgres argus-pgbouncer argus-mailpit; do
  docker image inspect "$(docker inspect -f '{{.Image}}' $c)" --format "$c {{index .RepoDigests 0}}"
done
# Pre-create the fio file used by fault F8 so creation I/O never overlaps a test.
fio --name=prep --filename=/opt/argus/fio.dat --size=2G --rw=write --bs=1M --direct=1 --ioengine=libaio --numjobs=1 >/dev/null
