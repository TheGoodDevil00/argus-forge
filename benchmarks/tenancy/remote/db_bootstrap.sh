#!/bin/bash
set -euo pipefail
for i in $(seq 1 40); do
  if command -v docker >/dev/null 2>&1 && systemctl is-active --quiet docker; then break; fi
  sleep 2
done
sysctl -w net.core.somaxconn=4096 net.ipv4.tcp_tw_reuse=1 >/dev/null || true

docker network create argus-net 2>/dev/null || true
docker rm -f argus-postgres argus-pgbouncer argus-mailpit 2>/dev/null || true

# Isolate PostgreSQL 16 + PgBouncer on the DB host (Mailpit runs on the backend host).
# Keep strict ACID durability (synchronous_commit=on, fsync=on), switch WAL compression
# from CPU-heavy pglz to lz4, size memory for 8 GiB RAM, and keep autovacuum responsive.
docker run -d --name argus-postgres --network argus-net --memory=5120m --restart unless-stopped \
  -p 127.0.0.1:5432:5432 \
  -e POSTGRES_USER=argus \
  -e POSTGRES_PASSWORD=argus \
  -e POSTGRES_DB=argus_forge \
  postgres:16-alpine \
  -c shared_buffers=2GB \
  -c effective_cache_size=5GB \
  -c work_mem=8MB \
  -c maintenance_work_mem=256MB \
  -c wal_buffers=16MB \
  -c max_wal_size=4GB \
  -c min_wal_size=1GB \
  -c checkpoint_completion_target=0.9 \
  -c wal_compression=lz4 \
  -c synchronous_commit=on \
  -c fsync=on \
  -c commit_delay=0 \
  -c max_connections=200 \
  -c random_page_cost=1.1 \
  -c effective_io_concurrency=200 \
  -c autovacuum_vacuum_scale_factor=0.02 \
  -c autovacuum_vacuum_threshold=50 \
  -c autovacuum_naptime=10s \
  -c autovacuum_analyze_scale_factor=0.05 \
  -c autovacuum_analyze_threshold=5000 \
  -c autovacuum_vacuum_cost_limit=1000

for i in $(seq 1 40); do
  if docker exec argus-postgres pg_isready -U argus -d argus_forge >/dev/null 2>&1; then break; fi
  sleep 1
done
docker exec argus-postgres psql -U argus -d argus_forge -c "ALTER ROLE argus SET statement_timeout = '15s'; ALTER ROLE argus SET lock_timeout = '5s';"

# Size PgBouncer server pool close to DB core parallelism (2 vCPU) to curb LWLock/context-switch overhead.
docker run -d --name argus-pgbouncer --network argus-net --memory=512m --restart unless-stopped \
  -p 0.0.0.0:6432:5432 \
  -e DB_USER=argus \
  -e DB_PASSWORD=argus \
  -e DB_HOST=argus-postgres \
  -e DB_NAME=argus_forge \
  -e POOL_MODE=transaction \
  -e AUTH_TYPE=scram-sha-256 \
  -e MAX_CLIENT_CONN=400 \
  -e DEFAULT_POOL_SIZE=16 \
  -e RESERVE_POOL_SIZE=4 \
  -e RESERVE_POOL_TIMEOUT=2 \
  -e MAX_PREPARED_STATEMENTS=200 \
  -e SERVER_FAST_CLOSE=0 \
  -e IGNORE_STARTUP_PARAMETERS=extra_float_digits \
  -e ADMIN_USERS=postgres,argus \
  edoburu/pgbouncer:v1.26.1-p0

lscpu | grep -E 'Model name|CPU\(s\):' || true
docker exec argus-postgres psql -U argus -d argus_forge -t -A -c "SHOW synchronous_commit;" -c "SHOW fsync;" -c "SHOW wal_compression;" | tr '\n' ' '
echo ""
docker exec argus-postgres psql -U argus -d argus_forge -t -A -c "SELECT version();"
for c in argus-postgres argus-pgbouncer; do
  docker image inspect "$(docker inspect -f '{{.Image}}' $c)" --format "$c {{index .RepoDigests 0}}"
done
# Pre-create the fio file used by fault F8 so creation I/O never overlaps a test.
fio --name=prep --filename=/opt/argus/fio.dat --size=2G --rw=write --bs=1M --direct=1 --ioengine=libaio --numjobs=1 >/dev/null
