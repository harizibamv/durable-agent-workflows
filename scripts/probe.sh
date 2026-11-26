#!/usr/bin/env bash
# Control for the load tests: commit latency of a separate, almost idle PostgreSQL (20 small commits/s, 2 minutes).
# If this is slow too, the computer is the cause and not the engine. Usage: scripts/probe.sh LABEL
set -euo pipefail
export MSYS_NO_PATHCONV=1
name=dawf-probe
trap 'docker rm -fv $name >/dev/null 2>&1' EXIT
docker run -d --name $name --memory 512m -e POSTGRES_PASSWORD=probe postgres:18-alpine >/dev/null
until docker exec $name pg_isready -q -h 127.0.0.1 -U postgres; do sleep 1; done
docker exec $name psql -q -h 127.0.0.1 -U postgres -c 'CREATE TABLE p (id bigserial PRIMARY KEY, x text)'
echo "INSERT INTO p (x) VALUES (repeat('x', 400));" | docker exec -i $name sh -c 'cat > /tmp/p.sql'
docker exec -w /tmp $name pgbench -h 127.0.0.1 -U postgres -n -f p.sql -c 2 -R 20 -T 120 -l postgres >/dev/null 2>&1
docker exec $name sh -c "cat /tmp/pgbench_log.* | awk '{print (\$3-\$7)/1000}' | sort -n" |
  awk -v l="${1:-probe}" '{a[NR]=$1} END {printf "%-30s n=%d p50=%.1fms p95=%.1fms p99=%.1fms max=%.1fms\n", l, NR, a[int(NR*.5)], a[int(NR*.95)], a[int(NR*.99)], a[NR]}'
