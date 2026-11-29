#!/usr/bin/env bash
# Raises the start rate step by step on one fresh Compose stack, to find where it stops keeping up.
# Usage: scripts/loadsteps.sh [seconds per step] [rates...]. It DELETES the local Compose data first.
set -euo pipefail
cd "$(dirname "$0")/.."
# The limit per user (200/s by default) is raised, or the higher steps would only measure the limiter.
export MSYS_NO_PATHCONV=1 TRACE_SAMPLE_RATIO=0.05 RATE_LIMIT_PER_SECOND=100000 RATE_LIMIT_BURST=100000
seconds=${1:-20}
shift || true
rates=("$@")
[ ${#rates[@]} -gt 0 ] || rates=(10 25 50 100 200 400 800)

docker compose --profile loadtest build -q 2>/dev/null
docker compose --profile demo --profile loadtest down -v --remove-orphans >/dev/null 2>&1
docker compose up -d --wait >/dev/null 2>&1
echo "commit $(git rev-parse --short HEAD), $(docker info --format '{{.NCPU}} CPUs, {{.MemTotal}} bytes for Docker {{.ServerVersion}}')"
echo "other running containers: $(docker ps --format '{{.Names}}' | grep -vc '^durable-agent-workflows' || true)"
for rate in "${rates[@]}"; do
  echo "=== $rate starts/s for ${seconds}s"
  docker compose --profile loadtest run --rm --no-deps -T loadtest starts -rate "$rate" -duration "${seconds}s" 2>/dev/null &
  pid=$!
  sleep $((seconds * 3 / 4)) # sample CPU and memory while the load is still running
  docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' | grep -E '^durable-agent-workflows-(api|postgres|worker-v1)' | sort
  wait $pid
done
