#!/usr/bin/env bash
# Runs one load test against a fresh Compose stack and records what else the computer was doing.
# Usage: scripts/loadtest.sh starts|waiting|recovery [flags]. It DELETES the local Compose data first.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1 TRACE_SAMPLE_RATIO=0.05
mem() { docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' | grep '^durable-agent-workflows' | sort; }

docker compose --profile loadtest build -q 2>/dev/null
docker compose --profile demo --profile loadtest down -v --remove-orphans >/dev/null 2>&1
docker compose up -d --wait >/dev/null 2>&1
echo "commit $(git rev-parse --short HEAD), $(docker info --format '{{.NCPU}} CPUs, {{.MemTotal}} bytes for Docker {{.ServerVersion}}')"
echo "other running containers: $(docker ps --format '{{.Names}}' | grep -vc '^durable-agent-workflows' || true)"
docker compose --profile loadtest run --rm --no-deps -T loadtest "$@" &
pid=$!
# Sample memory and CPU once a minute while the test runs.
while kill -0 $pid 2>/dev/null; do
  for _ in $(seq 60); do kill -0 $pid 2>/dev/null || break; sleep 1; done
  kill -0 $pid 2>/dev/null && { echo "--- containers at $(date -u +%T)"; mem; }
done
wait $pid
echo "--- containers at the end"; mem
