#!/usr/bin/env bash
# Pays one restaurant Rs 18,500 while things go wrong: no workers, a deployment and a crash right after the bank paid.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1 # keeps Git Bash from rewriting container paths
export COMPOSE_PROGRESS=quiet
export WORKER_LEASE=6s WORKER_HEARTBEAT=2s # recover faster than the default 30 s
api=http://localhost:18110/api/v1
id="settlement-$(date +%s)"

say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
durable() { docker compose run --rm --no-deps -T api "$@" 2>/dev/null; }
token() { durable token -tenant demo -user "$1" -roles "$2"; }
call() { curl -fsS -H "Authorization: Bearer $1" -H 'Content-Type: application/json' "${@:2}"; }
status() { call "$operator" "$api/runs/$run" | sed -E 's/.*"code_version":[0-9]+,"status":"([a-z]+)".*/\1/'; }
until_status() {
  for _ in $(seq 120); do [ "$(status)" = "$1" ] && return; sleep 0.5; done
  echo "the run did not become $1; it is $(status)" >&2; exit 1
}
ledger() { curl -fsS "http://localhost:18120/bank/ledger?reference=$id"; }

say "Starting the system with version 1 workers only"
docker compose --profile demo build -q
docker compose up -d --wait postgres redis s3 fakes api scheduler jobs worker-v1
docker compose stop worker-v2 >/dev/null 2>&1
durable activate settlement_payout 1
operator=$(token olivia operator)
approver=$(token farah finance_approver)

say "1. Olivia starts a payout of Rs 18,500 ($id)"
body='{"workflow":"settlement_payout","workflow_id":"'$id'","input":{"restaurant_id":"rest_123","amount_paise":1850000,
"beneficiary_ref":"ben_456","period_start":"2026-12-21","invoice_text":"Orders: 20000.00\nCommission: -1500.00\nTOTAL: 18500.00"}}'
run=$(call "$operator" -d "$body" "$api/workflows" | sed -E 's/.*"run":\{"id":"([^"]+)".*/\1/')
echo "run $run"
until_status waiting

say "2. It waits for approval. All workers stop, and the run holds nothing"
docker compose stop worker-v1
echo "status: $(status)"

say "3. Version 2 is deployed while version 1 waits"
docker compose up -d --wait --no-deps worker-v2
durable activate settlement_payout 2
durable versions

say "4. Olivia may not approve a payout that Olivia started. Farah may"
approval='{"name":"finance.approved","signal_id":"'$id'-approval","payload":{"approved":true}}'
curl -sS -w '\nHTTP %{http_code}\n' -H "Authorization: Bearer $operator" -H 'Content-Type: application/json' \
  -d "$approval" "$api/runs/$run/signals" | tail -1 | sed 's/^/Olivia: /'
echo "Farah: $(call "$approver" -d "$approval" "$api/runs/$run/signals")"
sleep 2
echo "status with only version 2 workers: $(status) (version 2 does not touch it)"

say "5. A version 1 worker pays, and is killed before it can record the receipt"
docker compose --profile demo up --no-deps --no-log-prefix worker-crash 2>&1 | grep -E 'worker started|exited' || true
echo "bank ledger: $(ledger)"
echo "status: $(status)"

say "6. A healthy version 1 worker takes over, asks the bank, and does not pay again"
docker compose up -d --wait --no-deps worker-v1
until_status completed
call "$operator" "$api/runs/$run/timeline"

say "Result"
paid=$(ledger)
echo "bank ledger: $paid"
[ "$(grep -o '"kind":"payout"' <<<"$paid" | wc -l)" -eq 1 ] || { echo "FAILED: expected exactly one payout" >&2; exit 1; }
echo "OK: one payout of Rs 18,500. Stop the system with: docker compose --profile demo down"
