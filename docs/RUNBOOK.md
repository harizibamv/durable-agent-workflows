# Runbook

Commands assume the Compose stack and run from the repository root. `api` below means:

```bash
TOKEN=$(docker compose run --rm --no-deps -T api token -tenant TENANT -user YOU -roles admin)
api() { curl -sS -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' "$@"; }
B=http://localhost:18110/api/v1
```

In production, use a real token from the identity provider. The local issuer refuses to run there.

## First look

1. `docker compose ps` and `docker compose logs --since 15m worker-v1 worker-v2 scheduler`.
2. `api $B/runs/RUN_ID/timeline` shows everything that happened to one run. It contains no payloads.
3. `docker compose run --rm --no-deps -T api versions` shows versions and their open runs.
4. SQL, if you need it: `docker compose exec postgres psql -U postgres durable`. Never change `runs`, `effects` or
   `waits` by hand; use the API. The journal refuses updates.

Killing or restarting any process is always safe. Runs continue on another worker after the lease (30 s).

## EffectEscalated

**Meaning:** the engine cannot tell whether an external action happened, and a retry could repeat it. The run stops.

1. Find the runs: `api "$B/runs?status=escalated"`, then `api $B/runs/RUN_ID` for the effect's `idempotency_key`,
   `command_no` and `last_error`.
2. Ask the provider about that key. For `send_payout`, check the bank statement for the settlement reference.
3. Record the answer. **This moves money if you are wrong, so have a second person check it.**
   - It happened: `api -d '{"outcome":"succeeded","receipt":{"txn_ref":"...","amount_paise":1850000},"reason":"..."}' $B/runs/RUN_ID/effects/N/resolve`
   - It did not: `api -d '{"outcome":"not_executed","reason":"..."}' $B/runs/RUN_ID/effects/N/resolve`. The engine
     sends the request again with the same key.

If `last_error` says the key was used for a different request, two different payouts share a settlement ID. Do not
resolve it until you know why.

## RunsBlocked

**Meaning:** see `error.code` on the run.

- `non_deterministic`: deployed code does not match the history. Nothing was changed. Deploy the old code for that
  version again, or add a `durable.Version` gate, then `api -X POST $B/runs/RUN_ID/unblock`.
- `workflow_bug`: the workflow panicked. Fix, deploy, unblock.
- `worker_crashes`: workers died 10 times in a row on this run. Look for out-of-memory kills, fix, unblock.

If many runs block just after a deployment, roll it back first.

## RunsWithoutWorkers

**Meaning:** open runs belong to a version that no live worker serves. They are safe but cannot continue.
Start workers for that version (`DURABLE_WORKER__VERSIONS`). Remove a version only when `versions` shows it as
draining with 0 open runs.

## PickupSlow

**Meaning:** due runs wait for a free worker. A large approval burst causes this and it clears by itself.

1. `durable_worker_slots_busy` near the limit: add workers. Each needs up to 25 database connections, so check the sum
   of all pools against `max_connections` first (the comment in `compose.yaml` shows the budget).
2. Slots free but pickup slow: look at the database (`StoreWritesSlow`) and at worker logs for `claim failed`.
3. No workers at all: see `RunsWithoutWorkers`.

## StoreWritesSlow

1. `SELECT pid, state, wait_event_type, wait_event, left(query, 80) FROM pg_stat_activity WHERE state <> 'idle';`
2. `WALSync` or `IO` waits: the disk is the limit. Fewer worker slots help more than additional ones.
3. `Lock` waits: look for a long transaction and end it with `pg_terminate_backend(pid)`. That is safe here.
4. Check that autovacuum keeps up: `SELECT relname, n_dead_tup FROM pg_stat_user_tables ORDER BY 2 DESC LIMIT 5;`

## LeasesExpiring

**Meaning:** workers stop without releasing their runs, or cannot send heartbeats. Look for crashes, CPU starvation
and database connection errors. Money is safe: old owners cannot write, and payouts keep their keys.

## OutboxStuck

Events are kept in PostgreSQL until Redis accepts them, so nothing is lost, but approvers are not notified.
Check Redis (`docker compose exec redis redis-cli ping`) and the scheduler log. Redis can be replaced with an empty
one: queued notifications are lost, workflows are not affected.

## JobsFailing

- `outbox:event`: the notifier refuses events. After 10 attempts Asynq archives the task; it can be run again with
  the `asynq` command-line tool.
- `maintenance:retention`: archiving or cleanup failed. Nothing is dropped until its archive has been written and read
  back. Check object storage.

## JournalPartitionMissing

Events landed in `journal_default` because no weekly partition existed, so the `jobs` process has not run for about
a month, or a clock is wrong. The data is safe and readable. Fix the cause. Moving the rows needs a maintenance
window: detach the default partition, create the weekly ones, and copy the rows as the table owner.

## SchedulerDown

Without a scheduler, timers do not fire, crashed runs are not reclaimed and events are not sent. Start one. Several
may run at once. Late timers fire as soon as it is back.

## Deploying a new workflow version

1. Add the new version beside the old one. Do not edit a version that has open runs, except through a gate.
2. Deploy workers for the new version. Nothing changes yet.
3. `docker compose run --rm --no-deps -T api activate settlement_payout 2`. New runs use it.
4. To go back, activate the old version. Runs already started stay on the version they have.
5. Retire the old workers when `versions` shows 0 open runs for them.

## Restoring the database

PostgreSQL is the only store that must be backed up, with point-in-time recovery. **After restoring to an earlier
time, stop all workers first:** the bank may have paid settlements that the database no longer knows about. While the
bank still remembers its keys (24 h here), the engine finds those payouts by key and does not repeat them. Beyond
that, compare the bank statement with `effects` before starting workers.

Object storage holds payloads over 8 KB and archives. A run whose payload is missing cannot continue.
