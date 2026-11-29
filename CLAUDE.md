# Durable Agent Workflows

A durable workflow engine in Go. First use case: restaurant settlement payouts.
`PROMPT.md` is the brief, `docs/DESIGN.md` the design, `docs/PROGRESS.md` the current state.

**Status:** all milestones are built. `docs/PROGRESS.md` lists what is not verified, `docs/RESULTS.md` the measurements.

## Commands (run from `apps/backend`)

| Command | Purpose |
|---|---|
| `task check` | Format, vet, lint, build, unit tests, vulnerability scan |
| `task test:integration` | Tests against real PostgreSQL and Redis (needs Docker) |
| `task test:race` | Race detector |
| `task test:failure` | Kill tests and other failure tests |
| `task migrate` | Apply migrations |
| `docker compose up -d --wait` | Full stack, from the repository root |
| `bash scripts/demo.sh` | End-to-end demo, from the repository root |
| `bash scripts/loadtest.sh starts\|waiting\|recovery` | Load tests. Deletes the local Compose data first |
| `bash scripts/loadsteps.sh` | Raise the start rate until it falls behind. Deletes the local Compose data first |

Run independent checks in parallel, but give load and failure tests the machine to themselves.

## Layout

- `apps/backend/durable/`: public workflow library
- `apps/backend/internal/engine/`: worker, scheduler, replay
- `apps/backend/internal/workflows/`: workflow definitions, by version
- `apps/backend/cmd/durable/`: one binary with modes `api`, `worker`, `scheduler`, `jobs`, `migrate`, `fakes`

## Rules that must always hold

Each has a test named after its ID. Never delete, skip or weaken one.

- **R1** A committed step is never executed again during recovery.
- **R2** A payout reaches the bank at most once per workflow step, given a bank that honours idempotency keys. With
  neither keys nor lookup, stop for a human.
- **R3** The store rejects writes with an old fencing token.
- **R4** Replay of the same history takes the same path. A mismatch stops the workflow and changes nothing.
- **R5** A waiting workflow holds no goroutine, connection or worker slot.
- **R6** In a signal and timer race, exactly one wins. The other is recorded and ignored.
- **R7** History is append-only. Forks are new runs linked to a parent, with no real side effects unless allowed.
- **R8** Workflows started on v1 finish correctly after v2 is deployed.

## Conventions

- Handlers are thin, services hold business rules, repositories hold hand-written SQL.
- PostgreSQL is the source of truth. Redis holds only losable data. Use the outbox to trigger work.
- Lock the run row before touching its waits, signals, timers or effects.
- Never hold a database connection during an external call.
- `tenant_id` and `user_id` come from the verified identity, never the request body. Every query is tenant-scoped.
- Money is integer paise. Times are UTC.
- Inject the clock, IDs and randomness. Do not sleep in tests.
- Every network call has a timeout. Every queue, pool, retry and payload has a limit.
- Never log secrets, tokens, prompts, payloads or personal data.
- Check current library docs before using an API. Pin versions.

## Boundaries

- Never call the real Anthropic API without telling the user first.
- Ask before installing any tool.
- Compose project `durable-agent-workflows`, host ports 18100 to 18199 only. Stop only what you started.
- Commit locally at each milestone. Do not push.
- Never mix design targets with measured results.
- Do not use any real food-delivery company's name or branding in code, data or docs.
- `docs/architecture/*.jpg` is third-party work by Akshay Shinde (@ConsciousRide). Keep it out of git and credit it.
