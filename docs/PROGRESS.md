# Progress

State on 2026-12-29. The design is approved. **The project is not finished**: see "Not done".

## Works, with tests

Workflow library, engine, payout workflow (v1 and v2), HTTP API, background job handlers, fake bank/OCR/accounting/notifier.

| Rule | Tests (`TestR<n>_...`) |
|---|---|
| R1 | `durable/`: committed step, crash at any write. `tests/integration/engine_test.go`: worker loses its lease mid-step |
| R2 | `durable/`: lost replies, no guarantees, expired key, earlier run. `tests/integration/payout_test.go`: same against the fake bank, live fork |
| R3 | `engine_test.go`: all 11 fenced operations with an old token |
| R4 | `durable/`: changed code, any history prefix (property test). `engine_test.go`: mismatch blocks and writes nothing |
| R5 | `engine_test.go`: 50 waiting runs, 2 slots |
| R6 | `engine_test.go`: 1,000 signal and timer races |
| R7 | `engine_test.go`: append-only. `payout_test.go`: sandboxed fork |
| R8 | `payout_test.go`: v1 run finishes after v2 is active |

Run from `apps/backend`: `go test ./...` and `go test -tags integration ./tests/integration` (needs Docker).

## Not done

- Kill tests with real processes (1,000 seeds). `internal/lib/failpoint` exists but no test uses it yet.
- Load tests and `docs/RESULTS.md`. There are no measured performance results.
- Taskfile, golangci-lint config, CI, Dockerfile, `compose.yaml`, `.env.sample`, demo script, README, `docs/RUNBOOK.md`.
- `golangci-lint`, the race detector and `govulncheck` have not been run on this code.
- `cmd/durable` compiles, but no mode has been started. S3 storage, the Clerk verifier and the Anthropic provider are untested.
- Unit tests for config, server shutdown order and auth.

## Where the code differs from `docs/DESIGN.md` (the document still needs updating)

- Timers are rows in `waits`. There is no `artifacts` table. `OnFailure` replaces `WithCompensation`.
- Outbox types are `signal.requested.v1` and `run.cancelled.v1`. Runs have a `queue`. Snapshots are taken every 50 commands only.
- Row-level security is enabled, not forced, because the service roles do not own the tables.
- A side effect also checks for an earlier run of the workflow that used the same key, so a live fork cannot pay again.
