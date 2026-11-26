# Progress

State on 2026-12-29. All milestones of `PROMPT.md` are built. Measured results are in [RESULTS.md](RESULTS.md).

## Works, with tests

Workflow library, engine, payout workflow (v1 and v2), HTTP API, background job handlers, fake bank/OCR/accounting/notifier,
Compose stack, demo, CI configuration, runbook and load generator.

| Rule | Tests (`TestR<n>_...`) |
|---|---|
| R1 | `durable/`: committed step, crash at any write. `tests/integration/engine_test.go`: worker loses its lease mid-step |
| R2 | `durable/`: lost replies, no guarantees, expired key, earlier run. `tests/integration/payout_test.go`: same against the fake bank, live fork |
| R3 | `engine_test.go`: all 11 fenced operations with an old token. `tests/failure/`: worker paused past its lease at 7 points |
| R4 | `durable/`: changed code, any history prefix (property test). `engine_test.go`: mismatch blocks and writes nothing |
| R5 | `engine_test.go`: 50 waiting runs, 2 slots |
| R6 | `engine_test.go`: 1,000 signal and timer races |
| R7 | `engine_test.go`: append-only. `payout_test.go`: sandboxed fork |
| R8 | `payout_test.go`: v1 run finishes after v2 is active |

Other tests: `go test ./...` (configuration, tokens, shutdown order, library), `tests/integration/api_test.go` (roles,
tenant isolation, OpenAPI matches the routes) and `scripts/demo.sh` (the whole stack).
Commands are in the README.

## Not done or not verified

- The Clerk verifier and the Anthropic provider compile but have never run against the real services.
- CI had not run when this was written.
- Old payload objects are not deleted. A bucket lifecycle rule is needed.
- The observability profile (Prometheus and Jaeger) was not started. `promtool` accepts the configuration and rules.
