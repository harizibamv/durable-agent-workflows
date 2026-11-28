# Durable Agent Workflows

A workflow engine in Go that lets ordinary functions survive crashes, deployments and days of waiting. The first use
case is a food-delivery platform's weekly settlement: read the invoice, let a language model audit it, wait up to
24 hours for finance to approve, pay the restaurant **once**, and update accounting.

## The problem

A plain worker keeps progress in memory. If it dies after the bank accepted a payout but before it saved the receipt,
a restart either pays twice or loses track of the money. If it waits a day for approval, it holds a process for a day,
and a deployment kills it.

Here every finished step is recorded in PostgreSQL. After a crash another worker runs the function again from the top,
gets recorded results instead of repeating work, and continues at the first unfinished step.

```go
func settlement(ctx *durable.Context, in SettlementInput) (SettlementResult, error) {
    invoice, err := durable.Step(ctx, "parse_invoice", parse, in.InvoiceText)
    // ...
    approval, err := durable.WaitSignal[Approval](ctx, "finance.approved", 24*time.Hour) // holds no worker
    // ...
    receipt, err := durable.SideEffect(ctx, "send_payout", bank, payout) // at most once
    durable.OnFailure(ctx, "reverse_payout", bankReversal, reversal)     // undo if a later step fails for good
    // ...
}
```

## Quick start

Needs Docker with about 4 GB of free memory, `bash` and `curl`.

```bash
docker compose up -d --wait     # the whole system, with fake bank, OCR, accounting and language model
bash scripts/demo.sh            # pays Rs 18,500 through a wait, a deployment and a crash
docker compose --profile demo down
```

The demo stops all workers during the wait, deploys version 2 while version 1 waits, kills a worker right after the
bank accepted the money, and shows that the bank's ledger still has exactly one payout.

The API reference is at <http://localhost:18110/docs>. For Prometheus (18130) and
Jaeger (18131), run `OTLP_ENDPOINT=http://jaeger:4318 docker compose --profile observability up -d`. No paid account is needed: the real language model is used only if you set both `LLM_PROVIDER=anthropic`
and `ANTHROPIC_API_KEY`.

## Architecture

```mermaid
flowchart LR
    client([Operator or finance]) --> api[API]
    api --> pg[(PostgreSQL<br/>runs, journal, waits,<br/>effects, outbox)]
    api -. rate limits .-> redis[(Redis)]
    w1[Workers v1] --> pg
    w2[Workers v2] --> pg
    sched[Scheduler<br/>leases, timers, outbox] --> pg
    sched -. events .-> redis
    redis -.-> jobs[Jobs<br/>notify, archive, clean up]
    w1 & w2 --> ext[Bank, OCR, accounting,<br/>language model]
    w1 & w2 --> s3[(Object storage<br/>large payloads, archives)]
```

All parts are one binary with different modes. PostgreSQL is the only source of truth; everything in Redis can be lost.

## Main decisions

| Decision | Why |
|---|---|
| Replay with an append-only journal | Workflows stay plain Go. The cost is that workflow code must be deterministic; a mismatch stops the run and changes nothing |
| Fencing tokens checked in every write | A worker that was paused and wakes up later cannot damage a run that another worker took over |
| Store the intent, then call the bank with a key, then store the receipt | After a crash the engine asks the bank what happened. If the bank supports neither keys nor lookup, a person decides |
| The key belongs to the settlement, not the run | Even a fork that is allowed real payments cannot pay again |
| Signals and timers lock the run row first | In a race exactly one wins, and the other is recorded as ignored |
| Runs are pinned to a code version | Deployments do not touch waiting runs |
| The model only advises | Its answer is validated and never sets the amount or the beneficiary. Each run has a token and cost limit |

More detail, including alternatives and the comparison with Temporal, is in [docs/DESIGN.md](docs/DESIGN.md).

## Evidence

Measured on a busy laptop; conditions and raw output are in [docs/RESULTS.md](docs/RESULTS.md).

| Test | Result |
|---|---|
| 1,000 random schedules, 1,795 worker kills | 0 duplicate and 0 missing payouts |
| 50 starts/s for 10 minutes | 30,000 of 30,000; step commit p99 ~31 ms; pickup p99 354 ms |
| 250,000 waiting payouts | 661 MB of database; workers use 11 to 23 MB of memory each |
| 10,000 of them approved at once | All completed in 47 s; pickup p99 31.9 s, **far from the 2 s target**, limited by the database |
| Resuming after 1,000 recorded steps | p50 18 ms |

## Development

From `apps/backend`, with [Task](https://taskfile.dev):

| Command | Purpose |
|---|---|
| `task check` | Format, vet, lint, build, unit tests, vulnerability scan |
| `task test:integration` | Real PostgreSQL and Redis |
| `task test:race` | The same with the race detector |
| `task test:failure` | Kill and pause real workers |

Each rule R1 to R8 in the design has a test with its ID in the name; [docs/PROGRESS.md](docs/PROGRESS.md) lists them.
Operations are in [docs/RUNBOOK.md](docs/RUNBOOK.md).

## Known limits

- One PostgreSQL primary bounds throughput.
- At most one payout depends on the bank honouring its documented key and lookup behaviour.
- A run replays from the top on every wake-up, so workflows with thousands of steps get slower.
- Workflow code must be deterministic. The engine and a lint rule catch common mistakes, not all.
- Tenants share workers, so one very busy tenant can delay others.
- The bank, OCR, accounting and notification systems are fakes. The Clerk and Anthropic integrations compile but have
  never been run against the real services.
- There is no cleanup of old payload objects; use a bucket lifecycle rule.

## Credits

The architecture is based on a series of diagrams on durable agent workflows by Akshay Shinde
(@ConsciousRide). They are not included here; the diagrams in this repository are my own.
The service started from the [go-boilerplate](LICENSE-go-boilerplate) project, used under its MIT licence.
