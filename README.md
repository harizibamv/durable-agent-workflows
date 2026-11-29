# Durable Agent Workflows

A workflow engine in Go that lets ordinary functions survive crashes, deployments and days of waiting. The first use
case is a food-delivery platform's weekly settlement: read the invoice, let a language model audit it, wait up to
24 hours for finance to approve, pay the restaurant **once**, and update accounting.

**Contents:** [Problem](#-the-problem) · [Architecture](#-system-architecture--design) · [Benchmarks](#-performance-benchmarks--results) ·
[Trade-offs](#-engineering-trade-offs) · [Quick start](#-quick-start) · [API](#-api) · [Testing](#-testing--load-testing) · [Limits](#-known-limits)

## 🎯 The Problem

A plain worker keeps its progress in memory. If it dies after the bank accepted a payout but before it saved the
receipt, a restart either pays twice or loses track of the money. If it waits a day for approval, it holds a process for
a day, and a deployment kills it.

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

### Sizing it before building it

| Question | Arithmetic | What it changed |
|---|---|---|
| How fast do payouts arrive? | 250,000 in 4 hours = 17.4/s | Design for 50/s, about 3 times the average |
| How many database writes is that? | 13 write transactions per payout, not one per step: 50 × 13 = 650/s | The database, not the workers, is the resource to protect |
| Can 10,000 approvals start within 2 s? | 10,000 × 5 commits = 50,000; a bare PostgreSQL probe peaked at 2,935/s, so at least 17 s | Predicted to miss the target, and it did |
| What do 250,000 waiting payouts cost? | Held in memory: 250,000 parked goroutines. As rows: storage only | A waiting payout ends its goroutine |

The full calculations are in [docs/DESIGN.md](docs/DESIGN.md#2-capacity-arithmetic).

## 🏗 System Architecture & Design

### High-Level Overview

All parts are one binary with different modes. PostgreSQL is the only source of truth; everything in Redis can be lost.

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

### ⏳ Waiting for Approval Without Holding a Worker

```mermaid
sequenceDiagram
    participant W as Worker
    participant P as PostgreSQL
    participant A as API
    participant F as Finance
    W->>P: save the wait and its 24 h timer, release the lease
    Note over W,P: No goroutine, connection or worker slot is held
    F->>A: approve (signal_id)
    A->>P: lock the run, resolve the wait, cancel the timer
    W->>P: claim the run and replay recorded results
    Note over W: Continues after the wait
```

### 💸 Crash After the Bank Accepted the Money

```mermaid
sequenceDiagram
    participant W1 as Worker 1
    participant P as PostgreSQL
    participant B as Bank
    participant W2 as Worker 2
    W1->>P: save the intent and key K
    W1->>B: pay, key K
    B-->>W1: accepted
    Note over W1: Killed before saving the receipt
    Note over P: The lease expires
    W2->>P: claim, replay, find the open intent
    W2->>B: what happened to key K?
    B-->>W2: succeeded, here is the reference
    W2->>P: save the receipt and continue
```

### 🔒 A Paused Worker Comes Back Too Late

```mermaid
sequenceDiagram
    participant W1 as Worker 1 (token 1)
    participant P as PostgreSQL
    participant W2 as Worker 2 (token 2)
    W1->>P: claim, token 1
    Note over W1: Paused longer than its lease
    W2->>P: claim, token 2
    W2->>P: write with token 2: accepted
    W1--xP: write with token 1: refused
```

### 🔁 Life of a Side Effect

```mermaid
stateDiagram-v2
    [*] --> Pending: save intent and key
    Pending --> Succeeded: clear success
    Pending --> Rejected: clear rejection
    Pending --> Unknown: timeout or crash
    Unknown --> Succeeded: the bank finds it
    Unknown --> Pending: not found, and the bank honours keys
    Unknown --> Escalated: not safe to retry
    Escalated --> Succeeded: a person confirms
    Escalated --> Pending: a person says it never ran
```

### 🗄 Database Design

```mermaid
erDiagram
    workflows ||--|{ runs : "has"
    runs ||--o{ runs : "forked from"
    runs ||--|{ journal : "append-only history"
    runs ||--o{ waits : "signals and timers"
    runs ||--o{ signals : "received"
    runs ||--o{ effects : "side effects"
    runs ||--o| snapshots : "folded results"
    workflows {
        text tenant_id PK
        text workflow_id PK
        uuid current_run_id
    }
    runs {
        uuid id PK
        text status
        int code_version
        bigint fencing_token
        timestamptz lease_expires_at
    }
    journal {
        uuid run_id PK
        bigint seq PK
        text type
        bigint token
    }
    effects {
        uuid run_id PK
        int command_no PK
        text idem_key
        text state
    }
```

`workflow_versions`, `workers` and `outbox` stand alone. The journal is partitioned by week, and a trigger rejects updates and deletes.

## 📊 Performance Benchmarks & Results

Measured on one laptop (Ryzen 7 6800H, Docker with 7.4 GB) that was also running 20 to 33 unrelated containers.
Conditions, method and raw output are in [docs/RESULTS.md](docs/RESULTS.md). `~` marks values estimated from histograms.

### Correctness Under Failure

| Test | Result |
|---|---|
| 1,000 random schedules with real worker processes | 1,795 kills, **0 duplicate and 0 missing payouts** |
| Worker paused past its lease, at 7 different points | **7 of 7** late writes refused |
| 1,000 races between a signal and a timer | **Exactly one winner** every time |

### Finding the Breaking Point

One worker process, 20 seconds per step. No request failed at any step.

| Payouts started per second | Pickup p50 | Pickup p99 | Step commit p99 | `POST` p99 | Keeps up? |
|---|---|---|---|---|---|
| 10 | 56 ms | 599 ms | ~10 ms | 165 ms | Yes |
| 25 | 63 ms | 794 ms | ~42 ms | 313 ms | Yes |
| **50 (design load)** | 60 ms | **414 ms** | **~25 ms** | 325 ms | Yes |
| 100 | 60 ms | 551 ms | ~10 ms | 445 ms | Yes |
| 200 | 86 ms | 481 ms | ~74 ms | 85 ms | Yes |
| **400** | 80 ms | **451 ms** | ~33 ms | 240 ms | **Yes, 8 times the design load** |
| 600 | 2.44 s | 3.96 s | ~33 ms | 260 ms | No, a queue builds up |
| 800 | 6.70 s | 11.07 s | ~26 ms | 89 ms | No |

One worker stops keeping up **between 400 and 600 starts per second**. Beyond that nothing is lost: payouts wait in the
database and are finished late.

### Adding a Second Worker at 800 per Second

| Metric | 1 worker | 2 workers | Change |
|---|---|---|---|
| Pickup p50 | 11.45 s | **2.41 s** | 4.7 times faster |
| Pickup p99 | 18.21 s | **3.57 s** | 5.1 times faster |
| All 16,000 at the approval wait after | 39 s | **24 s** | 38% less time |

An earlier run with one worker took 31 s with a pickup p99 of 11.07 s, so part of this change is noise.

### Sustained Load and Scale

| Test | Result | Target |
|---|---|---|
| 50 starts/s for 10 minutes | **30,000 of 30,000** reached the approval wait | all |
| Step commit p99 in that run | **~31 ms** | 50 ms, met |
| Pickup p99 in that run | **354 ms** | 2 s, met |
| 250,000 waiting payouts | 661 MB of database, 11 to 23 MB of memory per worker | none |
| 10,000 approved at once | All completed in 47 s, but pickup p99 **31.9 s** | 2 s, **missed** |
| Resuming after 1,000 recorded steps | p50 18 ms | none |

### Before and After: One Fix Found by Load Testing

The API caches how many payouts a tenant has open. When the cached number expired, every request in flight counted again.
Now one request counts and the others use the old value. Same database, same load (200/s), only the API swapped, 3 rounds:

| Metric | Before | After | Change |
|---|---|---|---|
| Count queries per 20 s, by round | 12, 13, 28 | **2, 2, 2** | 89% fewer |
| Database time spent counting, all rounds | 2,458 ms | **261 ms** | 89% less |
| `POST` p99, by round | 19, 160, 420 ms | 57, 189, 90 ms | **No clear difference** |

The fix removes wasted database work, and the waste grows when the database is slow. It did not measurably change latency at this load.

### What the Numbers Say

1. **Payments are safe under crashes.** This is the main goal, and the test most likely to disprove it did not.
2. **There is room above the design load.** One worker handles 8 times 50/s for short periods.
3. **Waiting is nearly free.** 250,000 waiting payouts cost disk space, not workers.
4. **A mass approval is the weak spot.** Each payout needs about 5 commits after approval, so the database sets the pace.

## 🔧 Engineering Trade-offs

### Trade-Off #1: Replay Instead of a State Machine

**Decision:** Save each step's result in an append-only journal, and run the function again from the top after a crash.

**Reasoning**
- Workflows stay ordinary Go functions that are easy to read.
- The journal is also a complete audit trail.

**Trade-offs**
- Workflow code must be deterministic. A mismatch stops the run and changes nothing.
- Very long workflows get slower, because every wake-up replays from the top.

---

### Trade-Off #2: PostgreSQL as the Queue

**Decision:** Workers claim runs directly from PostgreSQL. Redis handles only notifications, clean-up and rate limits.

**Reasoning**
- The claim, the lease and the state change commit together, so they cannot disagree.
- Payouts continue while Redis is down.

**Trade-offs**
- One PostgreSQL primary limits throughput, as the burst test shows.
- Workers poll, which adds a short delay.

---

### Trade-Off #3: Fencing Tokens, Not Only Leases

**Decision:** Every claim raises a token, and every write must present the current one.

**Reasoning**
- A lease alone is not safe: a paused worker does not know that its lease ran out.
- Safety does not depend on clocks being right.

**Trade-offs**
- Every write first updates the run row, which costs one more statement.

---

### Trade-Off #4: Save the Intent, Then Pay, Then Save the Receipt

**Decision:** Record the intent and an idempotency key before calling the bank. After a crash, ask the bank what happened.

**Reasoning**
- The bank and the database cannot commit together, so there is always a moment when the outcome is unknown.
- The saved key makes that moment recoverable.

**Trade-offs**
- Two commits per payment instead of one.
- It relies on the bank honouring its documented keys. If the bank supports neither keys nor lookup, a person decides.

---

### Trade-Off #5: The Key Belongs to the Settlement, Not the Run

**Decision:** The idempotency key is built from the tenant, the workflow and the step, never from the run.

**Reasoning**
- A run can be forked to replay it with changes. With a key per run, a fork could pay again.

**Trade-offs**
- Paying the same settlement a second time on purpose needs a new workflow.

---

### Trade-Off #6: End the Goroutine While Waiting

**Decision:** A waiting payout is only rows in the database. Its goroutine ends and its worker slot is freed.

**Reasoning**
- Approval can take a day, and deployments happen during that time.
- 250,000 waiting payouts need no worker memory.

**Trade-offs**
- Waking up costs a claim and a replay. That is cheap for one payout and expensive for 10,000 at once.

---

### Trade-Off #7: Lock the Run Row First

**Decision:** Signals, timers and cancellation all lock the run row before anything else.

**Reasoning**
- If an approval and the 24-hour timeout arrive together, exactly one must win.
- One lock order means no deadlocks between them.

**Trade-offs**
- Events for the same run are handled one at a time. Different runs do not affect each other.

---

### Trade-Off #8: Pin Runs to a Code Version

**Decision:** A payout started on version 1 finishes on version 1.

**Reasoning**
- Changing code under a half-finished payout would break its replay.

**Trade-offs**
- Old workers must keep running until their payouts finish. An alert fires if a version has open runs and no worker.

## 🤖 Product Decision: The Model Only Advises

**Decision:** The language model comments on the invoice. It never sets the amount or the beneficiary.

**Reasoning:** An invoice is text from outside and may contain instructions meant to fool the model. The answer is
validated, a person approves, and that person cannot be the one who started the payout. Each run has a token and cost limit.

**Trade-off:** Less automation, in exchange for a mistake by the model never moving money.

## 🚀 Quick Start

Needs Docker with about 4 GB of free memory, `bash` and `curl`. No paid account is needed: the real language model is
used only if you set both `LLM_PROVIDER=anthropic` and `ANTHROPIC_API_KEY`.

```bash
docker compose up -d --wait     # the whole system, with fake bank, OCR, accounting and language model
bash scripts/demo.sh            # pays Rs 18,500 through a wait, a deployment and a crash
docker compose --profile demo down
```

The demo stops all workers during the wait, deploys version 2 while version 1 waits, kills a worker right after the
bank accepted the money, and shows that the bank's ledger still has exactly one payout.

For Prometheus (<http://localhost:18130>) and Jaeger (<http://localhost:18131>):

```bash
OTLP_ENDPOINT=http://jaeger:4318 docker compose --profile observability up -d
```

### Technology Stack

| Part | Choice |
|---|---|
| Language and HTTP | Go 1.27, Echo v5 |
| Database | PostgreSQL 18 with hand-written SQL (pgx), tern migrations |
| Background jobs and rate limits | Redis 8, Asynq |
| Large payloads | S3-compatible storage |
| Identity | JWT from a local issuer, or Clerk |
| Observability | OpenTelemetry, Prometheus, Jaeger, zerolog |
| Tests | testify, Testcontainers, a load generator in Go |

## 🔌 API

The full reference is at <http://localhost:18110/docs> while the stack runs.

| Method and path | Purpose | Role |
|---|---|---|
| `POST /api/v1/workflows` | Start a payout. Repeating the same request returns the same run | `operator` |
| `GET /api/v1/runs`, `/runs/{id}` | List and inspect | `viewer` |
| `GET /api/v1/runs/{id}/history`, `/timeline` | Full history, as events or readable text | `viewer` |
| `POST /api/v1/runs/{id}/signals` | Send a signal such as `finance.approved` | per signal |
| `POST /api/v1/runs/{id}/cancel` | Request cancellation | `operator` |
| `POST /api/v1/runs/{id}/fork` | Replay from a chosen step, without real side effects by default | `operator` |
| `POST /api/v1/runs/{id}/effects/{command_no}/resolve` | Record a person's decision on an unclear payment | `admin` |
| `POST /api/v1/runs/{id}/unblock` | Retry a blocked run after a fix | `admin` |

## 🧪 Testing & Load Testing

From `apps/backend`, with [Task](https://taskfile.dev):

| Command | Purpose |
|---|---|
| `task check` | Format, vet, lint, build, unit tests, vulnerability scan |
| `task test:integration` | Real PostgreSQL and Redis |
| `task test:race` | The same with the race detector |
| `task test:failure` | Kill and pause real workers |

From the repository root. These **delete the local Compose data first**:

| Command | Purpose |
|---|---|
| `bash scripts/loadsteps.sh` | Raise the load from 10 to 800 starts/s, about 3 minutes |
| `bash scripts/loadtest.sh starts` | 50 starts/s for 10 minutes |
| `bash scripts/loadtest.sh waiting` | 250,000 waiting, then 10,000 approved at once |
| `bash scripts/loadtest.sh recovery` | Resume short and long histories |

Each rule R1 to R8 in the design has a test with its ID in the name; [docs/PROGRESS.md](docs/PROGRESS.md) lists them.

### Project Structure

```text
apps/backend/
  cmd/durable/         one binary, all modes
  cmd/loadtest/        load generator
  durable/             public workflow library
  internal/engine/     worker, scheduler, replay
  internal/workflows/  settlement_payout v1 and v2
docs/                  design, results, progress, runbook
scripts/               demo and load tests
compose.yaml           the whole system
```

## 🛡 Security

- Tenant and user come only from the verified token. Every query is scoped by tenant, with row-level security as a second barrier.
- The person who starts a payout cannot approve it.
- Payloads, prompts and tokens are never logged.
- The local token issuer refuses to start in production.
- Requests are limited per user (200/s by default) and by size (1 MB).

Threats and defences are in [docs/DESIGN.md](docs/DESIGN.md#8-trust-boundaries-and-threats). Alerts, recovery and deployment are in [docs/RUNBOOK.md](docs/RUNBOOK.md).

## 🚧 Known Limits

- One PostgreSQL primary bounds throughput.
- At most one payout depends on the bank honouring its documented key and lookup behaviour.
- Tenants share workers, so one very busy tenant can delay others.
- The bank, OCR, accounting and notification systems are fakes. The Clerk and Anthropic integrations compile but have
  never been run against the real services.
- There is no cleanup of old payload objects; use a bucket lifecycle rule.
- For real payouts, consider [Temporal](https://temporal.io) first. It offers the same model with far more features and years of production
  use. This project shows how such an engine works.

## 🙏 Credits

The architecture is based on a series of diagrams on durable agent workflows by Akshay Shinde
(@ConsciousRide). They are not included here; the diagrams in this repository are my own.
The service started from the [go-boilerplate](LICENSE-go-boilerplate) project, used under its MIT licence.
