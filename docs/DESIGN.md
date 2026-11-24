# Durable Agent Workflows: design

Status: **awaiting approval**. Date: 2026-12-28. No product code exists yet.

Number labels used throughout:

- **Target**: a design goal for a real cluster, supported by arithmetic.
- **Measured**: produced on the development laptop, with the command recorded.
- **Estimate**: arithmetic that has not been tested.

---

## 1. Requirements and non-goals

A Go library and service that runs multi-step workflows durably. A workflow survives crashes and
deployments, waits for days without holding a worker, and never repeats a committed step.

First workflow, `settlement_payout`:

1. `parse_invoice` (OCR, step)
2. `audit_invoice` (LLM, step)
3. wait up to 24 h for the `finance.approved` signal
4. `send_payout` (bank, side effect)
5. `notify_accounting` (accounting system, side effect)

The rules R1 to R8 in `PROMPT.md` section 5 are the acceptance criteria. Section 13 maps each to its tests.

**Non-goals:** child workflows across services, cross-region replication, a visual editor, workflows in
other languages, a frontend, Kubernetes or Terraform files.

**Also not supported, so nobody assumes it:**

- Parallel steps inside one workflow. Durable calls run one at a time.
- Exactly-once execution of an ordinary `Step`. A crash after the work but before the commit runs it again.
  Anything that must not repeat belongs in `SideEffect`.
- Fair scheduling between tenants. Work is claimed oldest first.

---

## 2. Capacity arithmetic

### 2.1 Checking the planning assumptions

| Assumption | Check | Result |
|---|---|---|
| 250,000 workflows in 4 h is about 17/s | 250,000 / 14,400 s = 17.4/s | Correct |
| Design for 50/s | 50 / 17.4 = 2.9 times the average | Reasonable headroom |
| 5 steps means about 250 commits/s | 50 x 5 = 250 | **Correct for steps, too low for the database** |
| Pickup within 2 s at p99 | Depends on arrival rate, see 2.3 | **Not reachable for a burst of 10,000** |

### 2.2 Database transactions per workflow

The happy path needs 13 write transactions, not 5:

| Phase | Transactions | Count |
|---|---|---|
| Before approval | start, claim, parse result, LLM budget reservation, audit result, register wait | 6 |
| After approval | signal, claim, payout intent, payout result, accounting intent, accounting result, complete | 7 |

- At 50 starts/s: 50 x 13 = **650 write transactions/s** if both phases overlap fully.
- At the 17.4/s average: about 226/s.
- Lease heartbeats are one batched statement per worker every 10 s, which is negligible.

**Measured, storage probe only, not this system:** a two-statement transaction shaped like a step commit
(guarded row update plus a 400-byte insert) on `postgres:18-alpine` in Docker Desktop with a 1 GB limit,
using `pgbench -c 16 -j 4 -T 10`.

| Load | p50 | p99 | Throughput |
|---|---|---|---|
| Fixed 250/s | 4.5 ms | 8.9 ms | 252/s |
| Unlimited | 5.5 ms (mean) | not recorded | 2,935/s |

So the 50 ms p99 commit target looks reachable locally, and 650/s is about 22% of the probe's ceiling. Real
step commits do more work, and the runs were only 10 s long, so the load test decides.

### 2.3 The 2-second pickup target

A workflow counts as picked up when a worker with a free slot claims it. Claiming early and queueing in
memory would improve the metric without starting the work, so workers never claim more than their free slots.

After pickup, a workflow needs about 5 more transactions. For 10,000 released at once:

- 10,000 x 5 = 50,000 transactions. At the probe's 2,935/s ceiling, that is at least **17 s** locally.
- Meeting 2 s would need about 25,000 transactions/s, beyond a comfortable single PostgreSQL primary.
- The largest burst that could finish claiming in 2 s locally is about 2 x 2,935 / 5 = **1,170 workflows**.

**Position:** 2 s at p99 is the target for steady arrival at 50/s. The 10,000 burst is measured and reported as
a full delay distribution. I expect it to miss 2 s.

Crash recovery is separate: a dead worker's run is reclaimed only after its 30 s lease expires.

### 2.4 Storage (estimates)

- About 13 journal rows per workflow at roughly 0.7 KB with index, plus run, wait, timer and effect rows:
  about 12 KB per workflow, or **3 GB per weekly cycle**.
- 250,000 waiting workflows hold about half their history: about **1.5 GB**.
- With 90 days of hot journal: about 13 cycles, or 39 GB.

### 2.5 LLM cost (estimate)

`claude-opus-5-6` lists at $4 per million input tokens and $20 per million output tokens (Anthropic docs,
checked 2026-12-28). For an assumed 3,000 input and 800 output tokens per audit:

- (3,000 x $4 + 800 x $20) / 1,000,000 = $0.028 per audit, or about **$7,000 per weekly cycle**.
- At 17.4/s, that is about 4 million tokens per minute, which needs a negotiated rate limit.

A real deployment should evaluate a cheaper model and the Batch API (50% discount). Tests, load tests and the
default demo use the fake provider and cost nothing.

---

## 3. Architecture

```mermaid
flowchart LR
    client[Client or finance user] -->|JWT| api[api]
    subgraph svc[One binary, separate modes]
        api
        worker[worker v1 / v2]
        sched[scheduler: timers, outbox relay]
        jobs[jobs: Asynq handlers]
    end
    api --> pg[(PostgreSQL\nsource of truth)]
    worker -->|claim, fenced commits| pg
    sched -->|fire timers, read outbox| pg
    sched -->|enqueue| redis[(Redis\nlosable data)]
    redis --> jobs
    jobs -->|archive, retention| pg
    api -->|rate limits| redis
    worker -->|payloads over 8 KB| s3[(S3-compatible store)]
    jobs --> s3
    worker --> llm[LLM: fake or Anthropic]
    worker --> ocr[Fake OCR]
    worker --> bank[Fake bank]
    worker --> erp[Fake accounting]
    jobs --> notify[Fake approval notifier]
```

Modes of the `durable` binary: `api`, `worker`, `scheduler`, `jobs`, `migrate`, `fakes`. Each scales on its own.

**PostgreSQL is the work queue.** Claiming a run, granting its lease and raising its fencing token are one
row update. Workers poll, so Redis can be down and workflows still progress. Asynq handles only work outside
the engine: approval notifications, archiving and retention.

### 3.1 Main flow

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant P as PostgreSQL
    participant W1 as Worker 1
    participant W2 as Worker 2
    participant B as Bank

    C->>A: start settlement_payout
    A->>P: insert workflow, run, WorkflowStarted
    W1->>P: claim (token 1)
    W1->>P: commit parse_invoice, audit_invoice (token 1)
    W1->>P: register wait + 24 h timer + outbox row, release lease
    Note over W1,P: No goroutine, connection or slot is held
    C->>A: signal finance.approved (signal_id)
    A->>P: lock run, resolve wait, mark runnable
    W1->>P: claim (token 2), replay from journal
    W1->>P: commit payout intent (token 2)
    W1->>B: pay, key K
    B-->>W1: accepted
    Note over W1: Crash before the result is committed
    Note over P: Lease expires
    W2->>P: claim (token 3), replay, find open intent
    W2->>B: look up key K
    B-->>W2: succeeded, txn_ref
    W2->>P: commit payout result (token 3)
    W2->>P: accounting intent, result, complete
    W1--xP: late write with token 2 is rejected
```

---

## 4. The engine

### 4.1 Library API

```go
func SettlementPayout(ctx *durable.Context, in SettlementInput) (PayoutResult, error) {
    inv, err := durable.Step(ctx, "parse_invoice", a.ParseInvoice, in)
    // ...
    audit, err := durable.Step(ctx, "audit_invoice", a.Audit, inv, durable.WithSchema(2))
    // ...
    ok, err := durable.WaitSignal[Approval](ctx, "finance.approved", 24*time.Hour)
    // ok.TimedOut selects the no-payout path
    receipt, err := durable.SideEffect(ctx, "send_payout", a.Payouts, payoutReq)
    durable.OnFailure(ctx, "reverse_payout", a.Reversals, reversalReq)
    // ...
}
```

Also: `Sleep`, `Now`, `NewID` and `Version(ctx, gate, min, max)`.

### 4.2 Replay

- A worker always runs the workflow function from the top. Each durable call takes the next command number and
  checks the journal.
- **Recorded:** compare kind, name and input hash, then return the stored result.
- **Not recorded:** this is the frontier, so do the work and commit it.
- **Different:** return `NonDeterminismError` with the position, the expected command and the actual one.
- If the function returns while recorded commands remain unread, that is also a mismatch.

On a mismatch the run becomes `blocked`. No journal row is written and no external call is made. Only the run's
status and error columns change, because otherwise workers would retry it forever. This is how I read "changes
nothing" in R4.

Go cannot stop workflow code from calling `time.Now()` or starting goroutines. Command checks catch many such
mistakes, not all. The rules are documented, and a lint rule bans the common calls in workflow packages.

### 4.3 Suspending without holding anything (R5)

Each activation runs the workflow function in its own goroutine. On a wait, the library commits the wait and
then calls `runtime.Goexit`, which ends that goroutine. Workflow code cannot catch it, unlike a panic or a
sentinel error. Deferred functions do run, so they must not contain side effects.

Step retries work the same way: a failed attempt is recorded, `available_at` is set to the backoff time, and the
slot is released.

### 4.4 Leases and fencing (R3)

- Claiming uses `FOR UPDATE SKIP LOCKED`, raises `fencing_token` by one and sets a 30 s lease.
- Workers heartbeat every 10 s.
- Every worker write starts with a guarded update in the same transaction:

```sql
UPDATE runs SET last_seq = last_seq + $n, ...
WHERE id = $run AND tenant_id = $tenant AND fencing_token = $token AND status = 'running'
RETURNING last_seq;
```

Zero rows means `ErrFenced`, and the transaction rolls back. The row lock also gives each run gap-free sequence
numbers. An old token is rejected from the moment a new lease is granted, which is stricter than diagram 4,
where the check starts at the new worker's first accepted write.

Lease expiry uses the application clock, which tests replace. Clock skew can cause an early takeover, which
wastes work but is safe, because safety comes from the token.

A run reclaimed 10 times without progress becomes `blocked`, so a workflow that crashes its worker cannot loop.

### 4.5 Waits, signals and timers (R6)

Every resolver locks the run row first, so there is one winner and no deadlock from lock order.

- **Signal arrives while waiting:** store it, resolve the wait, cancel the timer, mark the run runnable.
- **Signal arrives early:** store it. `WaitSignal` checks stored signals in the transaction that registers the
  wait, so a wake-up cannot be lost.
- **Timer fires first:** resolve the wait as timed out.
- **Loser of the race:** recorded as `SignalIgnored` or `TimerIgnored`, with no other effect.
- **Duplicate `signal_id`:** returns the original outcome.

### 4.6 Side effects (R2)

```mermaid
stateDiagram-v2
    [*] --> Pending: commit intent + key
    Pending --> Succeeded: definite success
    Pending --> Rejected: definite rejection
    Pending --> Unknown: timeout, crash, unclear reply
    Unknown --> Succeeded: lookup finds it
    Unknown --> Pending: not found, and the provider honours keys
    Unknown --> Unknown: lookup failed, durable backoff
    Unknown --> Escalated: retries exhausted or unsafe to retry
    Escalated --> Succeeded: human confirms
    Escalated --> Pending: human confirms it never ran
```

What happens after an unknown outcome depends on what the provider declares:

| Provider supports | Lookup says "not found" |
|---|---|
| Keys and lookup | Retry with the same key |
| Keys only | Retry with the same key (no lookup needed) |
| Lookup only | **Escalate** |
| Neither | **Escalate** immediately |

Lookup-only is stricter than diagram 5. A paused worker might still send its request after the lookup says "not
found", and without keys the bank would pay twice.

If the intent is older than the provider's documented key retention, the key is no longer trusted and the
lookup-only row applies.

**Key scope is the workflow, not the run:** `{tenant}:{workflow_id}:{step name}:{occurrence}`. A fork that is
allowed real side effects therefore reuses its parent's key. Recording the intent also looks for an earlier attempt with
that key in any other run, and the engine then asks the bank first, so this holds even after the bank forgot the key. Reusing a
key with a different payload escalates.

The guarantee covers one workflow step. A second workflow for the same settlement is prevented separately:
`workflow_id` is the settlement ID and is unique per tenant.

### 4.7 Compensation and cancellation

`OnFailure` registers an undo action, normally right after its effect succeeded. If the workflow later fails or is
cancelled, undo actions run in reverse order. Each is a side effect with its own key and the same protocol. A
failed undo escalates.

In the payout workflow, a temporary accounting failure is retried. Only a permanent rejection reverses the
payout, following diagram 5.

Cancellation takes effect at the next durable call. An in-flight bank call is resolved first.

### 4.8 Snapshots: what they do and do not do

A snapshot is one compressed row holding the results of all commands so far. It is written every 50 commands. Recovery reads the snapshot and then only later events.

**It does not skip workflow code.** Go cannot serialise a running function, so the function still runs from the
top against recorded results. Snapshots reduce rows read, not commands replayed. I expect little gain at 10
events and more at 1,000. The payout workflow is too short to need one. The benchmark will show the real effect.

### 4.9 Versions and forks (R7, R8)

- Each run is pinned to a `code_version`. Workers claim only versions they have registered, and new runs use the
  version marked active.
- A binary may contain v1 and v2, or separate worker deployments may each run one.
- `Version()` gates allow a compatible change to code that already has open runs. An old history without the
  marker takes the old branch.
- Stored results carry a schema version, and registered upcasters convert old JSON on load.
- An alert fires if open runs are pinned to a version no live worker serves.

A fork copies history up to a chosen command into a new run, with `parent_run_id` and `forked_from_command`. It may
select another code version. Forks are sandboxed: `SideEffect` calls a simulator, and a database trigger rejects
live effects for sandboxed runs. Allowing real effects needs the `admin` role and is recorded. Ordinary steps,
including LLM calls, do run again in a fork.

### 4.10 LLM boundary

- One `Provider` interface with a scripted fake and a real client using the official Anthropic Go SDK.
- The real provider starts only when `ANTHROPIC_API_KEY` is set **and** config selects it.
- Before a call, the worst-case tokens and cost are reserved against the run's cap in PostgreSQL, then settled
  to the actual usage. A crash leaves the reservation spent, so crash loops cannot exceed the cap.
- Default caps per run: 40,000 tokens and $0.50.
- The request uses a JSON schema (`output_config.format`). The stop reason, schema, ranges and allowed values are
  checked again in our code.
- **The model never decides a payment.** Its audit is advice for the approver. Amount and beneficiary come from
  the verified request, and a mismatch with the parsed invoice stops the workflow.

---

## 5. Data model

All IDs are UUIDv7, all times are `timestamptz` in UTC, and money is `bigint` paise.

| Table | Primary key | Purpose and main columns |
|---|---|---|
| `workflows` | `(tenant_id, workflow_id)` | Business identity, input hash, current run |
| `runs` | `id` | Status, `code_version`, `fencing_token`, lease, `available_at`, `last_seq`, parent link, effect mode, LLM budget |
| `journal` | `(run_id, seq)` | Append-only events: type, command number, name, input hash, payload or reference, token |
| `snapshots` | `run_id` | Folded command results |
| `waits` | `(run_id, command_no)` | Signals and timers: signal name, `fire_at`, state (which shows the winner) |
| `signals` | `(run_id, signal_id)` | Payload, sender, state |
| `effects` | `(run_id, command_no)` | Key, payload hash, state, attempts, mode (the receipt is in the journal) |
| `workflow_versions` | `(name, version)` | `active`, `draining` or `retired` |
| `workers` | `id` | Last heartbeat and versions served |
| `outbox` | `id` | Events waiting for the relay |

Run statuses: `runnable`, `running`, `waiting`, `escalated`, `blocked`, `completed`, `failed`, `cancelled`.

**Indexes beyond primary keys**

| Index | Serves |
|---|---|
| `runs (queue, workflow_name, code_version, available_at) WHERE status = 'runnable'` | Claiming |
| `runs (lease_expires_at) WHERE status = 'running'` | Reclaiming expired leases |
| `runs (tenant_id, id DESC)` and `(tenant_id, status, id DESC)` | Keyset lists |
| `waits (fire_at) WHERE state = 'open'` | Timer polling |
| `effects (updated_at) WHERE state IN ('unknown','escalated')` | Reconciliation and alerts |
| `effects (tenant_id, idem_key)` | Finding an earlier attempt by another run of the workflow |
| `outbox (id) WHERE sent_at IS NULL` | Relay |

**Partitioning.** `journal` is range-partitioned weekly on `run_id`. UUIDv7 values are time-ordered, so this gives
time partitions while keeping `(run_id, seq)` unique, which a timestamp partition key could not. Partitions are
created four weeks ahead. Other tables are small enough for batched deletes.

**Append-only.** The application roles have no `UPDATE` or `DELETE` on `journal`, and a trigger rejects both.

**Retention**

| Data | Hot | Then |
|---|---|---|
| Journal of closed runs | 90 days after closing | Archive to object storage, verify the hash, then drop the partition |
| A partition with any open run | Kept | Reported by a metric |
| Snapshots and waits | Until the run closes, plus 7 days | Deleted |
| `runs`, `signals`, `effects` and `workflows` | 400 days | Deleted; keys and hashes stay in the archive |
| Sent outbox rows | 7 days | Deleted |

Retention periods are my assumptions and are configurable. Legal retention for payment records needs a real
compliance answer.

**Payloads.** Up to 8 KB is stored inline. Up to 5 MB goes to object storage under its SHA-256, uploaded before
the commit that refers to it. Larger payloads are rejected. Objects are stored
under `payloads/{tenant}/{run}/{sha}.json`. Removing old objects is left to a bucket lifecycle rule (not included).

**Tenant isolation.** API and worker transactions set `app.tenant_id` and use a role subject to row-level
security (enabled, not forced: the role does not own the tables). Claiming, timers, the outbox and retention must cross tenants, so they use a separate role with its own
small pool. After a claim, all work on the run uses the tenant-scoped role.

---

## 6. Contracts

### 6.1 HTTP API

| Method and path | Purpose | Role |
|---|---|---|
| `POST /api/v1/workflows` | Start; same `workflow_id` and input returns the existing run, different input returns 409 | `operator` |
| `GET /api/v1/runs` | List with keyset cursor and status filter | `viewer` |
| `GET /api/v1/runs/{id}` | Inspect | `viewer` |
| `GET /api/v1/runs/{id}/history` | Events, keyset paged | `viewer` |
| `GET /api/v1/runs/{id}/timeline` | Readable text history | `viewer` |
| `POST /api/v1/runs/{id}/signals` | Send a signal with `signal_id` | Per signal |
| `POST /api/v1/runs/{id}/cancel` | Request cancellation | `operator` |
| `POST /api/v1/runs/{id}/fork` | Fork from a command | `operator`, `admin` for live effects |
| `POST /api/v1/runs/{id}/effects/{command_no}/resolve` | Record a human decision on an escalated effect | `admin` |
| `POST /api/v1/runs/{id}/unblock` | Retry a blocked run after a fix | `admin` |
| `GET /livez`, `/readyz`, `/metrics`, `/docs` | Operations | none; `/metrics` on an internal port |

`finance.approved` needs the `finance_approver` role, and the approver must not be the person who started the
workflow. The approver's identity comes from the token, never from the body.

Limits: 1 MB request body, 100 items per page, and 500,000 open runs per tenant.

There are no streaming responses, so the write timeout stays. Any future streaming endpoint must set its own
deadline.

### 6.2 Outbox events

Envelope: `event_id`, `type` (which ends in its version), `tenant_id`, `run_id`, `occurred_at`, `data`. Types:
`signal.requested.v1`, `run.completed.v1`, `run.failed.v1`, `run.cancelled.v1`, `run.escalated.v1`. Delivery is at least once and
consumers deduplicate on `event_id`, which is also the Asynq task ID. Sandboxed forks emit none.

### 6.3 Interfaces with local fakes

`ocr.Parser`, `llm.Provider`, `bank.Client`, `accounting.Client`, `approvals.Notifier`, `auth.Verifier`,
`blob.Store`. The fake bank runs in its own process with its own ledger, so killing a worker cannot affect it. It
can be told to honour or ignore keys, support lookup or not, delay, time out after accepting, or reject.

---

## 7. Failures

| What breaks | Detected by | System response | User sees |
|---|---|---|---|
| Worker dies between steps | Lease expiry | Another worker replays and continues | Delay of about 30 s |
| Worker dies during a step | Lease expiry | The step runs again | Delay |
| Worker dies after the bank accepts | Open intent on replay | Look up by key, record the receipt | One payout |
| Worker pauses past its lease | Token check | Late write rejected, worker drops the run | Nothing |
| Bank times out | Call deadline | Mark unknown and reconcile with backoff | Status "confirming payout" |
| Outcome cannot be resolved | Attempts exhausted | Escalate and alert | `escalated`, with the reason |
| Accounting rejects permanently | Definite rejection | Reverse the payout | `failed`, reversal in history |
| No approval in 24 h | Durable timer | End without payout | `completed`, outcome `approval_timed_out` |
| Signal and timer race | Run row lock | First commit wins | One outcome; the loser is in history |
| Incompatible code | Replay check | Block, with no history change | `blocked`, with expected and actual command |
| No worker for a version | Version metric | Alert; the run waits | `runnable`, not progressing |
| PostgreSQL down | Errors, readiness | API returns 503; workers retry with backoff | 503; nothing accepted is lost |
| Redis down | Client errors | Workflows continue, notifications wait in the outbox, rate limiting falls back to a per-process limit | Late notifications |
| Object storage down | Client errors | Steps with large payloads retry | Delay |
| LLM error or invalid output | Error or validation | Bounded retries, then fail before any payout | `failed` |
| LLM budget exhausted | Reservation check | No call is made | `failed`, reason `budget_exceeded` |
| Deployment | SIGTERM | Stop claiming, drain for 25 s, release leases, close stores | Nothing |

---

## 8. Trust boundaries and threats

| Boundary | Threat | Defence |
|---|---|---|
| Client to API | Forged identity or tenant | Verified JWT; tenant and user only from claims |
| Client to API | One person pays themselves | Separate approver role; starter cannot approve |
| Tenant to tenant | Reading another tenant's runs | Tenant in every query, plus forced row-level security |
| API to workflow | Replayed or duplicate signals | `signal_id` deduplication and one-winner waits |
| Invoice to LLM | Prompt injection in an invoice | Output is advisory, validated, and cannot change amount or beneficiary |
| Worker to store | Stale or buggy worker | Fencing token, append-only journal, limited database role |
| Worker to bank | Duplicate payment | Section 4.6 |
| Development to production | Local token issuer enabled | Process refuses to start in production |
| Logs and traces | Leaked secrets or personal data | Payloads, prompts and tokens are never logged; bank details are held as a reference and a masked suffix |

Not defended against: a malicious database administrator, a compromised worker host, or a bank that breaks its own
idempotency contract.

---

## 9. Diagram coverage

| Panel | Decision | Reason |
|---|---|---|
| 1A Naive in-memory loop | Skip | Shows the problem; the kill tests cover its failure case |
| 1B Durable architecture | Build | Section 3. The LLM and tool "gateway" is Go interfaces, not a service |
| 1B Checkpoint at every step | Build | Each committed command is a checkpoint |
| 2A Checkpoint anatomy | Simplify | Fields are split between `runs` and `journal`. Sequence order replaces `parent_cp_id` within a run |
| 2B-1 Snapshot only | Skip | Loses the audit trail and cannot capture a Go function |
| 2B-2 Event journal | Simplify | Claims and failures are recorded. `AttemptStarted` is written only for LLM calls and side effects, saving a commit on ordinary steps |
| 2B-3 Hybrid | Build | Section 4.8 |
| 3A Replay flow | Build | Section 4.2 |
| 3 Deterministic zone | Simplify | Documented and linted; Go cannot enforce it |
| 3 Recorded boundary | Build | All durable calls |
| 3 Non-determinism mismatch | Build | R4 |
| 4 Failover timeline, stages 1 to 5 | Build | R3, with a stricter token rule |
| 5A Dual-write crash window | Build | R2 and the kill tests |
| 5B-1 to 5B-3 Intent, reconcile, recover | Build | Section 4.6 |
| 5B-4 Confirmed unexecuted, retry | Simplify | Automatic only when the bank honours keys |
| 5B-5 Still unknown, escalate | Build | Includes a resolve endpoint |
| 5 Compensation | Build | Section 4.7 |
| 6-1 Suspend | Simplify | The slot and goroutine are released; the worker process keeps serving other runs |
| 6-2 Hibernate | Build | R5 |
| 6-3 Signal and resume | Build | Approval by API; no finance UI |
| 6 Timeout branch | Simplify | Ends cleanly with no payout. No second escalation level |
| 7A Mismatch without versioning | Build | Used as a negative test |
| 7A-1 Worker build pinning | Build | Routing is a filter in the claim query, not a separate router |
| 7A-2 Version gates and upcasters | Build | Section 4.9 |
| 7B Forking | Simplify | A fork can change code version. Prompt changes ship as code, not as a fork parameter |
| 8A Checkpoint granularity | Build | Per LLM or tool step. Coarse and per-token are skipped |
| 8B Storage lifecycle | Simplify | Archive and retention are built. Redaction is one configurable field list applied when archiving |
| 8C Timeline | Build | The `/timeline` endpoint |
| 8C Metrics | Build | Recovery rate, replay mismatches, commit latency, reconciliations and escalations |

**Differences from the diagrams**

| Diagram | This project |
|---|---|
| Amounts in dollars | Integer paise |
| Accept a write if token >= latest accepted | Token must equal the latest **issued** |
| Retry the payout once confirmed unexecuted | Only if the bank honours keys |
| Key `wf_804:s4` | Tenant, workflow, step name and occurrence |
| Payloads of 50 KB are too large to inline | Limit is 8 KB |

---

## 10. Main decisions

| # | Decision | Rejected | Why |
|---|---|---|---|
| D1 | Replay plus journal | Explicit state machine per workflow | Ordinary Go code is easier to write. The cost is the determinism rules |
| D2 | PostgreSQL as the queue | Asynq or Redis for dispatch | Lease, token and state change commit together. A second queue adds a dual write |
| D3 | Polling (100 ms busy, up to 1 s idle) | `LISTEN/NOTIFY` | Meets the 2 s target with fewer moving parts |
| D4 | End the goroutine with `runtime.Goexit` | Parked goroutines, panic, sentinel error | Holds nothing, and workflow code cannot swallow it |
| D5 | Key scoped to the workflow | Key scoped to the run | Prevents a live fork paying twice |
| D6 | Escalate lookup-only banks | Retry after "not found" | A paused worker may still send |
| D7 | Partition the journal on UUIDv7 `run_id` | Partition on `created_at` | Keeps `(run_id, seq)` unique |
| D8 | Echo v5.5.0 | Echo v4, as in the boilerplate | v4 bug fixes end on 2026-12-31 |
| D9 | Versity Gateway for local S3 | MinIO | The MinIO repository says it is no longer maintained |
| D10 | Load generator in Go | k6 | Needs database-side checks, and is one less tool to install |
| D11 | Rate limiter falls back to a local limit when Redis is down | Reject all, or allow all | Keeps approvals working while still limiting abuse |

### Comparison with Temporal and Cadence

They offer the same model with far more: many languages, sharded history, child workflows, visibility search,
mature tooling and years of production use. They also need a server cluster to operate. This engine needs only
PostgreSQL and is small enough to read in full. **A company running real payouts should normally choose
Temporal.** This project exists to show how such an engine works.

---

## 11. Boilerplate review

All 12 listed problems were confirmed by reading commit `ff3656a`.

| # | Fix | Regression test |
|---|---|---|
| 1 | Allocate a request object per call | Parallel requests under `-race` |
| 2 | Apply settings to `pgxpool` (`MaxConns`, `MinIdleConns`, `MaxConnLifetime`, `MaxConnIdleTime`) | Config reaches the pool |
| 3, 4 | Handle SIGTERM; stop intake, drain, then close stores | Order recorded by fakes |
| 5 | Separate modes | API mode starts no worker |
| 6 | Redis limiter per tenant and user | Two instances share a limit; Redis-down case |
| 7 | Plain `host:port`, rejected at startup if a scheme is present | Config test |
| 8 | `migrate` command only | API does not migrate |
| 9 | `/livez` and `/readyz` | Database down: live, not ready |
| 10 | Typed bind errors | Fuzz with malformed bodies |
| 11 | No streaming endpoints | Not applicable |
| 12 | OpenTelemetry and Prometheus; New Relic removed | Metrics endpoint test |

**Also found:**

- `extractValidationErrors` panics when `Validate` returns any other error type.
- User ID never reaches request logs, because the context middleware runs before authentication.
- `X-Request-ID` is accepted from clients with no length or character check.
- `url.QueryEscape` turns a space in the database password into `+`, so login fails.
- Setting any observability variable makes a New Relic licence key mandatory.
- Health responses expose raw database errors.
- Environment names contain dots, which shells cannot export. The new form is `DURABLE_DATABASE__HOST`.
- The API docs page loads an unpinned script from a CDN. It will be pinned with an integrity hash.
- `govulncheck` reports known vulnerabilities in code the boilerplate calls. All dependencies move to current versions.
  `go-jose/v3`, which has no fix, is replaced by v4 through the newer Clerk SDK.

---

## 12. Layout and local environment

```text
apps/backend/
  cmd/durable/         one binary, all modes
  cmd/loadtest/        load generator
  durable/             public workflow library
  internal/engine/     worker, scheduler, replay
  internal/workflows/  settlement_payout v1 and v2
  internal/...         the boilerplate packages
docs/                  DESIGN, PROGRESS, RESULTS, RUNBOOK
scripts/demo.sh
compose.yaml
```

| Service | Host port | Memory limit |
|---|---|---|
| PostgreSQL 18 | 18100 | 1,536 MB |
| Redis 8 | 18101 | 128 MB |
| S3 gateway | 18102 | 128 MB |
| API | 18110 | 256 MB |
| Workers v1 and v2 | none | 2 x 256 MB |
| Scheduler, jobs, fakes | 18120 (fakes) | 3 x 128 MB |
| Prometheus and Jaeger, optional profile | 18130, 18131 | 2 x 256 MB |

Total: about 2.9 GB, or 3.4 GB with the optional profile. Docker has 7.4 GB in total and already runs a Kubernetes
cluster and other projects, so load tests will record what else was running.

**Production topology (described only):** at least two instances of each mode across zones, PostgreSQL with a
synchronous standby and point-in-time recovery, managed Redis and object storage, and a connection pooler. The
first scaling limit is the PostgreSQL primary. The next step would be sharding by tenant.

---

## 13. Milestones and tests

| # | Milestone | Rule tests | Done when |
|---|---|---|---|
| 1 | Foundation | R7 (append-only) | Corrected boilerplate; start and inspect work; tenant isolation tested |
| 2 | Core engine | R1, R3, R4 | Steps replay; a paused worker's write is rejected |
| 3 | Waiting | R5, R6 | 1,000 signal and timer races; waiting runs hold nothing |
| 4 | Side effects | R2 | Payout workflow complete; every row in the 4.6 provider table tested |
| 5 | Evolution | R7 (fork), R8 | v1 runs finish after v2 is deployed; sandboxed fork cannot pay |
| 6 | Proof | All | Kill tests, load tests, demo, runbook, README |

**Kill tests.** At least 1,000 seeded schedules, each killing a real worker process at a named point: before and
after every journal commit and external call. Afterwards the bank ledger must match the workflow results. Kill
points exist only in a test build. A failing seed can be replayed alone. Seeds are sharded to run in parallel.

**Load tests.** As in `PROMPT.md` section 9. Results record hardware, dataset, command, duration and other running
containers.

**Race detector.** Verified to work natively on this Windows machine, so no Linux container is needed locally.

**Demo order.** The brief lists the bank crash before the approval wait, but this workflow pays only after approval.
The demo will cover every listed event in the order the workflow allows: start a ₹18,500 payout, wait with no workers
running, deploy v2, approve, crash the v1 worker just after the bank accepts, recover without paying twice, finish.

---

## 14. Known limits

- One PostgreSQL primary bounds throughput.
- Each activation replays from the top, so very long workflows get slower. There is no "continue as new".
- Determinism depends partly on discipline.
- R2 depends on the bank honouring its documented contract.
- One busy tenant can delay others.
