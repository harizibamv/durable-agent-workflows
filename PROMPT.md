# Build prompt: Durable Agent Workflows

You are the lead engineer for this project. Build a production-grade Go service in this folder, from design through to a tested, load-tested and documented system. I will use it as a portfolio project and later as one component of a larger food-delivery platform, so correctness and honest evidence matter more than the number of features.

## 1. What we are building

A small durable workflow engine in Go, similar in idea to Temporal, for workflows that mix LLM calls, tool calls, long waits and payments. A workflow survives crashes and deployments, can wait for days without holding a worker, and does not repeat completed steps.

**First use case: restaurant settlement payouts.** For each weekly settlement: parse the invoice, audit it with an LLM, wait up to 24 hours for finance approval, send the payout, and notify the accounting system. The bank, OCR and accounting systems are local fakes. Building the engine is the purpose of this project, so do not use Temporal, Cadence or a similar engine; compare against them in the design document.

**Where it fits:** the larger platform is a food-delivery system of Swiggy's size (customers, restaurants, delivery partners, internal teams). This project must run and be useful on its own. Other parts of that platform do not exist yet: put each one behind a small Go interface with a local fake. Do not use Swiggy's name or branding in code, data or docs.

## 2. Read these first

1. **The architecture diagrams** in `docs/architecture/` (8 images). They are the main specification. Read every image. If small text is unclear, crop and enlarge that area in a temporary directory. Do not guess.
2. **The boilerplate:** https://github.com/sriniously/go-boilerplate (reviewed at commit `ff3656a`). Clone it to a temporary directory outside this project and read all of `apps/backend`.

What each diagram covers:
- `1.jpg`: in-memory agent loops compared with durable execution
- `2.jpg`: checkpoint contents; snapshot, event journal and hybrid persistence
- `3.jpg`: deterministic replay and the boundary around LLM calls
- `4.jpg`: crash recovery, leases and fencing enforced by the store
- `5.jpg`: side effects, reconciliation, the dual-write problem and compensation
- `6.jpg`: long waits, hibernation, signals and timers
- `7.jpg`: code versioning, schema changes and forking from a checkpoint
- `8.jpg`: operations, checkpoint granularity and trade-offs

The diagrams are vendor-neutral, and their numbers are illustrations. When a diagram conflicts with this prompt, follow this prompt and record the difference in the design document.

## 3. Scale targets

These are my planning assumptions, not published figures from any company. Design for them, and correct me if the arithmetic is wrong.

- 250,000 restaurants paid weekly, with all payouts started in a 4-hour window: about 17 workflow starts/s. Design for 50/s.
- 5 steps per workflow, so about 250 step commits/s.
- Up to 250,000 workflows waiting for approval at once, using no worker while they wait.
- Step commit: p99 under 50 ms in the store.
- After a signal or timer fires, a worker picks the workflow up within 2 seconds at p99.

**Two kinds of numbers, never mixed:**
- **Design target:** what the architecture should reach on a real cluster, supported by capacity arithmetic in the design document.
- **Measured result:** what a load test on this laptop actually produced, with hardware, dataset, command and duration.

Never present a design target or an extrapolation as a measurement. "Handles millions of users" may only appear as a design goal with the arithmetic beside it.

## 4. Scope

**Build these:**
- A Go library for defining workflows: `Step`, `WaitSignal`, `Sleep`, `Now`, `NewID` and `SideEffect`, with typed inputs and outputs.
- A hybrid store in PostgreSQL: append-only journal plus periodic snapshots. Large payloads go to S3-compatible storage by reference.
- A scheduler with leases, heartbeats and increasing fencing tokens that the store checks on every write.
- Replay that returns recorded results and detects non-deterministic code changes with a clear error.
- Durable timers and signals with deduplication, including the race between a signal and a timeout.
- A side-effect protocol: record the intent, call with an idempotency key, record the result, reconcile when the outcome is unknown, and escalate when it cannot be resolved.
- Compensation steps (saga), worker version pinning and version gates.
- An API to start, inspect, signal, cancel and fork workflows, plus a readable history view.

**Do not build these:**
- Child workflows across services, cross-region replication and a visual workflow editor.
- Workflow definitions in languages other than Go.
- A frontend. Use the API, the OpenAPI page and a scripted demo.
- Kubernetes clusters, Terraform or multi-region deployment. Describe the production topology in the design document.

## 5. Rules that must always hold

Each rule needs at least one automated test that fails if the rule is broken. Name the test after the rule ID.

- **R1.** A committed step is never executed again during recovery.
- **R2.** A payout reaches the bank at most once per workflow step, given a bank that honours idempotency keys. If the bank supports neither keys nor lookup, the workflow stops for a human.
- **R3.** The store rejects a write with an old fencing token, even if the worker believes that it holds the lease.
- **R4.** Replaying the same history always takes the same path; a mismatch stops the workflow and changes nothing.
- **R5.** A waiting workflow holds no goroutine, connection or worker slot.
- **R6.** If a signal and a timer race, exactly one wins, and the other is recorded and ignored.
- **R7.** History is append-only. A fork creates a new run with a link to its parent, and cannot perform real side effects unless explicitly allowed.
- **R8.** Workflows started on v1 finish correctly after v2 is deployed.

## 6. Technical foundation

**Follow the boilerplate's structure and style:** `cmd/`, `internal/{config,database,errs,handler,middleware,model,repository,router,server,service,sqlerr,validation,lib,testing}`, Echo, pgx with hand-written SQL, tern migrations, koanf, zerolog, Asynq, testify and Testcontainers. Handlers stay thin, services hold the business rules, repositories hold the SQL. Bring over the backend only, in `apps/backend`. Rename the module, binary, service name and environment prefix (`DURABLE_`). Leave out email code unless the project needs it, and keep the MIT licence notice.

**Fix these problems in the boilerplate first.** I found them by reading the code at the commit above. Check each one, fix it, and add a regression test where one makes sense:
1. `handler.Handle` receives one `req` pointer when the route is registered and binds every request into it. Concurrent requests race, and omitted fields can keep a previous user's values. Allocate a new request object for each request, and prove it with a parallel test.
2. `MaxOpenConns`, `MaxIdleConns`, `ConnMaxLifetime` and `ConnMaxIdleTime` are read from config but never applied to `pgxpool`.
3. `main.go` handles only `os.Interrupt`. Handle SIGTERM too, or containers will be killed without draining.
4. `Shutdown` closes the database before it stops the job workers. Stop taking work, drain it, then close the stores.
5. `server.New` always starts the Asynq worker, so API and workers cannot scale separately. Create separate commands or modes for the API, each worker type and migrations.
6. The rate limiter is in memory, per process, at 20 requests/s per IP. Replace it with a Redis limiter keyed by tenant and user, and decide what happens when Redis is down.
7. `.env.sample` sets the Redis address to `redis://localhost:6379`, but the code passes it to `redis.Options.Addr`, which expects `host:port`.
8. Migrations run on application start in every non-local environment. Make them a separate step.
9. `/status` mixes liveness with readiness. Split them, so a slow database does not restart healthy processes.
10. `BindAndValidate` splits the bind error text and indexes into it, which can panic. Use typed errors.
11. The 30-second `WriteTimeout` cuts off long streaming responses. Handle this wherever you stream.
12. New Relic is the only telemetry. Use OpenTelemetry traces and Prometheus metrics as the default, with no paid account required.

**Defaults, unless the design document gives a better reason:**
- PostgreSQL is the source of truth. Redis holds only data that can be lost and rebuilt.
- Asynq delivers at least once, and enqueueing is not part of a database transaction. Use a transactional outbox when a state change must trigger work, and make every handler idempotent.
- Authentication sits behind an interface: Clerk as in the boilerplate, plus a local issuer for development and tests. The local issuer must refuse to start in production.
- `tenant_id` and `user_id` come from the verified identity, never from the request body. Every query is scoped by tenant, with PostgreSQL row-level security as a second barrier.
- Every table that grows gets an index plan, a retention rule and, where justified, partitioning. Lists use keyset pagination.
- Every network call has a timeout, and every queue, pool, retry and payload has a limit.
- Pass `context.Context` everywhere. Inject the clock, ID generator and randomness so failures can be tested without sleeping.
- Money is stored as integer paise. Times are stored in UTC.
- Logs are structured and carry `trace_id`, `tenant_id` and the main entity ID. Never log secrets, tokens, raw prompts or personal data.

**LLM access** goes through one provider interface with two implementations:
- a **deterministic fake** with scripted replies, delays, errors and token counts, used by all automated tests, load tests and the default demo
- a **real provider** using the official Anthropic Go SDK, enabled only when `ANTHROPIC_API_KEY` is set. Take the model name from config, defaulting to `claude-opus-5-6`, and check the current docs for model names and API details.

Never call the real API without telling me first, and always apply a per-run token and cost cap. Model output is untrusted input: validate it before use.

**Do not trust memory for library APIs.** Look up current documentation (Context7 if it is available, otherwise the official docs), use current stable versions and pin them. Upgrade boilerplate dependencies that have known vulnerabilities.

## 7. My environment

- Windows 11, 16 logical CPUs, about 16 GB RAM. Docker Desktop is installed but may not be running. WSL2 has Ubuntu 24.04.
- Go, Task, tern and k6 were not on my PATH when I last checked. Check again. If something is missing, give me the exact install command and wait for my approval before installing it.
- Keep the whole Docker Compose stack under about 4 GB of memory by setting container limits.
- I may work on several of these projects on the same machine. Use the Compose project name `durable-agent-workflows`, and host ports from 18100 to 18199 only. Stop only the containers and processes that you started.
- Everything must run locally with no cloud account.

## 8. How to work

**Phase 0: Check.** Verify the tools, read the diagrams and read the boilerplate. If `git rev-parse --show-toplevel` is not this folder, run `git init` here so that the project has its own repository. Never stage files from outside this folder. Add `docs/architecture/*.jpg` to `.gitignore`: those images are the work of Akshay Shinde (@ConsciousRide), so credit the source in the README and draw your own diagrams in Mermaid.

**Phase 1: Design, then stop.** Write `docs/DESIGN.md` containing:
- requirements, non-goals and the capacity arithmetic
- a component diagram and a sequence diagram for the main flow, in Mermaid
- the data model with keys, indexes and retention
- the API and event contracts
- a table of failures: what breaks, how it is detected, what the system does, what the user sees
- the trust boundaries and main threats
- a coverage table: every panel of every diagram marked **build**, **simplify** or **skip**, with a reason
- the main decisions, each with the alternative you rejected
- the milestone plan

Also write a short `CLAUDE.md` with the commands, the layout, the rules from section 5 and the conventions from section 6, so later sessions keep to them. Then give me a summary with your three riskiest decisions and any real questions, and **wait for my approval**. This prompt already settles the requirements, so do not run a long question-and-answer round first.

**Phase 2 onward: Build in the milestones below.** After I approve the design, continue through the milestones without stopping to ask whether to go on. For each one: write the tests for its rules, implement it, run the full checks, commit locally with a clear message, and update `docs/PROGRESS.md`. Ask me only when a decision is mine to make, costs money, or changes the approved scope. Do not push to a remote.

1. **Foundation:** corrected boilerplate, journal schema, start and inspect API.
2. **Core engine:** steps, journal, replay, leases and fencing.
3. **Waiting:** timers, signals and worker release.
4. **Side effects:** intent records, reconciliation, compensation, and the payout workflow.
5. **Evolution:** snapshots, version pinning, version gates and forking.
6. **Proof:** failure tests, load tests, history view, runbook, README and demo.

**Checks for every milestone:** `gofmt`, `go vet`, `golangci-lint`, `go build ./...`, unit tests, integration tests against real PostgreSQL and Redis through Testcontainers, the race detector (run it in a Linux container or WSL if cgo is a problem on Windows), and `govulncheck`. Run independent checks in parallel.

If a test fails, find the cause. Never delete, skip or weaken a test, or add a sleep, to make it pass. If you cannot finish something, say so in `docs/PROGRESS.md`; do not leave a stub that looks finished.

## 9. Proof that it works

**Failure tests** (automated, run with one command):
- Kill the process at every journal write and external call, using at least 1,000 seeded random schedules. Compare the bank's ledger with the workflow results.
- Pause a worker (simulating a long GC) past its lease while another takes over.
- Fire a signal and its timeout at the same moment 1,000 times.
- Deploy v2 while v1 workflows are waiting.
- Property-based test: any prefix of a valid history replays to a consistent state.

**Load tests** (k6 or a Go load generator, scripts committed):
- 50 workflow starts/s for 10 minutes with fake services. Report start and step commit latency, and throughput.
- Create 250,000 waiting workflows, then release 10,000 at once. Report wake-up delay, database size and memory use.
- Compare recovery time for histories of 10, 100 and 1,000 events, with and without snapshots.

Use the fake providers for load tests so they cost nothing. If a local target is missed, report the real number, profile the bottleneck, fix what is reasonable and explain the rest.

## 10. Done means

- [ ] `docker compose up` plus one documented command gives a working system from a clean clone.
- [ ] Every rule in section 5 has a passing test, listed by ID in `docs/PROGRESS.md`.
- [ ] The failure and load tests have been run, with real output saved in `docs/RESULTS.md`.
- [ ] The OpenAPI page matches the routes, and a test checks this.
- [ ] CI configuration runs the checks from section 8.
- [ ] `docs/RUNBOOK.md` covers the main alerts, how to diagnose them and how to recover.
- [ ] The README has the problem, a diagram, a quick start, the main design decisions, measured results and known limits.
- [ ] One script runs this demo: start a ₹18,500 payout, crash the worker just after the bank accepts it, recover without paying twice, wait for approval with no workers running, deploy a new version, then approve and finish.

Finish with a short report: what works, the measured numbers, what is simplified compared with the diagrams, and what you would do next for real production use.

Start with Phase 0 now.
