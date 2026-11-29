# Measured results

Everything here was measured on 2026-12-29 on one laptop. Nothing is extrapolated. Raw output is in [results/](results/).

**Computer:** AMD Ryzen 7 6800H with Radeon Graphics, 16 logical CPUs, 15 GB memory, Windows 11, Docker Desktop 26.1.1 with 7.4 GB. The Compose limits
apply: PostgreSQL 18 with 1.5 GB, workers with 256 MB each.

**The computer was busy.** Between 20 and 33 containers of unrelated projects were running, at times using most of the CPU. This
moves the numbers a lot, as the repeated runs show. Values marked `~` are estimated from metric histograms; the others are exact.

## Correctness under failure

`task test:failure`, 5 min 40 s, output in [kill-tests.txt](results/kill-tests.txt).

| Test | Result |
|---|---|
| 1,000 seeded schedules with real worker processes, killed at 23 different points | 1,795 kills, **0 duplicate and 0 missing payouts** |
| Worker paused past its lease at 7 points, then continued | 7 of 7: the old worker's writes were refused |
| 1,000 races between a signal and a timer | Exactly one winner each time (signal 56, timer 944) |
| Unit and integration tests with the race detector | Pass, no data race |

An earlier attempt at the 1,000 schedules stopped after 699 s, because a worker could not connect to PostgreSQL within its
timeout while the computer was overloaded. The test now restarts such a worker, as a supervisor would, and reports how often
that happened (0 times in the run above).

A later set of 200 other schedules on the final code: 421 kills, 0 duplicate and 0 missing payouts. Two runs in between failed
on connection errors in the test setup; see "Known test flake" in [PROGRESS.md](PROGRESS.md).

## 50 starts per second for 10 minutes

`bash scripts/loadtest.sh starts`, commit `f55eca3`, 20 other containers. 30,000 of 30,000 payouts were accepted and reached
the approval wait, 1 s after the last start. One worker served them.

| | p50 | p95 | p99 | Target (p99) |
|---|---|---|---|---|
| Step commit | ~7.1 ms | ~17.6 ms | **~31.1 ms** | 50 ms, met |
| Pickup of a new run | 60 ms | 111 ms | **354 ms** | 2 s, met |
| `POST /workflows` | 8.1 ms | 23 ms | 238 ms | none |
| Start to approval wait | 92 ms | 175 ms | 466 ms | none |

Memory at the end: PostgreSQL 377 MB, worker 23 MB, API 22 MB.

**The first run missed the commit target** ([starts-before-fix.txt](results/starts-before-fix.txt)): step commit p99 ~170 ms,
pickup p99 1.99 s. Profiling with `pg_stat_statements` found one fault in this project: the cached count of a tenant's open
runs expired for all requests at once, and all of them counted again. With about 60,000 open runs that was 78 counts a minute
at 184 ms each, the most expensive statement in the database. Now one request counts and the others use the old value.
The computer was also less busy in the second run, so the improvement is not due to the fix alone. How much each
contributed was not separated.

A separate, almost idle PostgreSQL ([probe-after.txt](results/probe-after.txt), 20 commits/s) had a commit p99 of 41 ms just after the good run and 72 ms
([probe.txt](results/probe.txt)) earlier. On this computer, a p99 near 50 ms is mostly a measurement of the computer.

## Raising the load until it breaks

`bash scripts/loadsteps.sh`, commit `26e1da4` plus a setting that raises the per-user rate limit (200/s by default), 27 other
containers, now mostly idle. One worker, 20 s per step, on one stack, so later steps start with more waiting payouts. Every request
succeeded. Output: [load-steps.txt](results/load-steps.txt) and [load-steps-workers.txt](results/load-steps-workers.txt).

| Starts/s | Payouts | All waiting after | Pickup p50 / p99 | Step commit p99 | `POST` p99 | PostgreSQL CPU |
|---|---|---|---|---|---|---|
| 10 | 200 | 21 s | 56 / 599 ms | ~9.6 ms | 165 ms | 11% |
| 25 | 500 | 21 s | 63 / 794 ms | ~41.8 ms | 313 ms | 17% |
| 50 | 1,000 | 21 s | 60 / 414 ms | ~25.0 ms | 325 ms | 34% |
| 100 | 2,000 | 21 s | 60 / 551 ms | ~10.0 ms | 445 ms | 75% |
| 200 | 4,000 | 21 s | 86 / 481 ms | ~74.1 ms | 85 ms | 175% |
| 400 | 8,000 | 21 s | 80 / 451 ms | ~33.1 ms | 240 ms | 397% |
| 600 | 12,000 | 24 s | 2.44 / 3.96 s | ~33.4 ms | 260 ms | not sampled |
| 800 | 16,000 | 31 s | 6.70 / 11.07 s | ~26.3 ms | 89 ms | 497% |
| 800, repeated | 16,000 | 39 s | 11.45 / 18.21 s | ~59.3 ms | 368 ms | not sampled |
| 800, **two workers** | 16,000 | 24 s | 2.41 / 3.57 s | not comparable | 437 ms | 635% |

One worker keeps up at 400/s and falls behind at 600/s. Which resource stops it was not investigated; a second worker helped, so
the database was not the only limit. The p99 values below the limit do not rise with the load, and 200/s
misses the 50 ms commit target while 400/s meets it. At 20 s per step, p99 mostly shows short disturbances on the computer.

## The open-run count: before and after

The first comparison above changed two things at once, the code and how busy the computer was. This one changes only the API image, on
the same database with 92,000 to 112,000 open runs, at 200 starts/s for 20 s, in the order before, after, after, before, before, after.
Output: [open-runs-ab.txt](results/open-runs-ab.txt).

| Round | Count queries, before / after | Database time counting, before / after | `POST` p99, before / after |
|---|---|---|---|
| 1 | 12 / 2 | 221 / 38 ms | 19 / 57 ms |
| 2 | 13 / 2 | 297 / 97 ms | 160 / 189 ms |
| 3 | 28 / 2 | 1,940 / 126 ms | 420 / 90 ms |

The fix removes 89% of the count queries. The waste is largest when a count is slow (69 ms in round 3), because more requests arrive during it. **Latency
shows no clear difference**: it varies more between rounds than between versions. So most of the improvement between
the two 10-minute runs above may come from the quieter computer.

## 250,000 waiting, 10,000 released at once

`bash scripts/loadtest.sh waiting`, commit `f55eca3`, 23 other containers, about 1.5 min. One payout really runs to its approval wait. Its rows are then
**copied with SQL** to make 250,000, so this measures storage and wake-up, not 250,000 real starts.

| | Result |
|---|---|
| Database with 250,000 waiting | 661 MB: about 2.6 KB per waiting payout |
| Memory with 250,000 waiting | Workers 11 to 23 MB each: waiting costs them nothing |
| Released payouts completed | 10,000 of 10,000 in 47.4 s (211/s) |
| Delay from signal to pickup | p50 21.1 s, p95 31.4 s, **p99 31.9 s** |
| Signal commit | p50 39 ms, p99 166 ms |
| PostgreSQL during the burst | 4.5 CPUs, 989 MB |

**The burst misses 2 s, as the design predicted** (section 2.3). The limit is the database: each payout needs
about 5 commits, and a WAL flush took about 7.5 ms here. A second worker raised throughput only from 96/s to 115/s while
commits became about twice as slow ([burst-workers.txt](results/burst-workers.txt)). A faster disk and database host is what would help.

On a busier computer the same test took 156 s (64/s) with p99 110 s ([waiting-first.txt](results/waiting-first.txt)). All 10,000 completed then too.

## Resuming a long history

`bash scripts/loadtest.sh recovery`, about 5 min including preparation. Time from claiming a run to its completion, 100 runs per row, one at a time.
This excludes the wait for a dead worker's lease (30 s by default).

| Recorded steps | No snapshots, p50 / p95 | Snapshot every 50, p50 / p95 |
|---|---|---|
| 10 | 15.9 / 43.4 ms | 47.4 / 120.4 ms |
| 100 | 10.1 / 25.8 ms | 11.2 / 39.3 ms |
| 1,000 | 18.3 / 59.8 ms | 16.4 / 44.2 ms |

Snapshots made no clear difference up to 1,000 steps. With 10 steps no snapshot is ever written, so the difference in that row
is only noise, and it shows how large the noise is. They are kept because they bound the rows read for longer histories, which was not measured.

## Demo

`bash scripts/demo.sh`: payout of Rs 18,500 through a wait without workers, a deployment of version 2, and a worker killed after
the bank accepted the money. The bank's ledger has one payout. The run resumed 0.7 s after the lease expired (6 s in the demo).
