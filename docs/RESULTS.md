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
