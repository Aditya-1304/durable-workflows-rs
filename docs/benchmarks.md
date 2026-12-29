# Benchmarks

durablegres compared with DBOS Transact for Rust 0.7.0, on the same Postgres and with the same load generator. Measured on 29 December 2026.

These numbers come from one laptop running steps that do nothing. They show engine overhead, not application performance: steps that do real work narrow every gap below.

## Summary

Each figure is the median of three runs. For latency, a speedup above 1 means durablegres was faster.

| Workload | durablegres | DBOS | Speedup |
|----------|---------|------|---------|
| Queue, no steps, 1 worker | 15,978/s or more | 4,320/s | **3.70x** |
| Queue, no steps, 4 workers | 11,636/s | 4,649/s | **2.50x** |
| Direct start, no steps, highest rate sustained in every run | 20,000/s or more | 5,000/s | **4.00x** |
| 10 steps, queue, overloaded | 2,025/s | 740/s | **2.74x** |
| 10 steps, direct start, overloaded | 2,146/s | 758/s | **2.83x** |
| 10 steps, direct start, highest rate sustained | 2,750/s | 900/s | **3.06x** |
| 1 step at 50/s, direct start, p50 | 4.88 ms | 8.90 ms | **1.82x** |
| 1 step at 800/s, direct start, p50 | 4.47 ms | 5.83 ms | **1.30x** |
| 3 steps with 10 KB payloads, direct start, p50 | 9.33 ms | 13.94 ms | **1.49x** |
| Direct start at 4,000/s, no steps, p50 | 3.15 ms | 3.07 ms | 0.97x |

DBOS was level or ahead in two places: direct starts at 4,000/s, and p99 with 10 KB payloads through a queue.

## DBOS's own workloads

The start and queue workloads from [dbos-postgres-benchmark](https://github.com/dbos-inc/dbos-postgres-benchmark), ported from Python to DBOS's Rust crate so that both engines run in the same language. Workflows have no steps. DBOS's published results come from much larger servers and are not comparable with these.

### Direct start

48 connections. "Kept up" means that a run completed at least 99% of the offered rate.

| Engine | Offered | Kept up | p50 | p99 of each run |
|--------|---------|---------|-----|-----------------|
| durablegres | 1,000/s | 3 of 3 | **2.17 ms** | 3.3, 4.9, 5.3 ms |
| DBOS | 1,000/s | 3 of 3 | 3.02 ms | 13.0, 92.9, 109 ms |
| durablegres | 4,000/s | 3 of 3 | 3.15 ms | 6.3, 6.3, 78.5 ms |
| DBOS | 4,000/s | 3 of 3 | **3.07 ms** | **5.0, 5.1, 5.8 ms** |
| DBOS | 5,000/s | 3 of 3 | 3.29 ms | 5.4, 5.4, 5.7 ms |
| DBOS | 6,000/s | 2 of 3 | 4.07 ms | 16.3, 28.2, 38,601 ms |
| durablegres | 20,000/s | 3 of 3 | 4.22 ms | 12.2, 386, 453 ms |

durablegres was not tested above 20,000/s. Against the 6,000/s that DBOS reached in two of three runs, the lead is 3.33x.

### Queue

| Engine | Workers | Connections | Offered | Completed, median | Range |
|--------|---------|-------------|---------|-------------------|-------|
| durablegres | 1 | 32 | 16,000/s | **15,978/s** | 15,977 to 15,985 |
| DBOS | 1 | 32 | 6,000/s | 4,320/s | 3,136 to 4,807 |
| durablegres | 4 | 4 x 12 | 16,000/s | **11,636/s** | 11,593 to 13,434 |
| DBOS | 4 | 4 x 12 | 8,000/s | 4,649/s | 4,406 to 4,659 |

durablegres kept up with everything offered to one worker, so its limit there is higher. Four workers were slower than one: they share one Postgres on the same laptop, and smaller pools make smaller batches.

## Steps

### Where latency breaks down

![p99 latency against offered load for durablegres and DBOS](benchmark-knee.svg)

10 steps per workflow, direct start, 64 connections. The knee is the highest rate tested at which the median run completed at least 99% of what was offered.

| Engine | Offered | Completed, median | p50 | p99, median | p99 range |
|--------|---------|-------------------|-----|-------------|-----------|
| durablegres | 2,500/s | 2,489/s | 33 ms | 49 ms | 47 to 54 ms |
| durablegres | **2,750/s** | 2,737/s | 37 ms | 127 ms | 104 to 223 ms |
| durablegres | 3,000/s | 1,316/s | 2.9 s | 12.7 s | 2.8 to 13.3 s |
| DBOS | 700/s | 698/s | 36 ms | 55 ms | 49 to 58 ms |
| DBOS | **900/s** | 897/s | 48 ms | 60 ms | 57 to 66 ms |
| DBOS | 1,000/s | 845/s | 3.0 s | 3.3 s | 1.8 to 8.6 s |

Past the knee both engines complete less than they did just before it, because waiting work competes for the same connections. Run below the knee.

### Throughput under overload

10 steps per workflow, 64 connections. Both engines were offered more than they could complete: 4,000/s for durablegres and 1,600/s for DBOS.

| Engine | Completed, median | Range |
|--------|-------------------|-------|
| durablegres, direct start | **2,146/s** | 2,071 to 2,320 |
| durablegres, queue | **2,025/s** | 1,991 to 2,039 |
| DBOS, direct start | 758/s | 604 to 758 |
| DBOS, queue | 740/s | 696 to 781 |

### Latency

One step per workflow, 16 connections.

| Engine | p50 at 50/s | p99 at 50/s | p50 at 800/s | p99 of each run at 800/s |
|--------|-------------|-------------|--------------|--------------------------|
| durablegres, direct start | **4.88 ms** | **5.92 ms** | **4.47 ms** | **7.6, 10.1, 10.3 ms** |
| DBOS, direct start | 8.90 ms | 10.90 ms | 5.83 ms | 182, 1,010, 2,099 ms |
| durablegres, queue | 7.07 ms | 8.30 ms | 6.94 ms | 14.7, 27.3, 41.6 ms |
| DBOS, queue, 1 ms polling | 11.86 ms | 14.86 ms | 15.86 ms | 18.8, 1,456, 1,871 ms |
| DBOS, queue, 10 ms polling | 17.47 ms | 25.12 ms | 21.60 ms | 82.8, 1,798, 1,866 ms |

**p99 at 800/s varies between sessions.** The drive sometimes takes about 200 ms to flush, and every commit waits for it. Both engines hit these pauses. In an earlier session with a slightly older build, DBOS's direct start had a p99 of 10.6, 11.3 and 102 ms, and durablegres's was 6.9, 13.4 and 139 ms.

### Latency without the drive

The same workload at 800/s with Postgres in memory, which removes those pauses.

| Engine | p50 | p99 | p99 range |
|--------|-----|-----|-----------|
| durablegres, direct start | **2.00 ms** | **3.52 ms** | 3.47 to 3.53 |
| DBOS, direct start | 3.22 ms | 4.91 ms | 4.72 to 5.25 |
| durablegres, queue | 5.02 ms | 8.93 ms | 8.86 to 8.96 |
| DBOS, queue, 1 ms polling | 6.54 ms | 9.79 ms | 9.62 to 10.23 |

durablegres's p99 is 1.39x lower for direct starts and 1.10x lower through a queue, with no overlap between runs.

### 10 KB payloads

Three steps per workflow at 200/s, each returning 10 KB of random text. 16 connections.

| Engine | p50 | p99 of each run |
|--------|-----|-----------------|
| durablegres, direct start | **9.33 ms** | 16.2, 16.6, 130 ms |
| DBOS, direct start | 13.94 ms | 18.5, 51.9, 53.2 ms |
| durablegres, queue | 13.74 ms | 130, 134, 141 ms |
| DBOS, queue, 1 ms polling | 18.64 ms | **62.7, 66.9, 126 ms** |

## What limits durablegres

Postgres. At 2,000 workflows/s with 10 steps each, Postgres used about 2.2 CPU cores, the worker and load generator together 0.8, and Docker's port proxy 0.7. Saving steps was about 60% of the time Postgres spent running queries.

A step costs one round trip and one WAL flush, and steps from different workflows share both under load.

### Effect of each optimization

Each row compares the code just before and after that change, so the rows do not add up. Runs are medians of three unless noted.

| Change | Workload | Before | After |
|--------|----------|--------|-------|
| Ownership check and step insert in one statement | 10 steps, maximum | 425/s | 560/s |
| 64 connections instead of 16 | 10 steps, maximum | 560/s | 799/s or more |
| Batched `NOTIFY` wake-ups instead of polling alone | 1 step at 50/s, p50 | 44.5 ms | 6.3 ms |
| Journal read once, no connection check per query, row lock instead of row rewrite | 10 steps, maximum, one run | 688/s | 1,481/s |
| Direct start instead of the queue | 1 step at 800/s, p50, one run | 6.5 ms | 3.9 ms |
| Index on running workflows | Lease check with 1M finished workflows | 133 ms | 0.05 ms |
| One cached query plan for batches | 1 step at 800/s, step p50 | 1.73 ms | 1.66 ms |

- The first row is a median of five runs before and three after.
- The index costs about 5% of maximum throughput with 10 steps.
- Cached plans did not change maximum throughput. They halved the time Postgres spent on step saves at 200/s.
- Grouping writes from different workflows into one commit is measured separately below.
- Capping how many workflows a worker claims at once did not help. Without steps, a cap of 8 cut throughput from 16,117/s to 2,216/s. With 10 steps it made no clear difference.

### Batching and failures

Workflows with 10 steps, 100 at a time, from a full queue. Medians of three runs, except crashes, which are medians of six. Speeds use batches of 32, now the default. The failure rows were measured with batches of 128.

| | No batching | Batching |
|---|-------------|----------|
| Steps/s, 10 connections | 5,685 | **30,174** |
| Steps/s, 64 connections | 26,082 | **30,054** |
| Finished steps run again after repeated disconnects | 0 | 0 |
| Finished steps lost when the process is killed | 23.5 | 1 |

Batching helps most when connections are scarce, and little when they are not. Batches of 8 were slower than no batching at 64 connections, and batches of 128 were no faster than 32. Setting `commit_delay` instead of batching gave between 2,690 and 24,789 steps/s.

The other tables on this page were measured with batches of 128.

## Method

- **Load:** workflows arrive at a fixed rate whether or not earlier ones have finished. Latency runs from the scheduled arrival to the final status update, so stalls are not hidden. It excludes the flush of that last commit. DBOS records whole milliseconds.
- **Runs:** three per engine, taking turns, each on a new database, with 15 s to settle and 5 s of warm-up. Measured for 10 to 45 s.
- **Knee sweep:** measured later the same day, in two sessions, with 5 s to settle and 10 s of measurement. It includes the cached query plans. The other tables were measured just before that change.
- **Validity:** a run fails unless exactly the expected workflows and steps are recorded. No run failed, and none was dropped.
- **Heat:** each run waits for the CPU to cool, up to 90 s, and is repeated if the CPU throttles. None needed repeating.
- **Limits:** 100 concurrent workflows per worker with steps and 1,000 without, except DBOS direct starts, which have no limit. Connection budgets match, except that DBOS's queue gets one extra because durablegres uses one for notifications.
- **Hardware:** Intel i7-13620H with turbo off, 16 GB RAM, consumer NVMe drive, Postgres 17.12 in Docker with default settings. `fsync` and `synchronous_commit` were on, except in the in-memory test.

## What the comparison leaves out

- DBOS does more, including schedules, rate limits, partitioned queues, streams and support for several languages. It stores more columns and indexes per workflow, and some of the difference is the cost of features durablegres lacks. Its partitioned queue and stream benchmarks have no equivalent here.
- DBOS for Rust is before 1.0. Its developers say it lacks some performance work already done in their Python and TypeScript versions.
- durablegres was optimized against these workloads. DBOS was tuned only through its polling interval, concurrency and pool size.
- Servers with many cores, and workers on separate machines, were not tested. DBOS publishes results for both.

## Reproducing it

```sh
./bench/run.sh all
```

This runs every benchmark above three times and takes about two hours. It needs Docker, Python 3 and a Postgres container named `pg` on port 5432. Results, a summary and the chart are written to `bench/results`.

| Suite | Section |
|-------|---------|
| `start`, `queue` | DBOS's own workloads |
| `knee`, `steps` | Where latency breaks down, throughput under overload |
| `latency`, `memory`, `payload` | Latency, latency without the drive, 10 KB payloads |

Run one with `./bench/run.sh latency`. Set `RUNS` to change the number of runs. For the hardware settings used here, turn off CPU turbo first.

**How well it reproduces.** The start, queue and overload suites were repeated three times later the same day, and the others once. Throughput and p50 were within 20% of the tables above, except:

| Workload | Table | Repeat |
|----------|-------|--------|
| durablegres, start at 1,000/s, p50 | 2.17 ms | 2.92 ms |
| durablegres, queue, 4 workers | 11,636/s | 14,059/s |
| DBOS, queue, 1 worker | 4,320/s | 3,145/s |
| DBOS, 10 steps, direct start, overloaded | 758/s | 602/s |
| DBOS, 1 step at 800/s, queue, 1 ms polling, p50 | 15.86 ms | 11.86 ms |

One of three DBOS repeats at 5,000 starts/s fell to 1,066/s; the other two kept up. p50 under overload and p99 vary more than this, because they depend on how long the backlog grows and on drive stalls.

For other settings, run it without a suite:

```sh
ENGINES="durable dbos-direct" RUNS=3 DURATION=45 STEP_COUNTS=1 RATES="50 800" ./bench/run.sh
```

The engines are `durable` (queue), `durable-direct`, `dbos` (10 ms polling), `dbos-1ms`, `dbos-default` and `dbos-direct`. `STEP_COUNTS=0` runs workflows without steps. `POOL`, `CONCURRENCY`, `WORKERS`, `ENQUEUE_POOL`, `CLAIM_BATCH`, `WRITE_BATCH`, `PAYLOAD` (bytes) and `SETTLE` set the rest.
