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
| 10 steps, queue | 2,025/s | 740/s | **2.74x** |
| 10 steps, direct start | 2,146/s | 758/s | **2.83x** |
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

### Maximum throughput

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

## Method

- **Load:** workflows arrive at a fixed rate whether or not earlier ones have finished. Latency runs from the scheduled arrival to the final status update, so stalls are not hidden. It excludes the flush of that last commit. DBOS records whole milliseconds.
- **Runs:** three per engine, taking turns, each on a new database, with 15 s to settle and 5 s of warm-up. Measured for 10 to 45 s.
- **Validity:** a run fails unless exactly the expected workflows and steps are recorded. No run failed, and none was dropped.
- **Heat:** each run waits for the CPU to cool, up to 90 s, and is repeated if the CPU throttles. None needed repeating.
- **Limits:** 100 concurrent workflows per worker with steps and 1,000 without, except DBOS direct starts, which have no limit. Connection budgets match, except that DBOS's queue gets one extra because durablegres uses one for notifications.
- **Hardware:** Intel i7-13620H with turbo off, 16 GB RAM, consumer NVMe drive, Postgres 17.12 in Docker with default settings. `fsync` and `synchronous_commit` were on, except in the in-memory test.

## What the comparison leaves out

- DBOS does more, including schedules, rate limits, partitioned queues, streams and support for several languages. It stores more columns and indexes per workflow, and some of the difference is the cost of features durablegres lacks. Its partitioned queue and stream benchmarks have no equivalent here.
- durablegres was optimized against these workloads. DBOS was tuned only through its polling interval, concurrency and pool size.
- Servers with many cores, and workers on separate machines, were not tested. DBOS publishes results for both.

## Running it

```sh
ENGINES="durable durable-direct dbos dbos-1ms dbos-direct" \
  RUNS=3 DURATION=45 STEP_COUNTS=1 RATES="50 800" ./bench/run.sh
```

Needs a Postgres container named `pg`. Results are written to `bench/results`. `STEP_COUNTS=0` runs workflows without steps. `POOL`, `CONCURRENCY`, `WORKERS`, `ENQUEUE_POOL` and `PAYLOAD` (bytes) set the rest.
