# Benchmarks

durable compared with DBOS Transact for Rust 0.7.0, on the same Postgres and with the same load generator. Measured on 28 December 2026.

These numbers come from one laptop running steps that do nothing. They show engine overhead, not application performance: steps that do real work narrow every gap below.

## Results

### Maximum throughput

10 steps per workflow, 1,600 workflows/s offered, 64 connections. Three runs, sorted by throughput.

| Engine | Workflows/s, median | Range | Step p50 |
|--------|---------------------|-------|----------|
| durable, `Worker::start` | **1,472** | 1,089 to 1,557 | 5.0 ms |
| durable, queue | **1,470** | 1,137 to 1,527 | 4.7 ms |
| DBOS, no queue | 356 | 301 to 369 | 4,915 ms |
| DBOS, queue | 347 | 341 to 404 | 13.7 ms |

DBOS does better with a smaller backlog. Offered 800/s in an earlier session, its queue completed 476/s and its no-queue mode 429/s.

DBOS starts every workflow at once in no-queue mode, so its steps wait for a connection under overload. `Worker::start` queues work once the worker is full.

### Latency at 50 workflows/s

One step per workflow, 16 connections. Median of three runs, with the p99 of each run.

| Engine | p50 | p99 of each run |
|--------|-----|-----------------|
| durable, `Worker::start` | **4.0 ms** | 4.7, 26.0, 27.8 ms |
| durable, queue | 4.5 ms | **5.8, 6.1, 6.1 ms** |
| DBOS, no queue | 5.0 ms | 6.4, 7.0, 7.1 ms |
| DBOS, queue, 1 ms polling | 6.4 ms | 8.5, 9.2, 9.3 ms |
| DBOS, queue, 10 ms polling | 11.9 ms | 17.8, 17.9, 18.1 ms |

In four more alternating runs each, p99 was 4.6, 4.8, 5.6 and 18.8 ms for `Worker::start`, and 6.2, 6.5, 6.6 and 18.3 ms for DBOS without a queue. The slow runs are unexplained.

### Latency at 800 workflows/s

| Engine | p50 | p99 of each run |
|--------|-----|-----------------|
| durable, `Worker::start` | **4.1 ms** | 5.8, 10.7, 62.3 ms |
| DBOS, no queue | 4.8 ms | **8.0, 8.2, 8.6 ms** |
| durable, queue | 6.2 ms | 50.4, 54.1, 129.5 ms |
| DBOS, queue, 1 ms polling | 14.0 ms | 198, 635, 905 ms |
| DBOS, queue, 10 ms polling | 15.6 ms | 24.2, 27.9, 117 ms |

**p99 at this rate does not rank the engines.** The drive sometimes takes about 200 ms to flush, and every commit waits for it. In a separate traced session, each run with a p99 above 100 ms overlapped such a flush: two of three for durable's queue and two of three for DBOS without a queue. The runs without one had a p99 of 11.7 ms for durable's queue, 6.7 ms for `Worker::start` and 6.9 ms for DBOS without a queue.

## Method

- **Load:** workflows arrive at a fixed rate whether or not earlier ones have finished. Latency runs from the scheduled arrival to the final status update, so stalls are not hidden. It excludes the flush of that last commit.
- **Runs:** three per engine, taking turns, each on a new database, with 15 s to settle and 5 s of warm-up. Measured for 15 s (throughput) or 20 s (latency).
- **Validity:** a run fails unless exactly the expected workflows and steps are recorded.
- **Limits:** 100 concurrent workflows per worker, except DBOS without a queue, which has no limit. Connection budgets match: DBOS's queue gets one extra connection because durable uses one for notifications.
- **Hardware:** Intel i7-13620H, 16 GB RAM, consumer NVMe drive, Postgres 17.12 in Docker with default settings, `fsync` and `synchronous_commit` on.

## What the comparison leaves out

- DBOS does more, including schedules, rate limits, streams and support for several languages. It stores more columns and indexes per workflow, and some of the difference is the cost of features durable lacks.
- durable was optimized against this benchmark. DBOS was tuned only through its polling interval, concurrency and pool size. With its default one-second polling, p50 was about 520 ms at 50/s.
- Larger servers, several workers and large payloads were not tested.

## Running it

```sh
ENGINES="durable durable-direct dbos dbos-1ms dbos-direct" \
  RUNS=3 DURATION=20 STEP_COUNTS=1 RATES="50 800" ./bench/run.sh
```

Needs a Postgres container named `pg`. Results are written to `bench/results`.
