# Contributing

## Setup

```sh
docker run -d --name pg -e POSTGRES_PASSWORD=pg -p 5432:5432 postgres:17
```

## Tests

```sh
cargo test
cargo test --features failpoints --test crash_points -- --nocapture
cargo test --features failpoints --test crash_points random -- --ignored --nocapture
```

| Command | Covers |
|---------|--------|
| `cargo test` | Unit and integration tests, and replay of recorded journals |
| `crash_points` | A crash at every [failpoint](docs/invariants.md#failpoints) |
| `crash_points random` | 1,000 runs with workers killed and paused at random |

`CRASH_FILTER` selects failpoint cases by name. `CHAOS_RUNS` sets the number of random runs.

## Proof scripts

| Script | Shows |
|--------|-------|
| `scripts/crash_test.sh` | One charge per idempotency key across a crash |
| `scripts/tx_crash_test.sh` | A transactional step applies once |
| `scripts/worker_proof.sh` | Workers being killed and taken over |
| `scripts/timer_signal_proof.sh` | Sleeps and signals across restarts |
| `scripts/saga_proof.sh` | Compensation finishing after a crash |
| `scripts/version_proof.sh` | Old and new code running side by side |

`crash_test.sh` and `tx_crash_test.sh` need the example binaries built first, and `crash_test.sh` needs the payments service running (`cargo run -p fake-payments`).

## Benchmarks

`bench/run.sh all` reproduces [docs/benchmarks.md](docs/benchmarks.md). `bench/run.sh` alone runs a sweep set by `RATES`, `STEP_COUNTS`, `RUNS` and `DURATION`. Run it on an idle machine.

## Changing workflow code

`tests/replay.rs` replays the journals in `tests/fixtures`. If it fails, your change would break running workflows: guard it with `ctx.patched`. To record a new journal, run `durablegres export <workflow-id>`.
