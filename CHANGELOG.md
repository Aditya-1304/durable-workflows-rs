# Changelog

## 0.1.0 - 2026-12-30

### Added

- Tracing spans for every workflow run and executed step.
- Metrics through the `metrics` crate, sampled every `WorkerConfig::metrics_every`. `examples/worker.rs` serves them to Prometheus when `METRICS_ADDR` is set.
- `durablegres show`, with `--watch` for live updates.
- Short workflow ids, and filters for `durablegres list`.
- `--json`, `--version`, and help with examples for every command.
- `compose.yaml` for a local Postgres.

### Changed

- The default `app_version` is now the fixed string `default`. It was the version of durablegres, so upgrading the crate left unfinished workflows without a worker. To move unfinished workflows from 0.1.0-alpha.1, stop the old workers and run:

  ```sql
  UPDATE workflows SET app_version = 'default'
  WHERE app_version = '0.1.0-alpha.1' AND status IN ('ENQUEUED', 'RUNNING', 'CRASHED');
  ```

- The CLI exits with code 2 on wrong usage. It used to exit with 0.
- The CLI no longer runs migrations. Your application still does.
- `durablegres fork` keeps the original's `app_version` unless you pass another. It used the CLI's own version.
- `durablegres list` prints short ids, ages and details, and 20 rows instead of 50.

## 0.1.0-alpha.1 - 2026-12-30

First release on crates.io.

- Checkpointed steps with retries and idempotency keys, and transactional steps.
- Queues with leases, heartbeats and fencing.
- Durable sleep, signals, events, child workflows and sagas.
- Versioning with patches and `app_version`, and replay tests from exported journals.
- A limit on repeated crashes.
- Batched writes.
