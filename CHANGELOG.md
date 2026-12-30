# Changelog

## Unreleased

### Added

- Tracing spans for every workflow run and executed step.
- Metrics through the `metrics` crate, sampled every `WorkerConfig::metrics_every`. `examples/worker.rs` serves them to Prometheus when `METRICS_ADDR` is set.
- `durablegres show`, `--json`, `--help` and `--version`.
- `compose.yaml` for a local Postgres.

### Changed

- The CLI exits with code 2 on wrong usage. It used to exit with 0.

## 0.1.0-alpha.1 - 2026-12-30

First release on crates.io.

- Checkpointed steps with retries and idempotency keys, and transactional steps.
- Queues with leases, heartbeats and fencing.
- Durable sleep, signals, events, child workflows and sagas.
- Versioning with patches and `app_version`, and replay tests from exported journals.
- A limit on repeated crashes.
- Batched writes.
