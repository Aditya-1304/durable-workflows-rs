# durablegres: Postgres-Native Durable Execution for Rust

#### [Design](docs/design.md) • [Guarantees](docs/guarantees.md) • [Crash report](docs/crash-report.md) • [Benchmarks](docs/benchmarks.md) • [Examples](examples) • [Contributing](CONTRIBUTING.md)

---

> [!NOTE]
> APIs and the database schema may change before 1.0.

![A worker is killed with kill -9 and a new worker finishes the order](docs/kill-9.gif)

This is [`examples/shop.rs`](examples/shop.rs) with a 2 second lease. With the default settings, a killed workflow resumes within about 45 seconds.

## What is durablegres?

durablegres is a Rust library for writing workflows that survive crashes and restarts. It needs only Postgres: there is no separate server or orchestrator.

Each step of a workflow is checkpointed in Postgres. When a process dies, another worker runs the workflow again from the top, answers finished steps from their checkpoints and continues from the first unfinished one.

```rust
async fn order(ctx: &mut WorkflowCtx, id: u32) -> anyhow::Result<()> {
    ctx.step("reserve", || reserve(id)).await?;
    ctx.step_with_key("charge", |key| charge(id, key)).await?;
    let approval: Option<String> = ctx.recv("approval", Duration::from_secs(86_400)).await?;
    if approval.is_some() {
        ctx.step("ship", || ship(id)).await?;
    }
    Ok(())
}
```

```rust
let pool = durablegres::connect(&database_url).await?;

let mut registry = Registry::new();
registry.register("order", |ctx, id: u32| Box::pin(order(ctx, id)));

queue::enqueue(&pool, "orders", "order", 42.into(), Default::default()).await?;

worker::run(pool, Arc::new(registry), WorkerConfig::new("orders"), async {
    let _ = tokio::signal::ctrl_c().await;
})
.await?;
```

## Features

| Feature | API |
|---------|-----|
| Checkpointed steps, with retries | `step`, `step_with_options` |
| Idempotency keys | `step_with_key` |
| Database writes committed with their checkpoint | `tx_step` |
| Recorded time and randomness | `now`, `random_u64`, `uuid` |
| Queues, leases and fencing | `queue::enqueue`, `worker::run` |
| Immediate start inside a worker process | `Worker::start` |
| Limit on repeated crashes | `WorkerConfig::max_recoveries`, `queue::resume` |
| Durable sleep | `sleep` |
| Signals and events | `recv`, `signal::send`, `set_event`, `signal::get_event` |
| Child workflows | `start_child` |
| Sagas | `saga_step`, `Saga::compensate` |
| Versioning | `patched`, `deprecate_patch`, `app_version` |
| Tracing spans and metrics | `tracing`, `metrics` |

## Getting started

You need a recent stable Rust toolchain and Docker.

```sh
git clone https://github.com/Aditya-1304/durable-workflows-rs
cd durable-workflows-rs
docker compose up -d --wait
cargo run --example worker -- enqueue 10
STEP_MS=5000 cargo run --example worker -- work
```

Stop the worker mid-run with `pkill -9 -f 'examples/worker work'`, then start it again. Unfinished workflows resume within about 45 seconds, once their lease expires, and finished steps do not run again.

Set `METRICS_ADDR=127.0.0.1:9187` on the worker to serve Prometheus metrics at that address.

To use the library in your own project:

```toml
[dependencies]
durablegres = "0.1"
```

Migrations run when you call `durablegres::connect`.

## CLI

```sh
cargo install durablegres
```

| Command | Does |
|---------|------|
| `durablegres list` | Shows the newest workflows. Filter with `--status`, `--name`, `--queue` and `--limit` |
| `durablegres show <id>` | Shows one workflow and its steps. `--watch` keeps it updated |
| `durablegres signal <id> <topic> '<json>'` | Sends a message to a workflow |
| `durablegres cancel <id>` | Stops a workflow that has not finished |
| `durablegres resume <id>` | Queues a crashed workflow again |
| `durablegres fork <id> --from-step <n>` | Copies a workflow and runs it again from a step |
| `durablegres export <id>` | Prints a workflow as a replay test fixture |

An `<id>` can be the last 8 characters that `list` prints. `show last` shows the newest workflow. Add `--json` for JSON output, and run `durablegres help <command>` for examples.

The CLI reads `DATABASE_URL`, which defaults to `postgres://postgres:pg@localhost:5432/postgres`. It never changes the database schema.

## Examples

- [`shop`](examples/shop.rs): the order in the recording above.
- [`order`](examples/order.rs): a payment with an idempotency key, plus recovery and replay.
- [`wallet`](examples/wallet.rs): a transactional step.
- [`worker`](examples/worker.rs): queue workers.
- [`trip`](examples/trip.rs): a saga and child workflow fan-out.
- [`checkout`](examples/checkout.rs): deploying new code while workflows are running.

## Limitations

- Steps run at least once. Use idempotency keys for external calls.
- Workflow code must be deterministic.
- Postgres is a single point of failure.
- There is no dashboard, scheduling, rate limiting, timeouts, parallel steps or streams.

## License

[MIT](LICENSE) © 2026 Aditya Mandal
