//! Durable workflows for Rust on Postgres.
//!
//! durablegres is a library for writing workflows that survive crashes and restarts. A workflow is
//! an ordinary async function made of steps. The result of each step is saved in Postgres, so when a
//! process dies, another worker picks the workflow up and continues from the first unfinished step.
//!
//! Postgres is the only dependency. There is no separate server or orchestrator to run: your
//! application is the worker.
//!
//! # Getting started
//!
//! Add durablegres to your project, along with the crates used in the example below:
//!
//! ```toml
//! [dependencies]
//! durablegres = "0.1"
//! anyhow = "1"
//! tokio = { version = "1", features = ["full"] }
//! ```
//!
//! This program defines a workflow with two steps, enqueues one run of it and starts a worker:
//!
//! ```no_run
//! use std::sync::Arc;
//!
//! use durablegres::{
//!     ctx::WorkflowCtx,
//!     queue,
//!     registry::Registry,
//!     worker::{self, WorkerConfig},
//! };
//!
//! async fn reserve(order_id: u32) -> anyhow::Result<String> {
//!     Ok(format!("reservation-{order_id}"))
//! }
//!
//! async fn charge(order_id: u32, idempotency_key: String) -> anyhow::Result<()> {
//!     println!("charging order {order_id} with key {idempotency_key}");
//!     Ok(())
//! }
//!
//! async fn order(ctx: &mut WorkflowCtx, order_id: u32) -> anyhow::Result<String> {
//!     let reservation = ctx.step("reserve", || reserve(order_id)).await?;
//!     ctx.step_with_key("charge", |key| charge(order_id, key)).await?;
//!     Ok(reservation)
//! }
//!
//! #[tokio::main]
//! async fn main() -> anyhow::Result<()> {
//!     let pool = durablegres::connect("postgres://postgres:pg@localhost:5432/postgres").await?;
//!
//!     let mut registry = Registry::new();
//!     registry.register("order", |ctx, order_id: u32| Box::pin(order(ctx, order_id)));
//!
//!     queue::enqueue(&pool, "orders", "order", 42.into(), Default::default()).await?;
//!
//!     worker::run(pool, Arc::new(registry), WorkerConfig::new("orders"), async {
//!         let _ = tokio::signal::ctrl_c().await;
//!     })
//!     .await
//! }
//! ```
//!
//! [`connect`] creates the tables durablegres needs. If you kill this program between the two steps
//! and start it again, the interrupted order continues with `charge` and does not repeat `reserve`.
//! It resumes once its lease expires, which takes up to about 45 seconds with the default settings.
//! The restarted program also enqueues a new order, which runs right away.
//!
//! # How it works
//!
//! Every operation on [`WorkflowCtx`](ctx::WorkflowCtx) takes the next step number and records its
//! result in Postgres. The recorded results of a workflow are its *journal*.
//!
//! To resume a workflow, a worker runs its function again from the top. Operations that are already
//! in the journal return their saved result without running. The first one that is not in the journal
//! runs normally, and the workflow continues from there.
//!
//! # Writing workflows
//!
//! ## Workflow code must be deterministic
//!
//! Because the function is run again on recovery, it must call the same operations in the same order
//! when given the same input and the same step results. Put anything that can change between runs
//! inside a step: network calls, database queries, file access, and reading the environment.
//!
//! For time and randomness, use [`now`](ctx::WorkflowCtx::now),
//! [`random_u64`](ctx::WorkflowCtx::random_u64) and [`uuid`](ctx::WorkflowCtx::uuid), which record
//! the value from the first run.
//!
//! If the code asks for a different operation than the journal has, the workflow stops with the
//! status `NONDETERMINISTIC`. To change the code of workflows that are still running, see
//! [`version`].
//!
//! ## Steps run at least once
//!
//! A step whose result was saved does not run again. If the process dies after the step does its work
//! but before the result is saved, the step runs again. Choose the kind of step that fits the work:
//!
//! | The step | Use |
//! |----------|-----|
//! | Is safe to repeat | [`step`](ctx::WorkflowCtx::step) |
//! | Calls an external service that accepts an idempotency key | [`step_with_key`](ctx::WorkflowCtx::step_with_key) |
//! | Writes to the same Postgres database | [`tx_step`](ctx::WorkflowCtx::tx_step) |
//! | Must be undone if a later step fails | [`saga_step`](ctx::WorkflowCtx::saga_step) |
//!
//! Steps are attempted once by default. Pass [`StepOptions`](retry::StepOptions) to retry them.
//!
//! ## Return errors you do not handle
//!
//! durablegres uses errors to stop a workflow that is suspended or that another worker has taken
//! over. Pass errors from `WorkflowCtx` up with `?`. If you want to handle a failed step, match on
//! [`Error::StepFailed`](error::Error::StepFailed) and return everything else. The [`error`] module
//! has an example.
//!
//! # Starting workflows
//!
//! | Function | Runs the workflow |
//! |----------|-------------------|
//! | [`queue::enqueue`] | On any worker of the queue |
//! | [`Worker::start`](worker::Worker::start) | In this process at once if the worker has room, otherwise through the queue |
//! | [`WorkflowCtx::start_child`](ctx::WorkflowCtx::start_child) | As a child of the current workflow |
//! | [`executor::start_workflow`] | In the calling task, without a worker or a lease |
//!
//! # Waiting
//!
//! A workflow can wait for minutes or months. While it is suspended it does not occupy a worker, and
//! it survives restarts and deploys.
//!
//! - [`sleep`](ctx::WorkflowCtx::sleep) waits for a duration.
//! - [`recv`](ctx::WorkflowCtx::recv) waits for a message sent with [`signal::send`].
//! - [`ChildHandle::result`](child::ChildHandle::result) waits for a child workflow.
//!
//! # Workflow status
//!
//! The status of each workflow is stored in the `workflows` table. The `durablegres` command line
//! tool, installed with `cargo install durablegres`, lists and inspects workflows.
//!
//! | Status | Meaning |
//! |--------|---------|
//! | `ENQUEUED` | Waiting for a worker, a timer or a signal |
//! | `RUNNING` | Owned by a worker |
//! | `SUCCESS` | The function returned `Ok` |
//! | `ERROR` | The function returned an error |
//! | `CANCELLED` | Stopped with [`queue::cancel`] |
//! | `CRASHED` | Stopped after repeated crashes without progress. [`queue::resume`] tries it again |
//! | `NONDETERMINISTIC` | The code no longer matches the journal |
//!
//! # Limitations
//!
//! - Steps of one workflow run one at a time. Use child workflows to run work in parallel.
//! - There is no scheduling, rate limiting or workflow timeout.
//! - Inputs and results are stored as JSON, unencrypted.
//! - APIs and the database schema may change before 1.0.
//!
//! # Further reading
//!
//! - [Design](https://github.com/Aditya-1304/durable-workflows-rs/blob/main/docs/design.md)
//! - [Guarantees](https://github.com/Aditya-1304/durable-workflows-rs/blob/main/docs/guarantees.md)
//! - [Examples](https://github.com/Aditya-1304/durable-workflows-rs/tree/main/examples)

use std::time::Duration;

use sqlx::{Connection, PgPool, postgres::PgPoolOptions};

mod batch;
pub mod child;
pub mod ctx;
pub mod error;
pub mod executor;
pub mod failpoint;
pub mod fixture;
mod notify;
mod persist;
pub mod queue;
pub mod registry;
pub mod replay;
pub mod retry;
pub mod saga;
pub mod signal;
mod stats;
pub mod version;
pub mod worker;

const TRUST_IDLE: Duration = Duration::from_secs(1);

/// Returns the connection pool settings used by [`connect`].
///
/// The pool has at most 10 connections. A connection is checked before use only if it has been idle
/// for a second or more, which saves a round trip on most queries.
///
/// Steps wait for a free connection, so a busy worker benefits from a larger pool. Change the
/// settings and pass them to [`connect_with`]:
///
/// ```no_run
/// # async fn example(url: &str) -> anyhow::Result<()> {
/// let options = durablegres::pool_options().max_connections(50);
/// let pool = durablegres::connect_with(url, options).await?;
/// # Ok(())
/// # }
/// ```
pub fn pool_options() -> PgPoolOptions {
    PgPoolOptions::new()
        .max_connections(10)
        .test_before_acquire(false)
        .before_acquire(|conn, meta| {
            Box::pin(async move { Ok(meta.idle_for < TRUST_IDLE || conn.ping().await.is_ok()) })
        })
}

/// Connects to Postgres and creates or updates the durablegres tables.
///
/// Uses the settings from [`pool_options`]. To change them, use [`connect_with`].
///
/// # Using sqlx migrations in your application
///
/// durablegres runs its migrations with sqlx, which records them in a table named
/// `_sqlx_migrations`. If your application also uses `sqlx::migrate!`, give durablegres its own
/// schema or database. In a shared schema, each set of migrations fails because it finds the other's
/// records.
///
/// To use a separate schema, create it and set `search_path` in the URL:
///
/// ```text
/// postgres://user:password@localhost:5432/app?options=-csearch_path%3Ddurable
/// ```
///
/// Queries made through the returned pool then use that schema too, so refer to your own tables by
/// their full name, such as `public.orders`.
///
/// # Errors
///
/// Returns an error if the connection or a migration fails.
pub async fn connect(url: &str) -> anyhow::Result<PgPool> {
    connect_with(url, pool_options()).await
}

/// Connects to Postgres with your own pool settings and creates or updates the durablegres tables.
///
/// Start from [`pool_options`] to keep the other defaults. See [`connect`] for details.
pub async fn connect_with(url: &str, options: PgPoolOptions) -> anyhow::Result<PgPool> {
    let pool = options.connect(url).await?;
    sqlx::migrate!().run(&pool).await?;
    Ok(pool)
}
