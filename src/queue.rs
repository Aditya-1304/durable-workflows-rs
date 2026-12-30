//! Queues of workflows.
//!
//! A queue is a name. It needs no setup: enqueue workflows under a name and run a
//! [worker](crate::worker) with the same name.
//!
//! ```no_run
//! use durablegres::queue::{self, EnqueueOptions};
//!
//! # async fn example(pool: sqlx::PgPool) -> anyhow::Result<()> {
//! let options = EnqueueOptions {
//!     priority: -1,
//!     ..Default::default()
//! };
//! let id = queue::enqueue(&pool, "orders", "order", 42.into(), options).await?;
//! # Ok(())
//! # }
//! ```
//!
//! This module also has the operations for managing workflows: [`cancel`], [`resume`] and [`fork`].
//!
//! [`claim`], [`heartbeat`], [`release`], [`release_owned`] and [`reap`] are the building blocks of
//! the worker. You do not need them when you use [`worker::run`](crate::worker::run).

use std::{collections::BTreeSet, time::Duration};

use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{batch::StartWrite, child, failpoint::crash_point, notify, stats, version};

pub(crate) const DEFAULT_MAX_RECOVERIES: u32 = 20;

pub(crate) fn limit_column(max_recoveries: u32) -> i32 {
    i32::try_from(max_recoveries).unwrap_or(i32::MAX)
}

/// Options for [`enqueue`] and [`Worker::start`](crate::worker::Worker::start).
#[derive(Debug, Clone, Default)]
pub struct EnqueueOptions {
    /// The workflow id. A new one is generated if this is `None`.
    ///
    /// Starting a workflow with an id that already exists does nothing. Choose the id yourself to make
    /// it safe to repeat the call.
    pub id: Option<Uuid>,
    /// The priority within the queue. Lower numbers run first. Defaults to 0.
    ///
    /// Workflows with the same priority are claimed oldest first.
    pub priority: i32,
    /// The version of the code that should run this workflow.
    ///
    /// Only workers with the same version claim it. If this is `None`, [`enqueue`] uses
    /// [`version::DEFAULT`] and [`Worker::start`](crate::worker::Worker::start) uses the worker's
    /// version.
    pub app_version: Option<String>,
}

/// Adds a workflow to a queue and returns its id.
///
/// `name` is the name the workflow is [registered](crate::registry::Registry::register) under, and
/// `input` is its argument as JSON. The name is not checked here, since the caller does not have to
/// be a worker.
///
/// The workflow is durable once this returns.
pub async fn enqueue(
    pool: &PgPool,
    queue: &str,
    name: &str,
    input: Value,
    opts: EnqueueOptions,
) -> anyhow::Result<Uuid> {
    let id = opts.id.unwrap_or_else(Uuid::now_v7);

    let inserted = sqlx::query(
        "INSERT INTO workflows (id, name, input, status, queue_name, priority, app_version)
         VALUES ($1, $2, $3, 'ENQUEUED', $4, $5, $6)
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(id)
    .bind(name)
    .bind(input)
    .bind(queue)
    .bind(opts.priority)
    .bind(opts.app_version.as_deref().unwrap_or(version::DEFAULT))
    .execute(pool)
    .await?
    .rows_affected();

    if inserted == 1 {
        notify::wake(pool, queue.to_string()).await;
    }
    Ok(id)
}

/// A workflow this worker now owns. `epoch` must accompany every write.
#[derive(Debug, sqlx::FromRow)]
pub struct Claimed {
    /// The workflow id.
    pub id: Uuid,
    /// The registered name of the workflow.
    pub name: String,
    /// The input the workflow was started with.
    pub input: Value,
    /// The number of this claim. It goes up each time the workflow is claimed, and writes with an older
    /// number are rejected.
    pub epoch: i64,
    /// The parent workflow, if this is a child.
    pub parent_id: Option<Uuid>,
    pub(crate) waited: f64,
}

/// Claims up to `limit` workflows that are ready to run.
///
/// The caller owns them until `lease` runs out, and must extend it with [`heartbeat`]. Two callers
/// never claim the same workflow at once.
pub async fn claim(
    pool: &PgPool,
    executor_id: &str,
    queue: &str,
    limit: i64,
    lease: Duration,
    app_version: &str,
) -> anyhow::Result<Vec<Claimed>> {
    let max = DEFAULT_MAX_RECOVERIES;
    claim_with_limit(pool, executor_id, queue, limit, lease, app_version, max).await
}

pub(crate) async fn claim_with_limit(
    pool: &PgPool,
    executor_id: &str,
    queue: &str,
    limit: i64,
    lease: Duration,
    app_version: &str,
    max_recoveries: u32,
) -> anyhow::Result<Vec<Claimed>> {
    let claimed = sqlx::query_as::<_, Claimed>(
        "WITH picked AS MATERIALIZED (
             SELECT id, epoch, GREATEST(updated_at, not_before) AS ready_at FROM workflows
             WHERE status = 'ENQUEUED' AND queue_name = $2 AND app_version = $5
               AND (not_before IS NULL OR not_before <= now())
             ORDER BY priority, created_at
             LIMIT $3
             FOR UPDATE SKIP LOCKED
         )
         UPDATE workflows w
         SET status = 'RUNNING',
             executor_id = $1,
             epoch = w.epoch + 1,
             wait_reason = NULL,
             max_recoveries = $6,
             lease_expires_at = now() + make_interval(secs => $4),
             updated_at = now()
         FROM picked
         WHERE w.id = picked.id AND picked.epoch + 0 BETWEEN 0 AND 9223372036854775807
         RETURNING w.id, w.name, w.input, w.epoch, w.parent_id,
                   EXTRACT(EPOCH FROM now() - picked.ready_at)::float8 AS waited",
    )
    .bind(executor_id)
    .bind(queue)
    .bind(limit)
    .bind(lease.as_secs_f64())
    .bind(app_version)
    .bind(limit_column(max_recoveries))
    .fetch_all(pool)
    .await?;

    crash_point!("claim.after_commit", !claimed.is_empty());
    Ok(claimed)
}

pub(crate) async fn insert_running(pool: &PgPool, start: &StartWrite) -> anyhow::Result<bool> {
    let inserted = sqlx::query(
        "INSERT INTO workflows (id, name, input, status, queue_name, priority, app_version,
                                executor_id, epoch, lease_expires_at, max_recoveries)
         VALUES ($1, $2, $3, 'RUNNING', $4, $5, $6, $7, 1, now() + make_interval(secs => $8), $9)
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(start.id)
    .bind(&start.name)
    .bind(&start.input)
    .bind(&start.queue)
    .bind(start.priority)
    .bind(&start.app_version)
    .bind(&start.executor_id)
    .bind(start.lease.as_secs_f64())
    .bind(limit_column(start.max_recoveries))
    .execute(pool)
    .await?
    .rows_affected();
    Ok(inserted == 1)
}

/// Returns a claimed workflow to the queue. It can be claimed again after five seconds.
///
/// Does nothing if the workflow is no longer owned at `epoch`.
pub async fn release(pool: &PgPool, id: Uuid, epoch: i64) -> anyhow::Result<()> {
    sqlx::query(
        "UPDATE workflows
         SET status = 'ENQUEUED', executor_id = NULL, lease_expires_at = NULL,
             not_before = now() + interval '5 seconds', updated_at = now()
         WHERE id = $1 AND epoch = $2 AND status = 'RUNNING'",
    )
    .bind(id)
    .bind(epoch)
    .execute(pool)
    .await?;
    Ok(())
}

/// Extends the leases of workflows owned by `executor_id` to `lease` from now.
pub async fn heartbeat(
    pool: &PgPool,
    executor_id: &str,
    ids: &[Uuid],
    lease: Duration,
) -> anyhow::Result<()> {
    sqlx::query(
        "UPDATE workflows
         SET lease_expires_at = now() + make_interval(secs => $3)
         WHERE id = ANY($1) AND executor_id = $2 AND status = 'RUNNING'",
    )
    .bind(ids)
    .bind(executor_id)
    .bind(lease.as_secs_f64())
    .execute(pool)
    .await?;
    Ok(())
}

/// Returns workflows with an expired lease to their queues, and reports how many.
///
/// Covers every queue, but only workflows with the given version. Workflows that have crashed too
/// many times in a row without progress are stopped with the status `CRASHED` instead, and are not
/// counted in the result.
pub async fn reap(pool: &PgPool, app_version: &str) -> anyhow::Result<u64> {
    let queues: Vec<String> = sqlx::query_scalar(
        "WITH expired AS MATERIALIZED (
             SELECT w.id, w.crashes, w.crash_step, w.max_recoveries,
                    COALESCE((SELECT max(step_id) FROM steps WHERE workflow_id = w.id), -1) AS step
             FROM workflows w
             WHERE left(w.status, 7) = 'RUNNING' AND w.lease_expires_at < now()
               AND w.app_version = $1
             FOR UPDATE OF w SKIP LOCKED
         ), counted AS (
             SELECT id, step, max_recoveries, CASE WHEN step > crash_step THEN 1 ELSE crashes + 1 END AS crashes
             FROM expired
         )
         UPDATE workflows w
         SET status = 'ENQUEUED', executor_id = NULL, lease_expires_at = NULL,
             crashes = c.crashes, crash_step = c.step, updated_at = now()
         FROM counted c
         WHERE w.id = c.id AND c.crashes <= c.max_recoveries
         RETURNING w.queue_name",
    )
    .bind(app_version)
    .fetch_all(pool)
    .await?;
    let released = queues.len() as u64;
    for queue in BTreeSet::from_iter(queues) {
        notify::wake(pool, queue).await;
    }
    park_crashed(pool, app_version).await?;
    Ok(released)
}

async fn park_crashed(pool: &PgPool, app_version: &str) -> anyhow::Result<()> {
    let exhausted: Vec<Uuid> = sqlx::query_scalar(
        "SELECT id FROM workflows w
         WHERE left(status, 7) = 'RUNNING' AND lease_expires_at < now() AND app_version = $1
           AND crashes >= max_recoveries
           AND (max_recoveries = 0 OR NOT EXISTS (
               SELECT 1 FROM steps WHERE workflow_id = w.id AND step_id > w.crash_step))",
    )
    .bind(app_version)
    .fetch_all(pool)
    .await?;

    for id in exhausted {
        let mut tx = pool.begin().await?;
        let parked: Option<(Option<Uuid>, String)> = sqlx::query_as(
            "UPDATE workflows w
             SET status = 'CRASHED', executor_id = NULL, lease_expires_at = NULL,
                 crashes = crashes + 1, updated_at = now(),
                 error = format('crashed %s time(s) in a row without progress', crashes + 1)
             WHERE id = $1 AND status = 'RUNNING' AND lease_expires_at < now()
               AND crashes >= max_recoveries
             RETURNING parent_id, error",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((parent, error)) = parked else {
            continue;
        };
        let woken = match parent {
            Some(parent) => {
                child::notify_parent(&mut tx, parent, id, None, Some(error.clone())).await?
            }
            None => None,
        };
        tx.commit().await?;
        stats::crashed();
        tracing::error!(workflow_id = %id, "workflow stopped, resume it to try again: {error}");
        if let Some(queue) = woken {
            notify::wake(pool, queue).await;
        }
    }
    Ok(())
}

/// Resumes a workflow that was stopped after repeated crashes.
///
/// The workflow keeps its journal and gets a fresh crash count. Returns `false` if there is no
/// workflow with this id and the status `CRASHED`.
///
/// If the workflow is a child, its parent has already seen it fail and does not see the later result.
///
/// A workflow started with [`executor::start_workflow`](crate::executor::start_workflow) is not
/// queued. It runs at the next [`executor::recover`](crate::executor::recover).
pub async fn resume(pool: &PgPool, id: Uuid) -> anyhow::Result<bool> {
    let queue: Option<String> = sqlx::query_scalar(
        "UPDATE workflows
         SET status = CASE WHEN epoch = 0 THEN 'RUNNING' ELSE 'ENQUEUED' END, crashes = 0, error = NULL, not_before = NULL, updated_at = now()
         WHERE id = $1 AND status = 'CRASHED'
         RETURNING queue_name",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?;
    let Some(queue) = queue else {
        return Ok(false);
    };
    notify::wake(pool, queue).await;
    Ok(true)
}

pub(crate) async fn expire(pool: &PgPool, id: Uuid, epoch: i64) -> anyhow::Result<()> {
    sqlx::query(
        "UPDATE workflows SET lease_expires_at = now(), updated_at = now()
         WHERE id = $1 AND epoch = $2 AND status = 'RUNNING'",
    )
    .bind(id)
    .bind(epoch)
    .execute(pool)
    .await?;
    Ok(())
}

pub(crate) async fn may_recover(pool: &PgPool, id: Uuid) -> anyhow::Result<bool> {
    let status: Option<String> = sqlx::query_scalar(
        "WITH found AS (
             SELECT id, crashes, crash_step, max_recoveries,
                    COALESCE((SELECT max(step_id) FROM steps WHERE workflow_id = $1), -1) AS step
             FROM workflows WHERE id = $1 AND status = 'RUNNING'
         ), counted AS (
             SELECT id, step, max_recoveries,
                    CASE WHEN step > crash_step THEN 1 ELSE crashes + 1 END AS crashes
             FROM found
         )
         UPDATE workflows w
         SET crashes = c.crashes, crash_step = c.step, updated_at = now(),
             status = CASE WHEN c.crashes > c.max_recoveries THEN 'CRASHED' ELSE w.status END,
             error = CASE WHEN c.crashes > c.max_recoveries
                 THEN format('crashed %s time(s) in a row without progress', c.crashes) END
         FROM counted c
         WHERE w.id = c.id AND w.status = 'RUNNING'
         RETURNING w.status",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?;
    if status.as_deref() == Some("CRASHED") {
        stats::crashed();
        tracing::error!(workflow_id = %id, "workflow stopped after repeated crashes, resume it to try again");
    }
    Ok(status.as_deref() == Some("RUNNING"))
}

/// Returns every workflow owned by `executor_id` to its queue, and reports how many.
///
/// Workers call this when they shut down.
pub async fn release_owned(pool: &PgPool, executor_id: &str) -> anyhow::Result<u64> {
    let queues: Vec<String> = sqlx::query_scalar(
        "UPDATE workflows
         SET status = 'ENQUEUED', executor_id = NULL, lease_expires_at = NULL, updated_at = now()
         WHERE left(status, 7) = 'RUNNING' AND executor_id = $1
         RETURNING queue_name",
    )
    .bind(executor_id)
    .fetch_all(pool)
    .await?;
    let released = queues.len() as u64;
    for queue in BTreeSet::from_iter(queues) {
        notify::wake(pool, queue).await;
    }
    Ok(released)
}

/// Cancels a workflow that has not finished.
///
/// Returns `false` if the workflow does not exist or has already stopped.
///
/// A step that is already running is not interrupted, but its result is not saved and no further step
/// is saved after it. Cancelling does not run [compensations](crate::saga) and does not cancel
/// children. If the workflow is itself a child, its parent sees it fail.
pub async fn cancel(pool: &PgPool, id: Uuid) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;

    let cancelled: Option<Option<Uuid>> = sqlx::query_scalar(
        "UPDATE workflows
         SET status = 'CANCELLED', executor_id = NULL, lease_expires_at = NULL,
             not_before = NULL, wait_reason = NULL, updated_at = now()
         WHERE id = $1 AND status IN ('ENQUEUED', 'RUNNING')
         RETURNING parent_id",
    )
    .bind(id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some(parent_id) = cancelled else {
        return Ok(false);
    };
    let woken = match parent_id {
        Some(parent_id) => {
            let error = Some("cancelled".to_string());
            child::notify_parent(&mut tx, parent_id, id, None, error).await?
        }
        None => None,
    };

    tx.commit().await?;
    if let Some(queue) = woken {
        notify::wake(pool, queue).await;
    }
    Ok(true)
}

/// Copies a workflow and runs the copy from a given step.
///
/// The new workflow gets the input and the journal entries before `from_step`, and is added to the
/// same queue with the given version. Use it to run a failed workflow again after fixing the code,
/// without repeating the earlier steps. The original is not changed. Returns the id of the copy.
///
/// Steps that run in the copy get new idempotency keys, so an external call that the original already
/// made can take effect again.
///
/// # Errors
///
/// Returns an error if the workflow does not exist, if fewer than `from_step` steps are recorded, or
/// if a child was started before `from_step` and its result was not received by then.
pub async fn fork(
    pool: &PgPool,
    source: Uuid,
    from_step: i32,
    app_version: &str,
) -> anyhow::Result<Uuid> {
    let mut tx = pool.begin().await?;

    let recorded: Option<i64> = sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM steps WHERE workflow_id = w.id AND step_id < $2)
         FROM workflows w WHERE w.id = $1
         FOR UPDATE",
    )
    .bind(source)
    .bind(from_step)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(recorded) = recorded else {
        anyhow::bail!("no workflow with id {source}");
    };
    anyhow::ensure!(
        from_step >= 0 && recorded == i64::from(from_step),
        "cannot fork from step {from_step}: only {recorded} earlier steps are recorded"
    );

    let unfinished_children: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM steps c
         WHERE c.workflow_id = $1 AND c.step_id < $2 AND c.kind = 'child'
           AND NOT EXISTS (
             SELECT 1 FROM steps r
             WHERE r.workflow_id = $1 AND r.step_id < $2 AND r.kind = 'recv'
               AND r.name = 'durable::recv:__child_done:' || (c.output #>> '{}'))",
    )
    .bind(source)
    .bind(from_step)
    .fetch_one(&mut *tx)
    .await?;
    anyhow::ensure!(
        unfinished_children == 0,
        "cannot fork from step {from_step}: a child started before it reports only to the original"
    );

    let id = Uuid::now_v7();

    let queue: String = sqlx::query_scalar(
        "INSERT INTO workflows (id, name, input, status, queue_name, priority, app_version, epoch)
         SELECT $1, name, input, 'ENQUEUED', queue_name, priority, $3, 1
         FROM workflows WHERE id = $2
         RETURNING queue_name",
    )
    .bind(id)
    .bind(source)
    .bind(app_version)
    .fetch_one(&mut *tx)
    .await?;

    sqlx::query(
        "INSERT INTO steps (workflow_id, step_id, name, kind, output, error, attempts, completed_at)
         SELECT $1, step_id, name, kind, output, error, attempts, completed_at
         FROM steps WHERE workflow_id = $2 AND step_id < $3",
    )
    .bind(id)
    .bind(source)
    .bind(from_step)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        "INSERT INTO workflow_events (workflow_id, key, value)
         SELECT $1, e.key, e.value FROM workflow_events e
         WHERE e.workflow_id = $2 AND EXISTS (
             SELECT 1 FROM steps s
             WHERE s.workflow_id = $1 AND s.kind = 'event'
               AND s.name = 'durable::set_event:' || e.key)",
    )
    .bind(id)
    .bind(source)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    notify::wake(pool, queue).await;
    Ok(id)
}
