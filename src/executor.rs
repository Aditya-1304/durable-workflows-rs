//! Running workflows without a worker.
//!
//! These functions run workflows in the calling task. They suit scripts, tests and programs with a
//! single process. For anything else, use a [queue] and a [worker](crate::worker),
//! which take over automatically when a process dies.
//!
//! ```no_run
//! use durablegres::{executor, registry::Registry};
//!
//! # async fn example(pool: sqlx::PgPool, registry: Registry) -> anyhow::Result<()> {
//! // Finish what an earlier process left behind, then start something new.
//! executor::recover(&pool, &registry).await?;
//! let id = executor::start_workflow(&pool, &registry, "order", 42.into()).await?;
//! # Ok(())
//! # }
//! ```
//!
//! Workflows started this way have no lease. A workflow that suspends in
//! [`sleep`](crate::ctx::WorkflowCtx::sleep) or [`recv`](crate::ctx::WorkflowCtx::recv) moves to the
//! queue named `default`, and needs a worker on that queue to continue.

use crate::error::Error;
use serde_json::Value;
use sqlx::{PgExecutor, PgPool};
use std::sync::Arc;
use tracing::{Instrument, Span};
use uuid::Uuid;

use crate::{
    batch::{Batcher, FinalWrite, Outcome},
    child,
    ctx::WorkflowCtx,
    failpoint::crash_point,
    notify, persist,
    queue::{self, Claimed},
    registry::Registry,
    stats, version,
};

pub(crate) const FIRST_EPOCH: i64 = 1;

pub(crate) fn workflow_span(id: Uuid, name: &str, epoch: i64, app_version: &str) -> Span {
    tracing::info_span!("workflow", workflow_id = %id, name, epoch, app_version)
}

/// Saves a new workflow and runs it in the calling task.
///
/// Returns the workflow id once the run ends, which is when the workflow finishes, fails or suspends.
/// A failed workflow is not an error here: its status and error are saved in the `workflows` table.
///
/// # Errors
///
/// Returns an error if `name` is not registered or the database cannot be reached. The workflow may
/// already be saved by then, and [`recover`] picks it up.
pub async fn start_workflow(
    pool: &PgPool,
    registry: &Registry,
    name: &str,
    input: Value,
) -> anyhow::Result<Uuid> {
    let id = Uuid::now_v7();

    sqlx::query(
        "INSERT INTO workflows (id, name, input, status, app_version)
         VALUES ($1, $2, $3, 'RUNNING', $4)",
    )
    .bind(id)
    .bind(name)
    .bind(&input)
    .bind(version::DEFAULT)
    .execute(pool)
    .await?;

    let ctx = WorkflowCtx::new(pool.clone(), id, 0).without_journal();
    drive(ctx, registry, name, input, 0, false)
        .instrument(workflow_span(id, name, 0, version::DEFAULT))
        .await?;
    Ok(id)
}

/// Runs a saved workflow that the caller owns at `epoch`.
///
/// [`recover`] and workers do this for you. You need it only to build your own executor on
/// [`queue::claim`].
pub async fn run_workflow(
    pool: &PgPool,
    registry: &Registry,
    id: Uuid,
    name: &str,
    input: Value,
    epoch: i64,
) -> anyhow::Result<()> {
    let ctx = WorkflowCtx::new(pool.clone(), id, epoch);
    drive(ctx, registry, name, input, epoch, true)
        .instrument(workflow_span(id, name, epoch, version::DEFAULT))
        .await
}

pub(crate) async fn run_claimed(
    pool: &PgPool,
    registry: &Registry,
    batcher: Option<Batcher>,
    work: Claimed,
) -> anyhow::Result<()> {
    let mut ctx = WorkflowCtx::new(pool.clone(), work.id, work.epoch);
    if work.epoch == FIRST_EPOCH {
        ctx = ctx.without_journal();
    }
    ctx.batcher = batcher;
    let has_parent = work.parent_id.is_some();
    drive(
        ctx, registry, &work.name, work.input, work.epoch, has_parent,
    )
    .await
}

async fn drive(
    mut ctx: WorkflowCtx,
    registry: &Registry,
    name: &str,
    input: Value,
    epoch: i64,
    may_have_parent: bool,
) -> anyhow::Result<()> {
    let func = registry
        .get(name)
        .ok_or_else(|| anyhow::anyhow!("no workflow registered with name '{name}'"))?;
    let id = ctx.workflow_id;

    let (status, output, error) = match func(&mut ctx, input).await {
        Ok(output) => ("SUCCESS", Some(output), None),

        Err(e) if e.is::<sqlx::Error>() && persist::rejection(&e).is_none() => return Err(e),
        Err(e) => match e.downcast_ref::<Error>() {
            Some(Error::Suspended { .. }) => {
                tracing::debug!(workflow_id = %id, "workflow suspended");
                return Ok(());
            }
            Some(fenced @ Error::Fenced { .. }) => {
                stats::fenced();
                tracing::warn!(workflow_id = %id, "{fenced}");
                return Ok(());
            }
            Some(nd @ Error::NonDeterminism { .. }) => {
                tracing::error!(workflow_id = %id, "NON-DETERMINISM DETECTED, stopping workflow: {nd}");
                ("NONDETERMINISTIC", None, Some(nd.to_string()))
            }
            _ => ("ERROR", None, Some(e.to_string())),
        },
    };

    crash_point!("complete.before_status");
    let write = Arc::new(FinalWrite {
        workflow_id: id,
        epoch,
        status,
        output,
        error: error.as_deref().map(persist::storable),
    });
    let Err(e) = complete(&ctx, name, &write, may_have_parent).await else {
        return Ok(());
    };
    let Some(reason) = persist::rejection(&e) else {
        return Err(e);
    };
    let write = Arc::new(FinalWrite {
        workflow_id: id,
        epoch,
        status: "ERROR",
        output: None,
        error: Some(format!(
            "result could not be saved: {}",
            persist::storable(&reason)
        )),
    });
    complete(&ctx, name, &write, may_have_parent).await
}

async fn complete(
    ctx: &WorkflowCtx,
    name: &str,
    write: &Arc<FinalWrite>,
    may_have_parent: bool,
) -> anyhow::Result<()> {
    let pool = &ctx.pool;
    let saved = if may_have_parent {
        persist::retry!(finish_child(pool, write).await)?
    } else {
        let outcome = match &ctx.batcher {
            Some(batcher) => batcher.finish(write).await,
            None => Outcome::Unsaved,
        };
        matches!(outcome, Outcome::Saved) || persist::retry!(finish(pool, write).await)?.is_some()
    };
    match saved {
        true => stats::finished(name, write.status),
        false => stats::fenced(),
    }
    Ok(())
}

async fn finish_child(pool: &PgPool, write: &FinalWrite) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;
    let Some(parent) = finish(&mut *tx, write).await? else {
        return Ok(false);
    };
    let woken = match parent {
        Some(parent) => {
            let (output, error) = (write.output.clone(), write.error.clone());
            child::notify_parent(&mut tx, parent, write.workflow_id, output, error).await?
        }
        None => None,
    };
    tx.commit().await?;
    if let Some(queue) = woken {
        notify::wake(pool, queue).await;
    }
    Ok(true)
}

async fn finish(
    executor: impl PgExecutor<'_>,
    write: &FinalWrite,
) -> anyhow::Result<Option<Option<Uuid>>> {
    let updated = sqlx::query_scalar(
        "WITH owner AS MATERIALIZED (
             SELECT id,
                 CASE WHEN $6 THEN set_config('durable.writer_epoch', $2::text, true) END
             FROM workflows
             WHERE id = $1 AND epoch = $2 AND status = 'RUNNING'
             FOR NO KEY UPDATE
         )
         UPDATE workflows w SET status = $3, output = $4, error = $5, updated_at = now()
         FROM owner WHERE w.id = owner.id
         RETURNING w.parent_id",
    )
    .bind(write.workflow_id)
    .bind(write.epoch)
    .bind(write.status)
    .bind(&write.output)
    .bind(&write.error)
    .bind(cfg!(feature = "failpoints"))
    .fetch_optional(executor)
    .await?;

    if updated.is_none() {
        tracing::warn!(workflow_id = %write.workflow_id, epoch = write.epoch, "fenced: final status discarded");
    }
    Ok(updated)
}

/// Runs the workflows that [`start_workflow`] left unfinished when its process died.
///
/// Workflows run one after another, oldest first. Only those saved with the version
/// [`version::DEFAULT`] are included.
///
/// Call this at startup, from one process only. These workflows have no lease, so `recover` cannot
/// tell a workflow that crashed from one that is still running in another process.
///
/// Each recovery without progress since the last one counts as a crash. After 20 in a row, the next
/// one stops the workflow with the status `CRASHED`.
pub async fn recover(pool: &PgPool, registry: &Registry) -> anyhow::Result<()> {
    let rows: Vec<(Uuid, String, Value, i64)> = sqlx::query_as(
        "SELECT id, name, input, epoch FROM workflows
         WHERE status = 'RUNNING' AND executor_id IS NULL AND app_version = $1
         ORDER BY created_at",
    )
    .bind(version::DEFAULT)
    .fetch_all(pool)
    .await?;

    for (id, name, input, epoch) in rows {
        if !queue::may_recover(pool, id).await? {
            continue;
        }
        tracing::info!(%id, %name, "recovering workflow");
        run_workflow(pool, registry, id, &name, input, epoch).await?;
    }
    Ok(())
}
