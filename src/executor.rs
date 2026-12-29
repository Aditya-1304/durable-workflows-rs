use crate::error::Error;
use serde_json::Value;
use sqlx::{PgExecutor, PgPool};
use std::sync::Arc;
use uuid::Uuid;

use crate::{
    batch::{Batcher, FinalWrite},
    child,
    ctx::WorkflowCtx,
    failpoint::crash_point,
    notify,
    queue::Claimed,
    registry::Registry,
    version,
};

pub(crate) const FIRST_EPOCH: i64 = 1;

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
    drive(ctx, registry, name, input, 0, false).await?;
    Ok(id)
}

pub async fn run_workflow(
    pool: &PgPool,
    registry: &Registry,
    id: Uuid,
    name: &str,
    input: Value,
    epoch: i64,
) -> anyhow::Result<()> {
    let ctx = WorkflowCtx::new(pool.clone(), id, epoch);
    drive(ctx, registry, name, input, epoch, true).await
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
    let pool = ctx.pool.clone();
    let id = ctx.workflow_id;

    let (status, output, error) = match func(&mut ctx, input).await {
        Ok(output) => ("SUCCESS", Some(output), None),

        Err(e) if e.downcast_ref::<sqlx::Error>().is_some() => return Err(e),
        Err(e) => match e.downcast_ref::<Error>() {
            Some(Error::Suspended { .. }) => {
                tracing::debug!(workflow_id = %id, "workflow suspended");
                return Ok(());
            }
            Some(fenced @ Error::Fenced { .. }) => {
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
    if may_have_parent {
        let mut tx = pool.begin().await?;
        let Some(parent) = finish(&mut *tx, id, epoch, status, &output, &error).await? else {
            return Ok(());
        };
        let woken = match parent {
            Some(parent) => child::notify_parent(&mut tx, parent, id, output, error).await?,
            None => None,
        };
        tx.commit().await?;
        if let Some(queue) = woken {
            notify::wake(&pool, queue).await;
        }
    } else {
        let write = Arc::new(FinalWrite {
            workflow_id: id,
            epoch,
            status,
            output,
            error,
        });
        let batched = match &ctx.batcher {
            Some(batcher) => batcher.finish(&write).await,
            None => false,
        };
        if !batched {
            finish(&pool, id, epoch, status, &write.output, &write.error).await?;
        }
    }
    Ok(())
}

async fn finish(
    executor: impl PgExecutor<'_>,
    id: Uuid,
    epoch: i64,
    status: &str,
    output: &Option<Value>,
    error: &Option<String>,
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
    .bind(id)
    .bind(epoch)
    .bind(status)
    .bind(output)
    .bind(error)
    .bind(cfg!(feature = "failpoints"))
    .fetch_optional(executor)
    .await?;

    if updated.is_none() {
        tracing::warn!(workflow_id = %id, epoch, "fenced: final status discarded");
    }
    Ok(updated)
}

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
        tracing::info!(%id, %name, "recovering workflow");
        run_workflow(pool, registry, id, &name, input, epoch).await?;
    }
    Ok(())
}
