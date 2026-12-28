use crate::error::Error;
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    child,
    ctx::WorkflowCtx,
    failpoint::{crash_point, stamp_epoch},
    notify,
    registry::Registry,
    version,
};

pub async fn start_workflow(
    pool: &PgPool,
    registry: &Registry,
    name: &str,
    input: Value,
) -> anyhow::Result<Uuid> {
    let id = Uuid::new_v4();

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

    run_workflow(pool, registry, id, name, input, 0).await?;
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
    let func = registry
        .get(name)
        .ok_or_else(|| anyhow::anyhow!("no workflow registered with name '{name}'"))?;

    let mut ctx = WorkflowCtx::new(pool.clone(), id, epoch);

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

    finish(pool, id, epoch, status, output, error).await
}

async fn finish(
    pool: &PgPool,
    id: Uuid,
    epoch: i64,
    status: &str,
    output: Option<Value>,
    error: Option<String>,
) -> anyhow::Result<()> {
    crash_point!("complete.before_status");
    let mut tx = pool.begin().await?;
    stamp_epoch(&mut tx, epoch).await?;

    let updated: Option<Option<Uuid>> = sqlx::query_scalar(
        "UPDATE workflows SET status = $3, output = $4, error = $5, updated_at = now()
         WHERE id = $1 AND epoch = $2 AND status = 'RUNNING'
         RETURNING parent_id",
    )
    .bind(id)
    .bind(epoch)
    .bind(status)
    .bind(&output)
    .bind(&error)
    .fetch_optional(&mut *tx)
    .await?;

    match updated {
        None => tracing::warn!(workflow_id = %id, epoch, "fenced: final status discarded"),
        Some(parent_id) => {
            let woken = match parent_id {
                Some(parent_id) => {
                    child::notify_parent(&mut tx, parent_id, id, output, error).await?
                }
                None => None,
            };
            tx.commit().await?;
            if let Some(queue) = woken {
                notify::wake(pool, queue).await;
            }
        }
    }
    Ok(())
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
