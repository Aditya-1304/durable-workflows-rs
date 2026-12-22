use crate::error::Error;
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{ctx::WorkflowCtx, registry::Registry};

pub async fn start_workflow(
    pool: &PgPool,
    registry: &Registry,
    name: &str,
    input: Value,
) -> anyhow::Result<Uuid> {
    let id = Uuid::new_v4();

    sqlx::query("INSERT INTO workflows (id, name, input, status) VALUES ($1, $2, $3, 'RUNNING')")
        .bind(id)
        .bind(name)
        .bind(&input)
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

    let result = sqlx::query(
        "UPDATE workflows SET status = $3, output = $4, error = $5, updated_at = now()
         WHERE id = $1 AND epoch = $2 AND status = 'RUNNING'",
    )
    .bind(id)
    .bind(epoch)
    .bind(status)
    .bind(output)
    .bind(error)
    .execute(pool)
    .await?;

    if result.rows_affected() == 0 {
        tracing::warn!(workflow_id = %id, epoch, "fenced: final status discarded");
    }
    Ok(())
}

pub async fn recover(pool: &PgPool, registry: &Registry) -> anyhow::Result<()> {
    let rows: Vec<(Uuid, String, Value, i64)> = sqlx::query_as(
        "SELECT id, name, input, epoch FROM workflows
         WHERE status = 'RUNNING' AND executor_id IS NULL ORDER BY created_at",
    )
    .fetch_all(pool)
    .await?;

    for (id, name, input, epoch) in rows {
        tracing::info!(%id, %name, "recovering workflow");
        run_workflow(pool, registry, id, &name, input, epoch).await?;
    }
    Ok(())
}
