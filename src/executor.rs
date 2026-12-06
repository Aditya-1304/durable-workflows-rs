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

    run_workflow(pool, registry, id, name, input).await?;
    Ok(id)
}

pub async fn run_workflow(
    pool: &PgPool,
    registry: &Registry,
    id: Uuid,
    name: &str,
    input: Value,
) -> anyhow::Result<()> {
    let func = registry
        .get(name)
        .ok_or_else(|| anyhow::anyhow!("no workflow registered with name '{name}'"))?;

    let mut ctx = WorkflowCtx::new(pool.clone(), id);

    match func(&mut ctx, input).await {
        Ok(output) => {
            sqlx::query(
                "UPDATE workflows SET status = 'SUCCESS', output = $2, updated_at = now() WHERE id = $1",
            )
            .bind(id)
            .bind(output)
            .execute(pool)
            .await?;
        }
        Err(e) => {
            if let Some(nd @ Error::NonDeterminism { .. }) = e.downcast_ref::<Error>() {
                tracing::error!(workflow_id = %id, "NON-DETERMINISM DETECTED, stopping workflow: {nd}");
                sqlx::query(
                    "UPDATE workflows SET status = 'NONDETERMINISTIC', error = $2, updated_at = now()
                     WHERE id = $1",
                )
                .bind(id)
                .bind(nd.to_string())
                .execute(pool)
                .await?;
            } else {
                sqlx::query(
                    "UPDATE workflows SET status = 'ERROR', error = $2, updated_at = now() WHERE id = $1",
                )
                .bind(id)
                .bind(e.to_string())
                .execute(pool)
                .await?;
            }
        }
    }
    Ok(())
}

pub async fn recover(pool: &PgPool, registry: &Registry) -> anyhow::Result<()> {
    let rows: Vec<(Uuid, String, Value)> = sqlx::query_as(
        "SELECT id, name, input FROM workflows WHERE status = 'RUNNING' ORDER BY created_at",
    )
    .fetch_all(pool)
    .await?;

    for (id, name, input) in rows {
        tracing::info!(%id, %name, "recovering workflow");
        run_workflow(pool, registry, id, &name, input).await?;
    }
    Ok(())
}
