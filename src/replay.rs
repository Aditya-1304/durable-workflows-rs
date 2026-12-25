use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{ctx::WorkflowCtx, error::Error, registry::Registry};

pub enum ReplayOutcome {
    Completed,
    StoppedAt(i32),
}

pub async fn replay(pool: &PgPool, registry: &Registry, id: Uuid) -> anyhow::Result<ReplayOutcome> {
    let (name, input, recorded_error): (String, Value, Option<String>) =
        sqlx::query_as("SELECT name, input, error FROM workflows WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await?;

    let func = registry
        .get(&name)
        .ok_or_else(|| anyhow::anyhow!("no workflow registered with name '{name}'"))?;

    let mut ctx = WorkflowCtx::new(pool.clone(), id, 0).replay_only();

    let result = func(&mut ctx, input).await;

    let recorded: i32 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(step_id) + 1, 0) FROM steps WHERE workflow_id = $1",
    )
    .bind(id)
    .fetch_one(pool)
    .await?;
    let unused = ctx.next_step < recorded;

    match result {
        Ok(_) if unused => anyhow::bail!(
            "code finished after {} journal entries but {recorded} were recorded",
            ctx.next_step
        ),
        Ok(_) => Ok(ReplayOutcome::Completed),
        Err(e) => match e.downcast_ref::<Error>() {
            Some(Error::ReplayEnd { step_id }) => Ok(ReplayOutcome::StoppedAt(*step_id)),
            _ if !unused && recorded_error == Some(e.to_string()) => Ok(ReplayOutcome::Completed),
            _ => Err(e),
        },
    }
}
