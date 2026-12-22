use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{ctx::WorkflowCtx, error::Error, registry::Registry};

pub enum ReplayOutcome {
    Completed,
    StoppedAt(i32),
}

pub async fn replay(pool: &PgPool, registry: &Registry, id: Uuid) -> anyhow::Result<ReplayOutcome> {
    let (name, input): (String, Value) =
        sqlx::query_as("SELECT name, input FROM workflows WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await?;

    let func = registry
        .get(&name)
        .ok_or_else(|| anyhow::anyhow!("no workflow registered with name '{name}'"))?;

    let mut ctx = WorkflowCtx::new(pool.clone(), id, 0).replay_only();

    match func(&mut ctx, input).await {
        Ok(_) => Ok(ReplayOutcome::Completed),
        Err(e) => match e.downcast_ref::<Error>() {
            Some(Error::ReplayEnd { step_id }) => Ok(ReplayOutcome::StoppedAt(*step_id)),
            _ => Err(e),
        },
    }
}
