use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    registry::Registry,
    replay::{self, ReplayOutcome},
};

#[derive(Serialize, Deserialize)]
pub struct Fixture {
    pub name: String,
    pub input: Value,
    pub error: Option<String>,
    pub steps: Vec<Step>,
}

#[derive(Serialize, Deserialize, sqlx::FromRow)]
pub struct Step {
    pub step_id: i32,
    pub name: String,
    pub kind: String,
    pub output: Option<Value>,
    pub error: Option<String>,
    pub attempts: i32,
}

pub async fn export(pool: &PgPool, id: Uuid) -> anyhow::Result<Fixture> {
    let (name, input, error): (String, Value, Option<String>) =
        sqlx::query_as("SELECT name, input, error FROM workflows WHERE id = $1")
            .bind(id)
            .fetch_optional(pool)
            .await?
            .ok_or_else(|| anyhow::anyhow!("no workflow with id {id}"))?;

    let steps = sqlx::query_as(
        "SELECT step_id, name, kind, output, error, attempts
         FROM steps WHERE workflow_id = $1 ORDER BY step_id",
    )
    .bind(id)
    .fetch_all(pool)
    .await?;

    Ok(Fixture {
        name,
        input,
        error,
        steps,
    })
}

pub async fn check(
    pool: &PgPool,
    registry: &Registry,
    fixture: &Fixture,
) -> anyhow::Result<ReplayOutcome> {
    let id = Uuid::new_v4();
    let mut tx = pool.begin().await?;

    sqlx::query(
        "INSERT INTO workflows (id, name, input, status, error)
         VALUES ($1, $2, $3, 'CANCELLED', $4)",
    )
    .bind(id)
    .bind(&fixture.name)
    .bind(&fixture.input)
    .bind(&fixture.error)
    .execute(&mut *tx)
    .await?;

    for step in &fixture.steps {
        sqlx::query(
            "INSERT INTO steps (workflow_id, step_id, name, kind, output, error, attempts)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(id)
        .bind(step.step_id)
        .bind(&step.name)
        .bind(&step.kind)
        .bind(&step.output)
        .bind(&step.error)
        .bind(step.attempts)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;

    let outcome = replay::replay(pool, registry, id).await;

    sqlx::query("DELETE FROM steps WHERE workflow_id = $1")
        .bind(id)
        .execute(pool)
        .await?;
    sqlx::query("DELETE FROM workflows WHERE id = $1")
        .bind(id)
        .execute(pool)
        .await?;

    outcome
}
