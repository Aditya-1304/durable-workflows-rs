//! Replay tests from recorded workflows.
//!
//! A fixture is the journal of a real workflow saved as JSON. Checking it in a test tells you whether
//! a code change would break workflows that are already running, before you deploy it.
//!
//! Record a fixture with the command line tool:
//!
//! ```sh
//! durablegres export <workflow-id> > tests/fixtures/order.json
//! ```
//!
//! Then replay it against the current code:
//!
//! ```no_run
//! use durablegres::fixture::{self, Fixture};
//! # use durablegres::registry::Registry;
//!
//! # async fn example(pool: sqlx::PgPool, registry: Registry) -> anyhow::Result<()> {
//! let json = std::fs::read_to_string("tests/fixtures/order.json")?;
//! let recorded: Fixture = serde_json::from_str(&json)?;
//! fixture::check(&pool, &registry, &recorded).await?;
//! # Ok(())
//! # }
//! ```
//!
//! Fixtures contain the workflow's input and step results. Remove private data before you commit
//! them.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    registry::Registry,
    replay::{self, ReplayOutcome},
};

/// A recorded workflow and its journal.
#[derive(Serialize, Deserialize)]
pub struct Fixture {
    /// The registered name of the workflow.
    pub name: String,
    /// The input the workflow was started with.
    pub input: Value,
    /// The error the workflow ended with, if it failed.
    pub error: Option<String>,
    /// The journal, in step order.
    pub steps: Vec<Step>,
}

/// One journal entry.
#[derive(Serialize, Deserialize, sqlx::FromRow)]
pub struct Step {
    /// The position of the entry in the journal, starting at 0.
    pub step_id: i32,
    /// The name of the step.
    pub name: String,
    /// The kind of operation, such as `step`, `tx` or `sleep`.
    pub kind: String,
    /// The saved result, if the step succeeded.
    pub output: Option<Value>,
    /// The saved error, if the step failed.
    pub error: Option<String>,
    /// How many attempts the step took.
    pub attempts: i32,
}

/// Reads a workflow and its journal from the database.
///
/// # Errors
///
/// Returns an error if there is no workflow with this id.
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

/// Replays a fixture against the registered code, without running any new steps.
///
/// The fixture is written to the database under a temporary id and deleted after the replay, so use a
/// test database. See [`replay::replay`] for what is compared and which errors are returned.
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
