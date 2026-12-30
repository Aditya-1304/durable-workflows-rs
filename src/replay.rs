//! Checking code against the journal of a workflow.
//!
//! A replay runs a workflow function using only its saved results. No step runs and nothing is
//! written. Use it to debug a workflow from production, or to check that new code still matches it. To
//! do this in a test, see [`fixture`](crate::fixture).
//!
//! ```no_run
//! use durablegres::replay::{self, ReplayOutcome};
//! # use durablegres::registry::Registry;
//!
//! # async fn example(pool: sqlx::PgPool, registry: Registry, id: uuid::Uuid) -> anyhow::Result<()> {
//! match replay::replay(&pool, &registry, id).await? {
//!     ReplayOutcome::Completed => println!("the whole workflow matches"),
//!     ReplayOutcome::StoppedAt(step) => println!("matches up to step {step}"),
//! }
//! # Ok(())
//! # }
//! ```

use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{ctx::WorkflowCtx, error::Error, registry::Registry};

/// The result of a replay that found no mismatch.
pub enum ReplayOutcome {
    /// The function ran to its end and used the whole journal.
    Completed,
    /// The function reached this step, which is not in the journal yet.
    StoppedAt(i32),
}

/// Replays a workflow against the registered code.
///
/// Compares the name and kind of each operation with the journal. It does not compare inputs or
/// outputs, so a step that kept its name but does something else is not detected.
///
/// Code outside steps does run, including anything it prints or sends.
///
/// # Errors
///
/// Returns [`Error::NonDeterminism`] if an operation does not match, and other errors if the function
/// finishes before the end of the journal, fails in a way the original did not, or is not registered.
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
