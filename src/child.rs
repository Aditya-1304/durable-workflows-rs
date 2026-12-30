//! Child workflows.
//!
//! A workflow can start other workflows and wait for their results. Children run on the queue like
//! any other workflow, so starting several of them is the way to run work in parallel.
//!
//! ```no_run
//! use durablegres::ctx::WorkflowCtx;
//!
//! async fn import(ctx: &mut WorkflowCtx, files: Vec<String>) -> anyhow::Result<u64> {
//!     let mut children = Vec::new();
//!     for file in &files {
//!         children.push(ctx.start_child("import_file", file).await?);
//!     }
//!
//!     let mut rows = 0;
//!     for child in &children {
//!         rows += child.result::<u64>(ctx).await?;
//!     }
//!     Ok(rows)
//! }
//! ```
//!
//! Cancelling a parent does not cancel its children.

use std::time::Duration;

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use sqlx::PgConnection;
use uuid::Uuid;

use crate::{ctx::WorkflowCtx, error::Error, failpoint::crash_point, notify, signal, stats};

const WAIT_FOREVER: Duration = Duration::from_secs(100 * 365 * 24 * 60 * 60);

#[derive(Serialize, Deserialize)]
enum Outcome {
    Success(Value),
    Failure(String),
}

/// A child workflow started with [`WorkflowCtx::start_child`].
pub struct ChildHandle {
    /// The workflow id of the child.
    pub id: Uuid,
}

impl ChildHandle {
    /// Waits for the child to finish and returns its output.
    ///
    /// The parent is suspended while it waits. You can wait for children in any order, whatever order
    /// they finish in. Call this once per child: the result is delivered as a message, and a second
    /// call would wait for another one.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ChildFailed`] if the child failed, was cancelled, or was stopped after repeated
    /// crashes.
    pub async fn result<T: DeserializeOwned>(&self, ctx: &mut WorkflowCtx) -> anyhow::Result<T> {
        let outcome: Option<Outcome> = ctx.recv(&done_topic(self.id), WAIT_FOREVER).await?;
        match outcome {
            Some(Outcome::Success(value)) => Ok(serde_json::from_value(value)?),
            Some(Outcome::Failure(message)) => Err(Error::ChildFailed {
                child_id: self.id,
                message,
            }
            .into()),
            None => anyhow::bail!("timed out waiting for child workflow {}", self.id),
        }
    }
}

fn child_id(parent: Uuid, step_id: i32) -> Uuid {
    Uuid::new_v5(&parent, &step_id.to_be_bytes())
}

fn done_topic(child: Uuid) -> String {
    format!("__child_done:{child}")
}

pub(crate) async fn notify_parent(
    conn: &mut PgConnection,
    parent: Uuid,
    child: Uuid,
    output: Option<Value>,
    error: Option<String>,
) -> anyhow::Result<Option<String>> {
    let outcome = match error {
        Some(message) => Outcome::Failure(message),
        None => Outcome::Success(output.unwrap_or(Value::Null)),
    };
    let topic = done_topic(child);
    let delivery =
        signal::deliver(conn, parent, &topic, serde_json::to_value(outcome)?, &topic).await?;
    Ok(delivery.woken_queue)
}

impl WorkflowCtx {
    /// Starts a child workflow and returns a handle to it.
    ///
    /// The child runs on the parent's queue, with the same priority and `app_version`, so the workers of
    /// that queue must have `name` registered. It is started once, even if the parent crashes and
    /// recovers.
    ///
    /// This returns as soon as the child is saved. Call [`ChildHandle::result`] to wait for it. If you
    /// do not need the result, you can drop the handle, and the child keeps running.
    pub async fn start_child<I: Serialize>(
        &mut self,
        name: &str,
        input: &I,
    ) -> anyhow::Result<ChildHandle> {
        let step_name = format!("durable::child:{name}");
        let step_id = self.next_step;
        self.next_step += 1;

        if let Some(id) = self.saved_result(step_id, &step_name, "child").await? {
            return Ok(ChildHandle { id });
        }
        if self.replay_only {
            return Err(Error::ReplayEnd { step_id }.into());
        }

        let run = self.create_child(step_id, &step_name, name, serde_json::to_value(input)?);
        stats::observe_step(step_id, &step_name, "child", run).await
    }

    async fn create_child(
        &self,
        step_id: i32,
        step_name: &str,
        name: &str,
        input: Value,
    ) -> anyhow::Result<ChildHandle> {
        let id = child_id(self.workflow_id, step_id);
        let mut tx = self.pool.begin().await?;
        let queue: Option<String> = sqlx::query_scalar(
            "INSERT INTO workflows (id, name, input, status, queue_name, priority, parent_id, app_version)
             SELECT $1, $2, $3, 'ENQUEUED', queue_name, priority, id, app_version
             FROM workflows WHERE id = $4
             ON CONFLICT (id) DO NOTHING
             RETURNING queue_name",
        )
        .bind(id)
        .bind(name)
        .bind(input)
        .bind(self.workflow_id)
        .fetch_optional(&mut *tx)
        .await?;

        crash_point!("child.after_insert_before_record");

        let output = serde_json::to_value(id)?;
        self.checkpoint_in(&mut tx, step_id, step_name, "child", Some(output))
            .await?;

        tx.commit().await?;
        crash_point!("checkpoint.after_commit_before_return");
        if let Some(queue) = queue {
            notify::wake(&self.pool, queue).await;
        }
        Ok(ChildHandle { id })
    }
}
