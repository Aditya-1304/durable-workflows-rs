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

pub struct ChildHandle {
    pub id: Uuid,
}

impl ChildHandle {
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
