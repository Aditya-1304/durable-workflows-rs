use std::time::Duration;

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use sqlx::PgConnection;
use uuid::Uuid;

use crate::{ctx::WorkflowCtx, error::Error, failpoint::crash_point, signal};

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
) -> anyhow::Result<()> {
    let outcome = match error {
        Some(message) => Outcome::Failure(message),
        None => Outcome::Success(output.unwrap_or(Value::Null)),
    };
    let topic = done_topic(child);
    signal::deliver(conn, parent, &topic, serde_json::to_value(outcome)?, &topic).await?;
    Ok(())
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

        let id = child_id(self.workflow_id, step_id);
        let input = serde_json::to_value(input)?;

        let mut tx = self.pool.begin().await?;
        self.fence(&mut tx).await?;

        sqlx::query(
            "INSERT INTO workflows (id, name, input, status, queue_name, priority, parent_id, app_version)
             SELECT $1, $2, $3, 'ENQUEUED', queue_name, priority, id, app_version
             FROM workflows WHERE id = $4
             ON CONFLICT (id) DO NOTHING",
        )
        .bind(id)
        .bind(name)
        .bind(input)
        .bind(self.workflow_id)
        .execute(&mut *tx)
        .await?;

        crash_point!("child.after_insert_before_record");

        sqlx::query(
            "INSERT INTO steps (workflow_id, step_id, name, kind, output)
             VALUES ($1, $2, $3, 'child', $4)",
        )
        .bind(self.workflow_id)
        .bind(step_id)
        .bind(&step_name)
        .bind(serde_json::to_value(id)?)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        crash_point!("checkpoint.after_commit_before_return");
        Ok(ChildHandle { id })
    }
}
