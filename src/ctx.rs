use crate::error::Error;
use serde::{Serialize, de::DeserializeOwned};
use sqlx::PgPool;
use uuid::Uuid;

pub struct WorkflowCtx {
    pool: PgPool,
    workflow_id: Uuid,
    next_step: i32,
    replay_only: bool,
}

impl WorkflowCtx {
    pub fn new(pool: PgPool, workflow_id: Uuid) -> Self {
        Self {
            pool,
            workflow_id,
            next_step: 0,
            replay_only: false,
        }
    }

    pub fn replay_only(mut self) -> Self {
        self.replay_only = true;
        self
    }

    pub async fn step<T, F, Fut>(&mut self, name: &str, f: F) -> anyhow::Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<T>>,
    {
        self.run_step(name, "step", f).await
    }

    async fn run_step<T, F, Fut>(&mut self, name: &str, kind: &str, f: F) -> anyhow::Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<T>>,
    {
        let step_id = self.next_step;
        self.next_step += 1;

        let saved: Option<(String, String, serde_json::Value)> = sqlx::query_as(
            "SELECT name, kind, output FROM steps WHERE workflow_id = $1 AND step_id = $2",
        )
        .bind(self.workflow_id)
        .bind(step_id)
        .fetch_optional(&self.pool)
        .await?;

        if let Some((saved_name, saved_kind, output)) = saved {
            if saved_name != name || saved_kind != kind {
                return Err(Error::NonDeterminism {
                    workflow_id: self.workflow_id,
                    step_id,
                    expected: saved_name,
                    expected_kind: saved_kind,
                    got: name.to_string(),
                    got_kind: kind.to_string(),
                }
                .into());
            }
            return Ok(serde_json::from_value(output)?);
        }

        if self.replay_only {
            return Err(Error::ReplayEnd { step_id }.into());
        }

        let result = f().await?;
        let output = serde_json::to_value(&result)?;

        sqlx::query(
            "INSERT INTO steps (workflow_id, step_id, name, kind, output)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT DO NOTHING",
        )
        .bind(self.workflow_id)
        .bind(step_id)
        .bind(name)
        .bind(kind)
        .bind(output)
        .execute(&self.pool)
        .await?;

        Ok(result)
    }

    pub async fn now(&mut self) -> anyhow::Result<chrono::DateTime<chrono::Utc>> {
        self.run_step("durable::now", "now", || async { Ok(chrono::Utc::now()) })
            .await
    }

    pub async fn random_u64(&mut self) -> anyhow::Result<u64> {
        self.run_step("durable::random", "random", || async {
            Ok(rand::random::<u64>())
        })
        .await
    }

    pub async fn uuid(&mut self) -> anyhow::Result<Uuid> {
        self.run_step("durable::uuid", "uuid", || async { Ok(Uuid::new_v4()) })
            .await
    }
}
