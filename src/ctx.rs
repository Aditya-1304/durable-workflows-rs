use crate::error::Error;
use crate::registry::BoxFut;
use crate::retry::{StepOptions, is_permanent};
use serde::{Serialize, de::DeserializeOwned};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

pub struct WorkflowCtx {
    pool: PgPool,
    workflow_id: Uuid,
    epoch: i64,
    next_step: i32,
    replay_only: bool,
}

impl WorkflowCtx {
    pub fn new(pool: PgPool, workflow_id: Uuid, epoch: i64) -> Self {
        Self {
            pool,
            workflow_id,
            epoch,
            next_step: 0,
            replay_only: false,
        }
    }

    pub fn replay_only(mut self) -> Self {
        self.replay_only = true;
        self
    }

    pub async fn step<T, F, Fut>(&mut self, name: &str, mut f: F) -> anyhow::Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnMut() -> Fut,
        Fut: Future<Output = anyhow::Result<T>>,
    {
        self.run_step(name, "step", StepOptions::default(), move |_key| f())
            .await
    }

    pub async fn tx_step<T, F>(&mut self, name: &str, f: F) -> anyhow::Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: for<'c> FnOnce(&'c mut PgConnection) -> BoxFut<'c, anyhow::Result<T>>,
    {
        let kind = "tx";
        let step_id = self.next_step;
        self.next_step += 1;

        if let Some(v) = self.saved_result(step_id, name, kind).await? {
            return Ok(v);
        }
        if self.replay_only {
            return Err(Error::ReplayEnd { step_id }.into());
        }

        let mut tx = self.pool.begin().await?;

        match f(&mut *tx).await {
            Ok(value) => {
                self.fence(&mut tx).await?;

                sqlx::query(
                    "INSERT INTO steps (workflow_id, step_id, name, kind, output, attempts)
                     VALUES ($1, $2, $3, $4, $5, 1)",
                )
                .bind(self.workflow_id)
                .bind(step_id)
                .bind(name)
                .bind(kind)
                .bind(serde_json::to_value(&value)?)
                .execute(&mut *tx)
                .await?;

                if std::env::var("CRASH_AFTER").is_ok_and(|v| v == name) {
                    eprintln!(">>> CRASH_AFTER={name}: aborting before COMMIT");
                    std::process::abort();
                }

                tx.commit().await?;
                Ok(value)
            }
            Err(e) => {
                tx.rollback().await?;
                let message = format!("{e:#}");
                self.save_step(step_id, name, kind, None, Some(&message), 1)
                    .await?;
                Err(Error::StepFailed {
                    step_id,
                    name: name.to_string(),
                    attempts: 1,
                    message,
                }
                .into())
            }
        }
    }

    pub async fn step_with_options<T, F, Fut>(
        &mut self,
        name: &str,
        opts: StepOptions,
        mut f: F,
    ) -> anyhow::Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnMut() -> Fut,
        Fut: Future<Output = anyhow::Result<T>>,
    {
        self.run_step(name, "step", opts, move |_key| f()).await
    }

    pub async fn step_with_key<T, F, Fut>(&mut self, name: &str, f: F) -> anyhow::Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnMut(String) -> Fut,
        Fut: Future<Output = anyhow::Result<T>>,
    {
        self.run_step(name, "step", StepOptions::default(), f).await
    }

    pub async fn step_with_key_options<T, F, Fut>(
        &mut self,
        name: &str,
        opts: StepOptions,
        f: F,
    ) -> anyhow::Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnMut(String) -> Fut,
        Fut: Future<Output = anyhow::Result<T>>,
    {
        self.run_step(name, "step", opts, f).await
    }

    async fn run_step<T, F, Fut>(
        &mut self,
        name: &str,
        kind: &str,
        opts: StepOptions,
        mut f: F,
    ) -> anyhow::Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnMut(String) -> Fut,
        Fut: Future<Output = anyhow::Result<T>>,
    {
        let step_id = self.next_step;
        self.next_step += 1;
        let key = format!("{}:{}", self.workflow_id, step_id);

        if let Some(v) = self.saved_result(step_id, name, kind).await? {
            return Ok(v);
        }
        if self.replay_only {
            return Err(Error::ReplayEnd { step_id }.into());
        }

        let mut attempt: i32 = 0;
        let outcome = loop {
            attempt += 1;
            match f(key.clone()).await {
                Ok(v) => break Ok(v),
                Err(e) => {
                    if is_permanent(&e) || attempt as u32 >= opts.max_attempts {
                        break Err(e);
                    }
                    let delay = opts.backoff(attempt as u32);
                    tracing::warn!(
                        workflow_id = %self.workflow_id, step_id, step = name, attempt,
                        ?delay, "step failed, retrying: {e:#}"
                    );
                    tokio::time::sleep(delay).await;
                }
            }
        };

        if std::env::var("CRASH_AFTER").is_ok_and(|v| v == name) {
            eprintln!(">>> CRASH_AFTER={name}: aborting before the checkpoint is saved");
            std::process::abort();
        }

        match outcome {
            Ok(result) => {
                let output = serde_json::to_value(&result)?;
                self.save_step(step_id, name, kind, Some(output), None, attempt)
                    .await?;
                Ok(result)
            }
            Err(e) => {
                let message = format!("{e:#}");
                self.save_step(step_id, name, kind, None, Some(&message), attempt)
                    .await?;
                Err(Error::StepFailed {
                    step_id,
                    name: name.to_string(),
                    attempts: attempt,
                    message,
                }
                .into())
            }
        }
    }

    async fn save_step(
        &self,
        step_id: i32,
        name: &str,
        kind: &str,
        output: Option<serde_json::Value>,
        error: Option<&str>,
        attempts: i32,
    ) -> anyhow::Result<()> {
        let mut tx = self.pool.begin().await?;
        self.fence(&mut tx).await?;

        sqlx::query(
            "INSERT INTO steps (workflow_id, step_id, name, kind, output, error, attempts)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT DO NOTHING",
        )
        .bind(self.workflow_id)
        .bind(step_id)
        .bind(name)
        .bind(kind)
        .bind(output)
        .bind(error)
        .bind(attempts)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(())
    }

    async fn fence(&self, conn: &mut PgConnection) -> anyhow::Result<()> {
        let result = sqlx::query(
            "UPDATE workflows SET updated_at = now()
             WHERE id = $1 AND epoch = $2 AND status = 'RUNNING'",
        )
        .bind(self.workflow_id)
        .bind(self.epoch)
        .execute(conn)
        .await?;

        if result.rows_affected() == 0 {
            return Err(Error::Fenced {
                workflow_id: self.workflow_id,
                epoch: self.epoch,
            }
            .into());
        }
        Ok(())
    }

    pub async fn now(&mut self) -> anyhow::Result<chrono::DateTime<chrono::Utc>> {
        self.run_step(
            "durable::now",
            "now",
            StepOptions::default(),
            |_key| async { Ok(chrono::Utc::now()) },
        )
        .await
    }

    pub async fn random_u64(&mut self) -> anyhow::Result<u64> {
        self.run_step(
            "durable::random",
            "random",
            StepOptions::default(),
            |_key| async { Ok(rand::random::<u64>()) },
        )
        .await
    }

    pub async fn uuid(&mut self) -> anyhow::Result<Uuid> {
        self.run_step(
            "durable::uuid",
            "uuid",
            StepOptions::default(),
            |_key| async { Ok(Uuid::new_v4()) },
        )
        .await
    }

    async fn saved_result<T: DeserializeOwned>(
        &self,
        step_id: i32,
        name: &str,
        kind: &str,
    ) -> anyhow::Result<Option<T>> {
        let saved: Option<(
            String,
            String,
            Option<serde_json::Value>,
            Option<String>,
            i32,
        )> = sqlx::query_as(
            "SELECT name, kind, output, error, attempts
                 FROM steps WHERE workflow_id = $1 AND step_id = $2",
        )
        .bind(self.workflow_id)
        .bind(step_id)
        .fetch_optional(&self.pool)
        .await?;

        if let Some((saved_name, saved_kind, output, error, attempts)) = saved {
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
            if let Some(message) = error {
                return Err(Error::StepFailed {
                    step_id,
                    name: name.to_string(),
                    attempts,
                    message,
                }
                .into());
            }
            let output = output.unwrap_or(serde_json::Value::Null);
            return Ok(Some(serde_json::from_value(output)?));
        }
        Ok(None)
    }
}
