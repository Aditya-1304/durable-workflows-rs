use crate::batch::{Batcher, Outcome, StepWrite};
use crate::error::Error;
use crate::failpoint::{crash_point, stamp_epoch};
use crate::persist;
use crate::registry::BoxFut;
use crate::retry::{StepOptions, is_permanent};
use crate::stats;
use chrono::{DateTime, Utc};
use serde::{Serialize, de::DeserializeOwned};
use sqlx::{PgConnection, PgExecutor, PgPool};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tracing::{Instrument, Span, field::Empty};
use uuid::Uuid;

const SUSPEND_AFTER: Duration = Duration::from_secs(5);

pub(crate) fn step_span(step_id: i32, name: &str, kind: &str) -> Span {
    tracing::info_span!("step", step_id, name, kind, attempt = Empty)
}

#[derive(sqlx::FromRow)]
pub(crate) struct Entry {
    step_id: i32,
    pub(crate) name: String,
    pub(crate) kind: String,
    output: Option<serde_json::Value>,
    error: Option<String>,
    attempts: i32,
}

pub struct WorkflowCtx {
    pub(crate) pool: PgPool,
    pub(crate) workflow_id: Uuid,
    epoch: i64,
    pub(crate) next_step: i32,
    pub(crate) replay_only: bool,
    journal: Option<HashMap<i32, Entry>>,
    pub(crate) batcher: Option<Batcher>,
}

impl WorkflowCtx {
    pub fn new(pool: PgPool, workflow_id: Uuid, epoch: i64) -> Self {
        Self {
            pool,
            workflow_id,
            epoch,
            next_step: 0,
            replay_only: false,
            journal: None,
            batcher: None,
        }
    }

    pub(crate) fn without_journal(mut self) -> Self {
        self.journal = Some(HashMap::new());
        self
    }

    pub(crate) async fn journal(&mut self) -> anyhow::Result<&mut HashMap<i32, Entry>> {
        if self.journal.is_none() {
            let entries: Vec<Entry> = sqlx::query_as(
                "SELECT step_id, name, kind, output, error, attempts
                 FROM steps WHERE workflow_id = $1",
            )
            .bind(self.workflow_id)
            .fetch_all(&self.pool)
            .await?;
            self.journal = Some(entries.into_iter().map(|e| (e.step_id, e)).collect());
        }
        Ok(self.journal.get_or_insert_default())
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

        let run = self.execute_tx(step_id, name, kind, f);
        stats::observe_step(step_id, name, kind, run).await
    }

    async fn execute_tx<T, F>(
        &self,
        step_id: i32,
        name: &str,
        kind: &str,
        f: F,
    ) -> anyhow::Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: for<'c> FnOnce(&'c mut PgConnection) -> BoxFut<'c, anyhow::Result<T>>,
    {
        Span::current().record("attempt", 1);
        crash_point!("step.before_run");
        let mut tx = self.pool.begin().await?;

        match f(&mut *tx).await {
            Ok(value) => {
                crash_point!("step.after_run_before_checkpoint");
                let output = serde_json::to_value(&value)?;
                self.checkpoint_in(&mut tx, step_id, name, kind, Some(output))
                    .await?;

                if std::env::var("CRASH_AFTER").is_ok_and(|v| v == name) {
                    eprintln!(">>> CRASH_AFTER={name}: aborting before COMMIT");
                    std::process::abort();
                }

                tx.commit().await?;
                crash_point!("checkpoint.after_commit_before_return");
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

    pub(crate) async fn run_step<T, F, Fut>(
        &mut self,
        name: &str,
        kind: &'static str,
        opts: StepOptions,
        f: F,
    ) -> anyhow::Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnMut(String) -> Fut,
        Fut: Future<Output = anyhow::Result<T>>,
    {
        let step_id = self.next_step;
        self.next_step += 1;

        if let Some(v) = self.saved_result(step_id, name, kind).await? {
            return Ok(v);
        }
        if self.replay_only {
            return Err(Error::ReplayEnd { step_id }.into());
        }

        let run = self.execute_step(step_id, name, kind, opts, f);
        stats::observe_step(step_id, name, kind, run).await
    }

    async fn execute_step<T, F, Fut>(
        &self,
        step_id: i32,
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
        let key = format!("{}:{}", self.workflow_id, step_id);
        crash_point!("step.before_run");
        let mut attempt: i32 = 0;
        let outcome = loop {
            attempt += 1;
            Span::current().record("attempt", attempt);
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
                    stats::retried();
                    tokio::time::sleep(delay).await;
                }
            }
        };

        crash_point!("saga.after_compensation_run", kind == "compensate");
        crash_point!("step.after_run_before_checkpoint");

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

    pub(crate) async fn save_step(
        &self,
        step_id: i32,
        name: &str,
        kind: &str,
        output: Option<serde_json::Value>,
        error: Option<&str>,
        attempts: i32,
    ) -> anyhow::Result<()> {
        let error = error.map(persist::storable);
        let saving = Instant::now();
        let outcome = match &self.batcher {
            Some(batcher) => {
                let write = Arc::new(StepWrite {
                    workflow_id: self.workflow_id,
                    epoch: self.epoch,
                    step_id,
                    name: name.to_string(),
                    kind: kind.to_string(),
                    output: output.clone(),
                    error: error.clone(),
                    attempts,
                });
                batcher.step(&write).await
            }
            None => Outcome::Unsaved,
        };
        let rejected = match outcome {
            Outcome::Saved => None,
            Outcome::Rejected(reason) => Some(reason),
            Outcome::Unsaved => {
                let (output, error) = (&output, error.as_deref());
                let saved = persist::retry!(
                    self.checkpoint(&self.pool, step_id, name, kind, output, error, attempts)
                        .await
                );
                match saved {
                    Ok(_) => None,
                    Err(e) => Some(persist::rejection(&e).ok_or(e)?),
                }
            }
        };
        stats::step_saved(saving.elapsed());
        let Some(reason) = rejected else {
            crash_point!("checkpoint.after_commit_before_return");
            return Ok(());
        };

        let message = format!("result could not be saved: {}", persist::storable(&reason));
        let error = Some(message.as_str());
        persist::retry!(
            self.checkpoint(&self.pool, step_id, name, kind, &None, error, attempts)
                .await
        )?;
        Err(Error::StepFailed {
            step_id,
            name: name.to_string(),
            attempts,
            message,
        }
        .into())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn checkpoint(
        &self,
        executor: impl PgExecutor<'_>,
        step_id: i32,
        name: &str,
        kind: &str,
        output: &Option<serde_json::Value>,
        error: Option<&str>,
        attempts: i32,
    ) -> anyhow::Result<bool> {
        let (owned, saved): (bool, bool) = sqlx::query_as(
            "WITH owner AS (
                 SELECT id,
                     CASE WHEN $8 THEN set_config('durable.writer_epoch', $2::text, true) END
                 FROM workflows
                 WHERE id = $1 AND epoch = $2 AND status = 'RUNNING'
                 FOR NO KEY UPDATE
             ), saved AS (
                 INSERT INTO steps (workflow_id, step_id, name, kind, output, error, attempts)
                 SELECT id, $3, $4, $5, $6, $7, $9 FROM owner
                 ON CONFLICT DO NOTHING
                 RETURNING step_id
             )
             SELECT EXISTS (SELECT 1 FROM owner), EXISTS (SELECT 1 FROM saved)",
        )
        .bind(self.workflow_id)
        .bind(self.epoch)
        .bind(step_id)
        .bind(name)
        .bind(kind)
        .bind(output)
        .bind(error)
        .bind(cfg!(feature = "failpoints"))
        .bind(attempts)
        .fetch_one(executor)
        .await?;

        if !owned {
            return Err(Error::Fenced {
                workflow_id: self.workflow_id,
                epoch: self.epoch,
            }
            .into());
        }
        Ok(saved)
    }

    pub(crate) async fn checkpoint_in(
        &self,
        conn: &mut PgConnection,
        step_id: i32,
        name: &str,
        kind: &str,
        output: Option<serde_json::Value>,
    ) -> anyhow::Result<()> {
        let saved = self
            .checkpoint(conn, step_id, name, kind, &output, None, 1)
            .await?;
        anyhow::ensure!(saved, "step {step_id} '{name}' is already recorded");
        Ok(())
    }

    pub(crate) async fn fence(&self, conn: &mut PgConnection) -> anyhow::Result<()> {
        stamp_epoch(conn, self.epoch).await?;
        let result = sqlx::query(
            "SELECT 1 FROM workflows
             WHERE id = $1 AND epoch = $2 AND status = 'RUNNING'
             FOR NO KEY UPDATE",
        )
        .bind(self.workflow_id)
        .bind(self.epoch)
        .execute(&mut *conn)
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

    pub async fn sleep(&mut self, duration: Duration) -> anyhow::Result<()> {
        let name = "durable::sleep";
        let kind = "sleep";
        let step_id = self.next_step;
        self.next_step += 1;

        let saved: Option<DateTime<Utc>> = self.saved_result(step_id, name, kind).await?;
        let (wake_at, remaining) = match saved {
            Some(wake_at) => (wake_at, None),
            None => {
                if self.replay_only {
                    return Err(Error::ReplayEnd { step_id }.into());
                }
                let wake_at: DateTime<Utc> =
                    sqlx::query_scalar("SELECT now() + make_interval(secs => $1)")
                        .bind(duration.as_secs_f64())
                        .fetch_one(&self.pool)
                        .await?;
                let output = serde_json::to_value(wake_at)?;
                self.save_step(step_id, name, kind, Some(output), None, 1)
                    .await?;
                stats::step(kind, "ok");
                crash_point!("sleep.after_record_before_suspend");
                (wake_at, Some(duration))
            }
        };

        if self.replay_only {
            return Ok(());
        }
        let remaining = match remaining {
            Some(remaining) => remaining,
            None => self.time_until(wake_at).await?,
        };
        if remaining.is_zero() {
            return Ok(());
        }
        self.wait_until(wake_at, remaining, "sleep")
            .instrument(step_span(step_id, name, kind))
            .await
    }

    async fn time_until(&self, wake_at: DateTime<Utc>) -> anyhow::Result<Duration> {
        let remaining: f64 = sqlx::query_scalar("SELECT EXTRACT(EPOCH FROM ($1 - now()))::float8")
            .bind(wake_at)
            .fetch_one(&self.pool)
            .await?;

        Ok(Duration::from_secs_f64(remaining.max(0.0)))
    }

    async fn wait_until(
        &self,
        wake_at: DateTime<Utc>,
        remaining: Duration,
        reason: &str,
    ) -> anyhow::Result<()> {
        if remaining <= SUSPEND_AFTER {
            tokio::time::sleep(remaining).await;
            return Ok(());
        }

        let mut tx = self.pool.begin().await?;
        self.suspend(&mut tx, wake_at, reason).await?;
        tx.commit().await?;
        Err(Error::Suspended {
            workflow_id: self.workflow_id,
        }
        .into())
    }

    async fn suspend(
        &self,
        conn: &mut PgConnection,
        wake_at: DateTime<Utc>,
        reason: &str,
    ) -> anyhow::Result<()> {
        stamp_epoch(conn, self.epoch).await?;
        let result = sqlx::query(
            "UPDATE workflows
             SET status = 'ENQUEUED', executor_id = NULL, lease_expires_at = NULL,
                 not_before = $3, wait_reason = $4, updated_at = now()
             WHERE id = $1 AND epoch = $2 AND status = 'RUNNING'",
        )
        .bind(self.workflow_id)
        .bind(self.epoch)
        .bind(wake_at)
        .bind(reason)
        .execute(&mut *conn)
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

    pub async fn recv<T: DeserializeOwned>(
        &mut self,
        topic: &str,
        timeout: Duration,
    ) -> anyhow::Result<Option<T>> {
        let name = format!("durable::recv:{topic}");
        let deadline_id = self.next_step;
        let recv_id = deadline_id + 1;
        self.next_step += 2;

        let saved: Option<DateTime<Utc>> = self
            .saved_result(deadline_id, &name, "recv_deadline")
            .await?;
        let deadline = match saved {
            Some(deadline) => deadline,
            None => {
                if self.replay_only {
                    return Err(Error::ReplayEnd {
                        step_id: deadline_id,
                    }
                    .into());
                }
                let deadline: DateTime<Utc> =
                    sqlx::query_scalar("SELECT now() + make_interval(secs => $1)")
                        .bind(timeout.as_secs_f64())
                        .fetch_one(&self.pool)
                        .await?;
                let output = serde_json::to_value(deadline)?;
                self.save_step(deadline_id, &name, "recv_deadline", Some(output), None, 1)
                    .await?;
                deadline
            }
        };

        if let Some(value) = self.saved_result(recv_id, &name, "recv").await? {
            return Ok(value);
        }
        if self.replay_only {
            return Err(Error::ReplayEnd { step_id: recv_id }.into());
        }

        let run = self.receive(recv_id, &name, topic, deadline);
        stats::observe_step(recv_id, &name, "recv", run).await
    }

    async fn receive<T: DeserializeOwned>(
        &self,
        recv_id: i32,
        name: &str,
        topic: &str,
        deadline: DateTime<Utc>,
    ) -> anyhow::Result<Option<T>> {
        let mut tx = self.pool.begin().await?;
        self.fence(&mut tx).await?;

        let message: Option<(i64, serde_json::Value)> = sqlx::query_as(
            "SELECT id, payload FROM notifications
             WHERE workflow_id = $1 AND topic = $2 AND consumed_by_step IS NULL
             ORDER BY id
             LIMIT 1
             FOR UPDATE",
        )
        .bind(self.workflow_id)
        .bind(topic)
        .fetch_optional(&mut *tx)
        .await?;

        let (output, value) = match message {
            Some((message_id, payload)) => {
                let value: T = serde_json::from_value(payload.clone())?;
                sqlx::query("UPDATE notifications SET consumed_by_step = $2 WHERE id = $1")
                    .bind(message_id)
                    .bind(recv_id)
                    .execute(&mut *tx)
                    .await?;
                (payload, Some(value))
            }
            None => {
                let expired: bool = sqlx::query_scalar("SELECT now() >= $1")
                    .bind(deadline)
                    .fetch_one(&mut *tx)
                    .await?;
                if !expired {
                    self.suspend(&mut tx, deadline, &format!("recv:{topic}"))
                        .await?;
                    tx.commit().await?;
                    return Err(Error::Suspended {
                        workflow_id: self.workflow_id,
                    }
                    .into());
                }
                (serde_json::Value::Null, None)
            }
        };

        sqlx::query(
            "INSERT INTO steps (workflow_id, step_id, name, kind, output)
             VALUES ($1, $2, $3, 'recv', $4)",
        )
        .bind(self.workflow_id)
        .bind(recv_id)
        .bind(name)
        .bind(output)
        .execute(&mut *tx)
        .await?;

        if std::env::var("CRASH_AFTER").is_ok_and(|v| v == name) {
            eprintln!(">>> CRASH_AFTER={name}: aborting before COMMIT");
            std::process::abort();
        }

        crash_point!("recv.after_consume_before_commit", value.is_some());
        tx.commit().await?;
        crash_point!("checkpoint.after_commit_before_return");
        Ok(value)
    }

    pub async fn set_event<T: Serialize>(&mut self, key: &str, value: &T) -> anyhow::Result<()> {
        let name = format!("durable::set_event:{key}");
        let step_id = self.next_step;
        self.next_step += 1;

        if self
            .saved_result::<()>(step_id, &name, "event")
            .await?
            .is_some()
        {
            return Ok(());
        }
        if self.replay_only {
            return Err(Error::ReplayEnd { step_id }.into());
        }

        let run = self.save_event(step_id, &name, key, serde_json::to_value(value)?);
        stats::observe_step(step_id, &name, "event", run).await
    }

    async fn save_event(
        &self,
        step_id: i32,
        name: &str,
        key: &str,
        value: serde_json::Value,
    ) -> anyhow::Result<()> {
        let mut tx = self.pool.begin().await?;
        self.checkpoint_in(&mut tx, step_id, name, "event", None)
            .await?;

        sqlx::query(
            "INSERT INTO workflow_events (workflow_id, key, value)
             VALUES ($1, $2, $3)
             ON CONFLICT (workflow_id, key) DO UPDATE SET value = EXCLUDED.value",
        )
        .bind(self.workflow_id)
        .bind(key)
        .bind(value)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        crash_point!("checkpoint.after_commit_before_return");
        Ok(())
    }

    pub(crate) async fn saved_result<T: DeserializeOwned>(
        &mut self,
        step_id: i32,
        name: &str,
        kind: &str,
    ) -> anyhow::Result<Option<T>> {
        let Some(entry) = self.journal().await?.remove(&step_id) else {
            return Ok(None);
        };
        if entry.name != name || entry.kind != kind {
            return Err(Error::NonDeterminism {
                workflow_id: self.workflow_id,
                step_id,
                expected: entry.name,
                expected_kind: entry.kind,
                got: name.to_string(),
                got_kind: kind.to_string(),
            }
            .into());
        }
        if let Some(message) = entry.error {
            return Err(Error::StepFailed {
                step_id,
                name: name.to_string(),
                attempts: entry.attempts,
                message,
            }
            .into());
        }
        let output = entry.output.unwrap_or(serde_json::Value::Null);
        Ok(Some(serde_json::from_value(output)?))
    }
}
