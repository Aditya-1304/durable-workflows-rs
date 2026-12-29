use std::{sync::Arc, time::Duration};

use serde_json::Value;
use sqlx::PgPool;
use tokio::{
    sync::{Mutex, mpsc, oneshot},
    task::JoinSet,
};
use uuid::Uuid;

use crate::executor::FIRST_EPOCH;

const MAX_BATCH: usize = 128;
const WRITERS: usize = 4;

pub(crate) struct StepWrite {
    pub workflow_id: Uuid,
    pub epoch: i64,
    pub step_id: i32,
    pub name: String,
    pub kind: String,
    pub output: Option<Value>,
    pub error: Option<String>,
    pub attempts: i32,
}

pub(crate) struct FinalWrite {
    pub workflow_id: Uuid,
    pub epoch: i64,
    pub status: &'static str,
    pub output: Option<Value>,
    pub error: Option<String>,
}

pub(crate) struct StartWrite {
    pub id: Uuid,
    pub name: String,
    pub input: Value,
    pub priority: i32,
    pub queue: String,
    pub executor_id: String,
    pub lease: Duration,
    pub app_version: String,
}

struct Job<T> {
    write: Arc<T>,
    saved: oneshot::Sender<bool>,
}

type Inbox<T> = Arc<Mutex<mpsc::UnboundedReceiver<Job<T>>>>;

#[derive(Clone)]
pub(crate) struct Batcher {
    starts: mpsc::UnboundedSender<Job<StartWrite>>,
    steps: mpsc::UnboundedSender<Job<StepWrite>>,
    finals: mpsc::UnboundedSender<Job<FinalWrite>>,
}

trait Write: Send + Sync + 'static {
    fn key(&self) -> (Uuid, i64);
    fn save(
        pool: &PgPool,
        writes: &[Arc<Self>],
    ) -> impl Future<Output = sqlx::Result<Vec<(Uuid, i64)>>> + Send;
}

impl Batcher {
    pub fn spawn(pool: &PgPool, tasks: &mut JoinSet<()>) -> Self {
        Self {
            starts: spawn_writers(pool, tasks),
            steps: spawn_writers(pool, tasks),
            finals: spawn_writers(pool, tasks),
        }
    }

    pub async fn start(&self, write: &Arc<StartWrite>) -> bool {
        submit(&self.starts, write).await
    }

    pub async fn step(&self, write: &Arc<StepWrite>) -> bool {
        submit(&self.steps, write).await
    }

    pub async fn finish(&self, write: &Arc<FinalWrite>) -> bool {
        submit(&self.finals, write).await
    }
}

async fn submit<T>(inbox: &mpsc::UnboundedSender<Job<T>>, write: &Arc<T>) -> bool {
    let (saved, answer) = oneshot::channel();
    let job = Job {
        write: write.clone(),
        saved,
    };
    inbox.send(job).is_ok() && answer.await.unwrap_or(false)
}

fn spawn_writers<T: Write>(
    pool: &PgPool,
    tasks: &mut JoinSet<()>,
) -> mpsc::UnboundedSender<Job<T>> {
    let (sender, receiver) = mpsc::unbounded_channel();
    let inbox = Arc::new(Mutex::new(receiver));
    for _ in 0..WRITERS {
        tasks.spawn(write_batches(pool.clone(), inbox.clone()));
    }
    sender
}

async fn write_batches<T: Write>(pool: PgPool, inbox: Inbox<T>) {
    let mut jobs = Vec::with_capacity(MAX_BATCH);
    while inbox.lock().await.recv_many(&mut jobs, MAX_BATCH).await > 0 {
        let writes: Vec<_> = jobs.iter().map(|job| job.write.clone()).collect();
        let saved = T::save(&pool, &writes).await.unwrap_or_else(|e| {
            tracing::debug!("batch failed, writing one by one: {e:#}");
            Vec::new()
        });
        for job in jobs.drain(..) {
            let _ = job.saved.send(saved.contains(&job.write.key()));
        }
    }
}

impl Write for StartWrite {
    fn key(&self) -> (Uuid, i64) {
        (self.id, FIRST_EPOCH)
    }

    async fn save(pool: &PgPool, writes: &[Arc<Self>]) -> sqlx::Result<Vec<(Uuid, i64)>> {
        let ids: Vec<_> = writes.iter().map(|w| w.id).collect();
        let names: Vec<_> = writes.iter().map(|w| w.name.as_str()).collect();
        let inputs: Vec<_> = writes.iter().map(|w| &w.input).collect();
        let priorities: Vec<_> = writes.iter().map(|w| w.priority).collect();
        let queues: Vec<_> = writes.iter().map(|w| w.queue.as_str()).collect();
        let executors: Vec<_> = writes.iter().map(|w| w.executor_id.as_str()).collect();
        let leases: Vec<_> = writes.iter().map(|w| w.lease.as_secs_f64()).collect();
        let versions: Vec<_> = writes.iter().map(|w| w.app_version.as_str()).collect();

        sqlx::query_as(
            "INSERT INTO workflows (id, name, input, status, priority, queue_name, executor_id,
                                    lease_expires_at, app_version, epoch)
             SELECT id, name, input, 'RUNNING', priority, queue, executor,
                    now() + make_interval(secs => lease), version, 1
             FROM unnest($1::uuid[], $2::text[], $3::jsonb[], $4::int[], $5::text[], $6::text[],
                         $7::float8[], $8::text[])
                 AS i (id, name, input, priority, queue, executor, lease, version)
             ON CONFLICT (id) DO NOTHING
             RETURNING id, epoch",
        )
        .bind(ids)
        .bind(names)
        .bind(inputs)
        .bind(priorities)
        .bind(queues)
        .bind(executors)
        .bind(leases)
        .bind(versions)
        .fetch_all(pool)
        .await
    }
}

impl Write for StepWrite {
    fn key(&self) -> (Uuid, i64) {
        (self.workflow_id, self.epoch)
    }

    async fn save(pool: &PgPool, writes: &[Arc<Self>]) -> sqlx::Result<Vec<(Uuid, i64)>> {
        let ids: Vec<_> = writes.iter().map(|w| w.workflow_id).collect();
        let epochs: Vec<_> = writes.iter().map(|w| w.epoch).collect();
        let step_ids: Vec<_> = writes.iter().map(|w| w.step_id).collect();
        let names: Vec<_> = writes.iter().map(|w| w.name.as_str()).collect();
        let kinds: Vec<_> = writes.iter().map(|w| w.kind.as_str()).collect();
        let outputs: Vec<_> = writes.iter().map(|w| w.output.as_ref()).collect();
        let errors: Vec<_> = writes.iter().map(|w| w.error.as_deref()).collect();
        let attempts: Vec<_> = writes.iter().map(|w| w.attempts).collect();

        sqlx::query_as(
            "WITH input AS MATERIALIZED (
                 SELECT * FROM unnest(
                     (SELECT $1::uuid[]), (SELECT $2::bigint[]), (SELECT $3::int[]),
                     (SELECT $4::text[]), (SELECT $5::text[]), (SELECT $6::jsonb[]),
                     (SELECT $7::text[]), (SELECT $8::int[]))
                     AS i (workflow_id, epoch, step_id, name, kind, output, error, attempts)
             ), owner AS MATERIALIZED (
                 SELECT w.id, w.epoch FROM input i CROSS JOIN LATERAL (
                     SELECT id, epoch FROM workflows
                     WHERE id = i.workflow_id AND epoch = i.epoch AND status = 'RUNNING'
                     FOR NO KEY UPDATE SKIP LOCKED
                 ) w
             )
             INSERT INTO steps (workflow_id, step_id, name, kind, output, error, attempts)
             SELECT CASE WHEN $9 AND set_config('durable.writer_epoch', i.epoch::text, true) = ''
                         THEN NULL ELSE i.workflow_id END,
                    i.step_id, i.name, i.kind, i.output, i.error, i.attempts
             FROM input i JOIN owner o ON o.id = i.workflow_id AND o.epoch = i.epoch
             ON CONFLICT DO NOTHING
             RETURNING workflow_id, (SELECT o.epoch FROM owner o WHERE o.id = workflow_id)",
        )
        .bind(ids)
        .bind(epochs)
        .bind(step_ids)
        .bind(names)
        .bind(kinds)
        .bind(outputs)
        .bind(errors)
        .bind(attempts)
        .bind(cfg!(feature = "failpoints"))
        .fetch_all(pool)
        .await
    }
}

impl Write for FinalWrite {
    fn key(&self) -> (Uuid, i64) {
        (self.workflow_id, self.epoch)
    }

    async fn save(pool: &PgPool, writes: &[Arc<Self>]) -> sqlx::Result<Vec<(Uuid, i64)>> {
        let ids: Vec<_> = writes.iter().map(|w| w.workflow_id).collect();
        let epochs: Vec<_> = writes.iter().map(|w| w.epoch).collect();
        let statuses: Vec<_> = writes.iter().map(|w| w.status).collect();
        let outputs: Vec<_> = writes.iter().map(|w| w.output.as_ref()).collect();
        let errors: Vec<_> = writes.iter().map(|w| w.error.as_deref()).collect();

        sqlx::query_as(
            "WITH input AS MATERIALIZED (
                 SELECT * FROM unnest(
                     (SELECT $1::uuid[]), (SELECT $2::bigint[]), (SELECT $3::text[]),
                     (SELECT $4::jsonb[]), (SELECT $5::text[]))
                     AS i (workflow_id, epoch, status, output, error)
             ), owner AS MATERIALIZED (
                 SELECT w.id, w.epoch FROM input i CROSS JOIN LATERAL (
                     SELECT id, epoch FROM workflows
                     WHERE id = i.workflow_id AND epoch = i.epoch AND status = 'RUNNING'
                     FOR NO KEY UPDATE SKIP LOCKED
                 ) w
             )
             UPDATE workflows w
             SET status = CASE WHEN $6
                                AND set_config('durable.writer_epoch', i.epoch::text, true) = ''
                               THEN NULL ELSE i.status END,
                 output = i.output, error = i.error, updated_at = now()
             FROM input i JOIN owner o ON o.id = i.workflow_id AND o.epoch = i.epoch
             WHERE w.id = o.id AND o.epoch + 0 BETWEEN 0 AND 9223372036854775807
             RETURNING w.id, w.epoch",
        )
        .bind(ids)
        .bind(epochs)
        .bind(statuses)
        .bind(outputs)
        .bind(errors)
        .bind(cfg!(feature = "failpoints"))
        .fetch_all(pool)
        .await
    }
}
