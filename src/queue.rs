use std::{collections::BTreeSet, time::Duration};

use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{child, failpoint::crash_point, notify, version};

#[derive(Debug, Clone, Default)]
pub struct EnqueueOptions {
    pub id: Option<Uuid>,
    pub priority: i32,
    pub app_version: Option<String>,
}

pub async fn enqueue(
    pool: &PgPool,
    queue: &str,
    name: &str,
    input: Value,
    opts: EnqueueOptions,
) -> anyhow::Result<Uuid> {
    let id = opts.id.unwrap_or_else(Uuid::new_v4);

    let inserted = sqlx::query(
        "INSERT INTO workflows (id, name, input, status, queue_name, priority, app_version)
         VALUES ($1, $2, $3, 'ENQUEUED', $4, $5, $6)
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(id)
    .bind(name)
    .bind(input)
    .bind(queue)
    .bind(opts.priority)
    .bind(opts.app_version.as_deref().unwrap_or(version::DEFAULT))
    .execute(pool)
    .await?
    .rows_affected();

    if inserted == 1 {
        notify::wake(pool, queue.to_string()).await;
    }
    Ok(id)
}

/// A workflow this worker now owns. `epoch` must accompany every write.
#[derive(Debug, sqlx::FromRow)]
pub struct Claimed {
    pub id: Uuid,
    pub name: String,
    pub input: Value,
    pub epoch: i64,
    pub parent_id: Option<Uuid>,
}

pub async fn claim(
    pool: &PgPool,
    executor_id: &str,
    queue: &str,
    limit: i64,
    lease: Duration,
    app_version: &str,
) -> anyhow::Result<Vec<Claimed>> {
    let claimed = sqlx::query_as::<_, Claimed>(
        "WITH picked AS MATERIALIZED (
             SELECT id FROM workflows
             WHERE status = 'ENQUEUED' AND queue_name = $2 AND app_version = $5
               AND (not_before IS NULL OR not_before <= now())
             ORDER BY priority, created_at
             LIMIT $3
             FOR UPDATE SKIP LOCKED
         )
         UPDATE workflows w
         SET status = 'RUNNING',
             executor_id = $1,
             epoch = w.epoch + 1,
             wait_reason = NULL,
             lease_expires_at = now() + make_interval(secs => $4),
             updated_at = now()
         FROM picked
         WHERE w.id = picked.id
         RETURNING w.id, w.name, w.input, w.epoch, w.parent_id",
    )
    .bind(executor_id)
    .bind(queue)
    .bind(limit)
    .bind(lease.as_secs_f64())
    .bind(app_version)
    .fetch_all(pool)
    .await?;

    crash_point!("claim.after_commit", !claimed.is_empty());
    Ok(claimed)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn insert_running(
    pool: &PgPool,
    id: Uuid,
    name: &str,
    input: &Value,
    priority: i32,
    queue: &str,
    executor_id: &str,
    lease: Duration,
    app_version: &str,
) -> anyhow::Result<bool> {
    let inserted = sqlx::query(
        "INSERT INTO workflows (id, name, input, status, queue_name, priority, app_version,
                                executor_id, epoch, lease_expires_at)
         VALUES ($1, $2, $3, 'RUNNING', $4, $5, $6, $7, 1, now() + make_interval(secs => $8))
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(id)
    .bind(name)
    .bind(input)
    .bind(queue)
    .bind(priority)
    .bind(app_version)
    .bind(executor_id)
    .bind(lease.as_secs_f64())
    .execute(pool)
    .await?
    .rows_affected()
        == 1;

    crash_point!("start.after_commit", inserted);
    Ok(inserted)
}

pub async fn release(pool: &PgPool, id: Uuid, epoch: i64) -> anyhow::Result<()> {
    sqlx::query(
        "UPDATE workflows
         SET status = 'ENQUEUED', executor_id = NULL, lease_expires_at = NULL,
             not_before = now() + interval '5 seconds', updated_at = now()
         WHERE id = $1 AND epoch = $2 AND status = 'RUNNING'",
    )
    .bind(id)
    .bind(epoch)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn heartbeat(
    pool: &PgPool,
    executor_id: &str,
    ids: &[Uuid],
    lease: Duration,
) -> anyhow::Result<()> {
    sqlx::query(
        "UPDATE workflows
         SET lease_expires_at = now() + make_interval(secs => $3)
         WHERE id = ANY($1) AND executor_id = $2 AND status = 'RUNNING'",
    )
    .bind(ids)
    .bind(executor_id)
    .bind(lease.as_secs_f64())
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn reap(pool: &PgPool, app_version: &str) -> anyhow::Result<u64> {
    let queues: Vec<String> = sqlx::query_scalar(
        "UPDATE workflows
         SET status = 'ENQUEUED', executor_id = NULL, lease_expires_at = NULL, updated_at = now()
         WHERE status = 'RUNNING' AND lease_expires_at < now() AND app_version = $1
         RETURNING queue_name",
    )
    .bind(app_version)
    .fetch_all(pool)
    .await?;
    let released = queues.len() as u64;
    for queue in BTreeSet::from_iter(queues) {
        notify::wake(pool, queue).await;
    }
    Ok(released)
}

pub async fn release_owned(pool: &PgPool, executor_id: &str) -> anyhow::Result<u64> {
    let queues: Vec<String> = sqlx::query_scalar(
        "UPDATE workflows
         SET status = 'ENQUEUED', executor_id = NULL, lease_expires_at = NULL, updated_at = now()
         WHERE status = 'RUNNING' AND executor_id = $1
         RETURNING queue_name",
    )
    .bind(executor_id)
    .fetch_all(pool)
    .await?;
    let released = queues.len() as u64;
    for queue in BTreeSet::from_iter(queues) {
        notify::wake(pool, queue).await;
    }
    Ok(released)
}

pub async fn cancel(pool: &PgPool, id: Uuid) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;

    let cancelled: Option<Option<Uuid>> = sqlx::query_scalar(
        "UPDATE workflows
         SET status = 'CANCELLED', executor_id = NULL, lease_expires_at = NULL,
             not_before = NULL, wait_reason = NULL, updated_at = now()
         WHERE id = $1 AND status IN ('ENQUEUED', 'RUNNING')
         RETURNING parent_id",
    )
    .bind(id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some(parent_id) = cancelled else {
        return Ok(false);
    };
    let woken = match parent_id {
        Some(parent_id) => {
            let error = Some("cancelled".to_string());
            child::notify_parent(&mut tx, parent_id, id, None, error).await?
        }
        None => None,
    };

    tx.commit().await?;
    if let Some(queue) = woken {
        notify::wake(pool, queue).await;
    }
    Ok(true)
}

pub async fn fork(
    pool: &PgPool,
    source: Uuid,
    from_step: i32,
    app_version: &str,
) -> anyhow::Result<Uuid> {
    let mut tx = pool.begin().await?;

    let recorded: Option<i64> = sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM steps WHERE workflow_id = w.id AND step_id < $2)
         FROM workflows w WHERE w.id = $1
         FOR UPDATE",
    )
    .bind(source)
    .bind(from_step)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(recorded) = recorded else {
        anyhow::bail!("no workflow with id {source}");
    };
    anyhow::ensure!(
        from_step >= 0 && recorded == i64::from(from_step),
        "cannot fork from step {from_step}: only {recorded} earlier steps are recorded"
    );

    let unfinished_children: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM steps c
         WHERE c.workflow_id = $1 AND c.step_id < $2 AND c.kind = 'child'
           AND NOT EXISTS (
             SELECT 1 FROM steps r
             WHERE r.workflow_id = $1 AND r.step_id < $2 AND r.kind = 'recv'
               AND r.name = 'durable::recv:__child_done:' || (c.output #>> '{}'))",
    )
    .bind(source)
    .bind(from_step)
    .fetch_one(&mut *tx)
    .await?;
    anyhow::ensure!(
        unfinished_children == 0,
        "cannot fork from step {from_step}: a child started before it reports only to the original"
    );

    let id = Uuid::new_v4();

    let queue: String = sqlx::query_scalar(
        "INSERT INTO workflows (id, name, input, status, queue_name, priority, app_version, epoch)
         SELECT $1, name, input, 'ENQUEUED', queue_name, priority, $3, 1
         FROM workflows WHERE id = $2
         RETURNING queue_name",
    )
    .bind(id)
    .bind(source)
    .bind(app_version)
    .fetch_one(&mut *tx)
    .await?;

    sqlx::query(
        "INSERT INTO steps (workflow_id, step_id, name, kind, output, error, attempts, completed_at)
         SELECT $1, step_id, name, kind, output, error, attempts, completed_at
         FROM steps WHERE workflow_id = $2 AND step_id < $3",
    )
    .bind(id)
    .bind(source)
    .bind(from_step)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        "INSERT INTO workflow_events (workflow_id, key, value)
         SELECT $1, e.key, e.value FROM workflow_events e
         WHERE e.workflow_id = $2 AND EXISTS (
             SELECT 1 FROM steps s
             WHERE s.workflow_id = $1 AND s.kind = 'event'
               AND s.name = 'durable::set_event:' || e.key)",
    )
    .bind(id)
    .bind(source)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    notify::wake(pool, queue).await;
    Ok(id)
}
