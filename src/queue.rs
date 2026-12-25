use std::time::Duration;

use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{child, version};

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

    sqlx::query(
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
    .await?;

    Ok(id)
}

/// A workflow this worker now owns. `epoch` must accompany every write.
#[derive(Debug, sqlx::FromRow)]
pub struct Claimed {
    pub id: Uuid,
    pub name: String,
    pub input: Value,
    pub epoch: i64,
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
         RETURNING w.id, w.name, w.input, w.epoch",
    )
    .bind(executor_id)
    .bind(queue)
    .bind(limit)
    .bind(lease.as_secs_f64())
    .bind(app_version)
    .fetch_all(pool)
    .await?;

    Ok(claimed)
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
    let result = sqlx::query(
        "UPDATE workflows
         SET status = 'ENQUEUED', executor_id = NULL, lease_expires_at = NULL, updated_at = now()
         WHERE status = 'RUNNING' AND lease_expires_at < now() AND app_version = $1",
    )
    .bind(app_version)
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}

pub async fn release_owned(pool: &PgPool, executor_id: &str) -> anyhow::Result<u64> {
    let result = sqlx::query(
        "UPDATE workflows
         SET status = 'ENQUEUED', executor_id = NULL, lease_expires_at = NULL, updated_at = now()
         WHERE status = 'RUNNING' AND executor_id = $1",
    )
    .bind(executor_id)
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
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
    if let Some(parent_id) = parent_id {
        child::notify_parent(&mut tx, parent_id, id, None, Some("cancelled".to_string())).await?;
    }

    tx.commit().await?;
    Ok(true)
}
