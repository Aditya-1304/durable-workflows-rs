use std::time::Duration;

use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Debug, Clone, Default)]
pub struct EnqueueOptions {
    pub id: Option<Uuid>,
    pub priority: i32,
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
        "INSERT INTO workflows (id, name, input, status, queue_name, priority)
         VALUES ($1, $2, $3, 'ENQUEUED', $4, $5)
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(id)
    .bind(name)
    .bind(input)
    .bind(queue)
    .bind(opts.priority)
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
) -> anyhow::Result<Vec<Claimed>> {
    let claimed = sqlx::query_as::<_, Claimed>(
        "WITH picked AS MATERIALIZED (
             SELECT id FROM workflows
             WHERE status = 'ENQUEUED' AND queue_name = $2
               AND (not_before IS NULL OR not_before <= now())
             ORDER BY priority, created_at
             LIMIT $3
             FOR UPDATE SKIP LOCKED
         )
         UPDATE workflows w
         SET status = 'RUNNING',
             executor_id = $1,
             epoch = w.epoch + 1,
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
