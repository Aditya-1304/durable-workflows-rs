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
