use serde::de::DeserializeOwned;
use serde_json::Value;
use sqlx::{PgConnection, PgPool};
use std::time::Duration;
use tokio::time::Instant;
use uuid::Uuid;

pub async fn send(
    pool: &PgPool,
    workflow_id: Uuid,
    topic: &str,
    payload: Value,
    message_id: &str,
) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;
    let inserted = deliver(&mut tx, workflow_id, topic, payload, message_id).await?;
    tx.commit().await?;
    Ok(inserted)
}

pub(crate) async fn deliver(
    conn: &mut PgConnection,
    workflow_id: Uuid,
    topic: &str,
    payload: Value,
    message_id: &str,
) -> anyhow::Result<bool> {
    let found: Option<Uuid> =
        sqlx::query_scalar("SELECT id FROM workflows WHERE id = $1 FOR UPDATE")
            .bind(workflow_id)
            .fetch_optional(&mut *conn)
            .await?;
    anyhow::ensure!(found.is_some(), "no workflow with id {workflow_id}");

    let inserted = sqlx::query(
        "INSERT INTO notifications (workflow_id, topic, message_id, payload)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (message_id) DO NOTHING",
    )
    .bind(workflow_id)
    .bind(topic)
    .bind(message_id)
    .bind(payload)
    .execute(&mut *conn)
    .await?
    .rows_affected()
        == 1;

    if inserted {
        sqlx::query(
            "UPDATE workflows SET not_before = now(), updated_at = now()
             WHERE id = $1 AND status = 'ENQUEUED' AND wait_reason = 'recv:' || $2",
        )
        .bind(workflow_id)
        .bind(topic)
        .execute(&mut *conn)
        .await?;
    }

    Ok(inserted)
}

pub async fn get_event<T: DeserializeOwned>(
    pool: &PgPool,
    workflow_id: Uuid,
    key: &str,
    timeout: Duration,
) -> anyhow::Result<Option<T>> {
    let deadline = Instant::now() + timeout;
    loop {
        let value: Option<Value> = sqlx::query_scalar(
            "SELECT value FROM workflow_events WHERE workflow_id = $1 AND key = $2",
        )
        .bind(workflow_id)
        .bind(key)
        .fetch_optional(pool)
        .await?;

        if let Some(value) = value {
            return Ok(Some(serde_json::from_value(value)?));
        }
        if Instant::now() >= deadline {
            return Ok(None);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}
