use serde::de::DeserializeOwned;
use serde_json::Value;
use sqlx::{PgConnection, PgPool};
use std::time::Duration;
use tokio::time::Instant;
use uuid::Uuid;

use crate::notify;

pub(crate) struct Delivery {
    pub inserted: bool,
    pub woken_queue: Option<String>,
}

pub async fn send(
    pool: &PgPool,
    workflow_id: Uuid,
    topic: &str,
    payload: Value,
    message_id: &str,
) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;
    let delivery = deliver(&mut tx, workflow_id, topic, payload, message_id).await?;
    tx.commit().await?;
    if let Some(queue) = delivery.woken_queue {
        notify::wake(pool, queue).await;
    }
    Ok(delivery.inserted)
}

pub(crate) async fn deliver(
    conn: &mut PgConnection,
    workflow_id: Uuid,
    topic: &str,
    payload: Value,
    message_id: &str,
) -> anyhow::Result<Delivery> {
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

    let woken_queue = if inserted {
        sqlx::query_scalar(
            "UPDATE workflows SET not_before = now(), updated_at = now()
             WHERE id = $1 AND status = 'ENQUEUED' AND wait_reason = 'recv:' || $2
             RETURNING queue_name",
        )
        .bind(workflow_id)
        .bind(topic)
        .fetch_optional(&mut *conn)
        .await?
    } else {
        None
    };

    Ok(Delivery {
        inserted,
        woken_queue,
    })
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
