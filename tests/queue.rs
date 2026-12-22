use durable::queue::{EnqueueOptions, enqueue};
use serde_json::json;
use uuid::Uuid;

#[tokio::test]
async fn enqueue_twice_with_same_id_creates_one_row() -> anyhow::Result<()> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost/postgres".into());
    let pool = durable::connect(&url).await?;

    let id = Uuid::new_v4();
    let opts = EnqueueOptions {
        id: Some(id),
        ..Default::default()
    };

    enqueue(&pool, "test", "order", json!({"n": 1}), opts.clone()).await?;
    enqueue(&pool, "test", "order", json!({"n": 1}), opts).await?;

    let (count,): (i64,) = sqlx::query_as("SELECT count(*) FROM workflows WHERE id = $1")
        .bind(id)
        .fetch_one(&pool)
        .await?;
    assert_eq!(count, 1);

    sqlx::query("DELETE FROM workflows WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;
    Ok(())
}
