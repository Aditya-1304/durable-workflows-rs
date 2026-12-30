use std::{collections::HashSet, time::Duration};

use durablegres::queue::{EnqueueOptions, claim, enqueue};
use durablegres::version;
use durablegres::worker::WorkerConfig;
use serde_json::json;
use uuid::Uuid;

#[tokio::test]
async fn enqueue_twice_with_same_id_creates_one_row() -> anyhow::Result<()> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost/postgres".into());
    let pool = durablegres::connect(&url).await?;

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

#[tokio::test]
async fn default_app_version_is_the_same_in_every_release() -> anyhow::Result<()> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost/postgres".into());
    let pool = durablegres::connect(&url).await?;
    let queue = format!("test-version-{}", Uuid::new_v4());

    let id = enqueue(&pool, &queue, "order", json!({}), Default::default()).await?;
    let saved: String = sqlx::query_scalar("SELECT app_version FROM workflows WHERE id = $1")
        .bind(id)
        .fetch_one(&pool)
        .await?;
    sqlx::query("DELETE FROM workflows WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;

    assert_eq!(saved, "default");
    assert_eq!(WorkerConfig::new(&queue).app_version, "default");
    Ok(())
}

#[tokio::test]
async fn concurrent_claims_never_overlap() -> anyhow::Result<()> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost/postgres".into());
    let pool = durablegres::connect(&url).await?;
    let queue = format!("test-claim-{}", Uuid::new_v4());

    for _ in 0..20 {
        enqueue(&pool, &queue, "order", json!({}), Default::default()).await?;
    }

    let lease = Duration::from_secs(30);
    let (a, b, c, d) = tokio::try_join!(
        claim(&pool, "a", &queue, 5, lease, version::DEFAULT),
        claim(&pool, "b", &queue, 5, lease, version::DEFAULT),
        claim(&pool, "c", &queue, 5, lease, version::DEFAULT),
        claim(&pool, "d", &queue, 5, lease, version::DEFAULT),
    )?;

    let all: Vec<Uuid> = [a, b, c, d].into_iter().flatten().map(|w| w.id).collect();
    let unique: HashSet<Uuid> = all.iter().copied().collect();
    assert_eq!(all.len(), 20);
    assert_eq!(unique.len(), 20);

    sqlx::query("DELETE FROM workflows WHERE queue_name = $1")
        .bind(&queue)
        .execute(&pool)
        .await?;
    Ok(())
}
