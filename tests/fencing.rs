use std::time::Duration;

use durablegres::{ctx::WorkflowCtx, error::Error, executor, queue, registry::Registry, version};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

fn is_fenced(e: &anyhow::Error) -> bool {
    matches!(e.downcast_ref::<Error>(), Some(Error::Fenced { .. }))
}

async fn count(pool: &PgPool, sql: &'static str, id: Uuid) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar(sql).bind(id).fetch_one(pool).await?)
}

#[tokio::test]
async fn zombie_cannot_write() -> anyhow::Result<()> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost/postgres".into());
    let pool = durablegres::connect(&url).await?;
    sqlx::query("CREATE TABLE IF NOT EXISTS fence_probe (workflow_id UUID NOT NULL)")
        .execute(&pool)
        .await?;

    let name = format!("test-fence-{}", Uuid::new_v4());
    let id = queue::enqueue(&pool, &name, "noop", json!(null), Default::default()).await?;
    let lease = Duration::from_secs(30);
    let a = queue::claim(&pool, "a", &name, 1, lease, version::DEFAULT)
        .await?
        .remove(0);
    sqlx::query("UPDATE workflows SET status = 'ENQUEUED', executor_id = NULL WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;
    let b = queue::claim(&pool, "b", &name, 1, lease, version::DEFAULT)
        .await?
        .remove(0);
    assert_eq!((a.epoch, b.epoch), (1, 2));

    let mut zombie = WorkflowCtx::new(pool.clone(), id, a.epoch);
    let err = zombie.step("s", || async { Ok(1) }).await.unwrap_err();
    assert!(is_fenced(&err), "{err}");

    let mut zombie = WorkflowCtx::new(pool.clone(), id, a.epoch);
    let err = zombie
        .tx_step("t", move |conn| {
            Box::pin(async move {
                sqlx::query("INSERT INTO fence_probe VALUES ($1)")
                    .bind(id)
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap_err();
    assert!(is_fenced(&err), "{err}");

    // The zombie cannot finish the workflow either.
    let mut registry = Registry::new();
    registry.register("noop", |_ctx, _input: serde_json::Value| {
        Box::pin(async { Ok(()) })
    });
    executor::run_workflow(&pool, &registry, id, "noop", json!(null), a.epoch).await?;

    let steps = "SELECT count(*) FROM steps WHERE workflow_id = $1";
    let probes = "SELECT count(*) FROM fence_probe WHERE workflow_id = $1";
    let running = "SELECT count(*) FROM workflows WHERE id = $1 AND status = 'RUNNING'";
    assert_eq!(count(&pool, steps, id).await?, 0);
    assert_eq!(count(&pool, probes, id).await?, 0);
    assert_eq!(count(&pool, running, id).await?, 1);

    // The real owner can write and finish.
    let mut owner = WorkflowCtx::new(pool.clone(), id, b.epoch);
    owner.step("s", || async { Ok(1) }).await?;
    executor::run_workflow(&pool, &registry, id, "noop", json!(null), b.epoch).await?;
    assert_eq!(count(&pool, steps, id).await?, 1);
    assert_eq!(count(&pool, running, id).await?, 0);

    sqlx::query("DELETE FROM steps WHERE workflow_id = $1")
        .bind(id)
        .execute(&pool)
        .await?;
    sqlx::query("DELETE FROM workflows WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;
    Ok(())
}
