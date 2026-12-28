use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

use durable::{
    queue,
    registry::Registry,
    worker::{self, WorkerConfig},
};
use serde_json::{Value, json};
use uuid::Uuid;

static RUNNING: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

#[tokio::test]
async fn two_workers_drain_a_queue() -> anyhow::Result<()> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost/postgres".into());
    let pool = durable::connect(&url).await?;
    let name = format!("test-worker-{}", Uuid::new_v4());

    let mut registry = Registry::new();
    registry.register("job", |ctx, _: Value| {
        Box::pin(async move {
            PEAK.fetch_max(RUNNING.fetch_add(1, SeqCst) + 1, SeqCst);
            for step in ["one", "two", "three"] {
                ctx.step(step, || async {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    Ok(())
                })
                .await?;
            }
            RUNNING.fetch_sub(1, SeqCst);
            Ok(())
        })
    });
    let registry = Arc::new(registry);

    for _ in 0..30 {
        queue::enqueue(&pool, &name, "job", json!(null), Default::default()).await?;
    }
    // Nobody registered this one: it must go back to the queue, not get stuck.
    let unknown = queue::enqueue(&pool, &name, "missing", json!(null), Default::default()).await?;

    let workers: Vec<_> = (0..2)
        .map(|_| {
            let mut config = WorkerConfig::new(name.clone());
            config.concurrency = 4;
            tokio::spawn(worker::run(
                pool.clone(),
                registry.clone(),
                config,
                std::future::pending(),
            ))
        })
        .collect();

    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let (done, released): (i64, i64) = sqlx::query_as(
                "SELECT count(*) FILTER (WHERE status = 'SUCCESS'),
                        count(*) FILTER (WHERE id = $2 AND status = 'ENQUEUED' AND epoch > 0)
                 FROM workflows WHERE queue_name = $1",
            )
            .bind(&name)
            .bind(unknown)
            .fetch_one(&pool)
            .await?;
            if done == 30 && released == 1 {
                return anyhow::Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await??;
    workers.iter().for_each(|w| w.abort());

    let steps: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM steps s JOIN workflows w ON w.id = s.workflow_id
         WHERE w.queue_name = $1",
    )
    .bind(&name)
    .fetch_one(&pool)
    .await?;
    assert_eq!(steps, 90);
    assert!(PEAK.load(SeqCst) <= 8, "concurrency limit exceeded");

    sqlx::query(
        "DELETE FROM steps WHERE workflow_id IN (SELECT id FROM workflows WHERE queue_name = $1)",
    )
    .bind(&name)
    .execute(&pool)
    .await?;
    sqlx::query("DELETE FROM workflows WHERE queue_name = $1")
        .bind(&name)
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
async fn idle_worker_is_woken_without_polling() -> anyhow::Result<()> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost/postgres".into());
    let pool = durable::connect(&url).await?;
    let name = Uuid::new_v4().to_string();

    let mut registry = Registry::new();
    registry.register("quick", |_, _: serde_json::Value| {
        Box::pin(async { Ok(()) })
    });
    let mut config = WorkerConfig::new(&name);
    config.poll_min = Duration::from_secs(60);
    config.poll_max = Duration::from_secs(60);
    let worker = tokio::spawn(worker::run(
        pool.clone(),
        Arc::new(registry),
        config,
        std::future::pending(),
    ));
    tokio::time::sleep(Duration::from_secs(1)).await;

    for _ in 0..2 {
        let id = queue::enqueue(&pool, &name, "quick", json!(null), Default::default()).await?;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let status: String =
                    sqlx::query_scalar("SELECT status FROM workflows WHERE id = $1")
                        .bind(id)
                        .fetch_one(&pool)
                        .await?;
                if status == "SUCCESS" {
                    return anyhow::Ok(());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await??;
    }
    worker.abort();
    Ok(())
}
