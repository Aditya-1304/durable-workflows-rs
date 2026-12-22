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
use sqlx::PgPool;
use tokio::{sync::oneshot, task::JoinHandle};
use uuid::Uuid;

static BEFORE: AtomicUsize = AtomicUsize::new(0);
static AFTER: AtomicUsize = AtomicUsize::new(0);

fn start_worker(
    pool: &PgPool,
    registry: &Arc<Registry>,
    queue: &str,
) -> (oneshot::Sender<()>, JoinHandle<anyhow::Result<()>>) {
    let (stop, stopped) = oneshot::channel();
    let handle = tokio::spawn(worker::run(
        pool.clone(),
        registry.clone(),
        WorkerConfig::new(queue),
        async move {
            let _ = stopped.await;
        },
    ));
    (stop, handle)
}

async fn wait_for(
    pool: &PgPool,
    id: Uuid,
    status: &str,
    reason: Option<&str>,
) -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let found: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM workflows
                 WHERE id = $1 AND status = $2 AND wait_reason IS NOT DISTINCT FROM $3",
            )
            .bind(id)
            .bind(status)
            .bind(reason)
            .fetch_one(pool)
            .await?;
            if found == 1 {
                return anyhow::Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?
}

async fn wake_at(pool: &PgPool, id: Uuid) -> anyhow::Result<Value> {
    Ok(
        sqlx::query_scalar("SELECT output FROM steps WHERE workflow_id = $1 AND kind = 'sleep'")
            .bind(id)
            .fetch_one(pool)
            .await?,
    )
}

#[tokio::test]
async fn sleep_survives_a_worker_restart() -> anyhow::Result<()> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost/postgres".into());
    let pool = durable::connect(&url).await?;
    let name = format!("test-sleep-{}", Uuid::new_v4());

    let mut registry = Registry::new();
    registry.register("nap", |ctx, _: Value| {
        Box::pin(async move {
            ctx.step("before", || async {
                BEFORE.fetch_add(1, SeqCst);
                Ok(())
            })
            .await?;
            ctx.sleep(Duration::from_secs(8)).await?;
            ctx.step("after", || async {
                AFTER.fetch_add(1, SeqCst);
                Ok(())
            })
            .await?;
            Ok(())
        })
    });
    let registry = Arc::new(registry);

    let id = queue::enqueue(&pool, &name, "nap", json!(null), Default::default()).await?;

    let (stop, worker) = start_worker(&pool, &registry, &name);
    wait_for(&pool, id, "ENQUEUED", Some("sleep")).await?;
    stop.send(()).unwrap();
    worker.await??;

    let (owned, scheduled): (bool, bool) = sqlx::query_as(
        "SELECT executor_id IS NOT NULL, not_before > now() FROM workflows WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await?;
    assert!(!owned);
    assert!(scheduled);
    assert_eq!(AFTER.load(SeqCst), 0);
    let first_wake_at = wake_at(&pool, id).await?;

    let (stop, worker) = start_worker(&pool, &registry, &name);
    wait_for(&pool, id, "SUCCESS", None).await?;
    stop.send(()).unwrap();
    worker.await??;

    assert_eq!(BEFORE.load(SeqCst), 1);
    assert_eq!(AFTER.load(SeqCst), 1);
    assert_eq!(wake_at(&pool, id).await?, first_wake_at);

    let (on_time, epoch): (bool, i64) = sqlx::query_as(
        "SELECT s.completed_at >= (t.output #>> '{}')::timestamptz, w.epoch
         FROM workflows w
         JOIN steps s ON s.workflow_id = w.id AND s.name = 'after'
         JOIN steps t ON t.workflow_id = w.id AND t.kind = 'sleep'
         WHERE w.id = $1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await?;
    assert!(on_time);
    assert_eq!(epoch, 2);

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
