use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

use durablegres::{
    queue,
    registry::Registry,
    worker::{self, WorkerConfig},
};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::sync::oneshot;
use uuid::Uuid;

async fn setup() -> anyhow::Result<(PgPool, String)> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost/postgres".into());
    let pool = durablegres::connect(&url).await?;
    Ok((pool, format!("test-lease-{}", Uuid::new_v4())))
}

fn job(first: Duration, later: Duration) -> (Arc<Registry>, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let mut registry = Registry::new();
    registry.register("job", move |ctx, _: Value| {
        let calls = seen.clone();
        Box::pin(async move {
            ctx.step("work", || {
                let calls = calls.clone();
                async move {
                    let wait = if calls.fetch_add(1, SeqCst) == 0 {
                        first
                    } else {
                        later
                    };
                    tokio::time::sleep(wait).await;
                    Ok(())
                }
            })
            .await
        })
    });
    (Arc::new(registry), calls)
}

fn fast(queue: &str) -> WorkerConfig {
    let mut config = WorkerConfig::new(queue);
    config.lease = Duration::from_secs(1);
    config.heartbeat = Duration::from_millis(200);
    config.reap_every = Duration::from_millis(200);
    config
}

async fn wait_until(
    pool: &PgPool,
    id: Uuid,
    status: &str,
) -> anyhow::Result<(i64, Option<String>)> {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let (current, epoch, owner): (String, i64, Option<String>) =
                sqlx::query_as("SELECT status, epoch, executor_id FROM workflows WHERE id = $1")
                    .bind(id)
                    .fetch_one(pool)
                    .await?;
            if current == status {
                return anyhow::Ok((epoch, owner));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?
}

async fn started(calls: &AtomicUsize) -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(10), async {
        while calls.load(SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    Ok(())
}

async fn cleanup(pool: &PgPool, queue: &str) -> anyhow::Result<()> {
    sqlx::query(
        "DELETE FROM steps WHERE workflow_id IN (SELECT id FROM workflows WHERE queue_name = $1)",
    )
    .bind(queue)
    .execute(pool)
    .await?;
    sqlx::query("DELETE FROM workflows WHERE queue_name = $1")
        .bind(queue)
        .execute(pool)
        .await?;
    Ok(())
}

#[tokio::test]
async fn dead_worker_is_taken_over() -> anyhow::Result<()> {
    let (pool, name) = setup().await?;
    let (registry, calls) = job(Duration::from_secs(600), Duration::ZERO);
    let id = queue::enqueue(&pool, &name, "job", json!(null), Default::default()).await?;

    let dead = tokio::spawn(worker::run(
        pool.clone(),
        registry.clone(),
        fast(&name),
        std::future::pending(),
    ));
    started(&calls).await?;
    dead.abort();

    let alive = tokio::spawn(worker::run(
        pool.clone(),
        registry,
        fast(&name),
        std::future::pending(),
    ));
    let (epoch, _) = wait_until(&pool, id, "SUCCESS").await?;
    assert_eq!(epoch, 2);

    alive.abort();
    cleanup(&pool, &name).await
}

#[tokio::test]
async fn heartbeat_keeps_a_long_workflow() -> anyhow::Result<()> {
    let (pool, name) = setup().await?;
    let (registry, calls) = job(Duration::from_secs(3), Duration::from_secs(3));
    let id = queue::enqueue(&pool, &name, "job", json!(null), Default::default()).await?;

    let workers: Vec<_> = (0..2)
        .map(|_| {
            tokio::spawn(worker::run(
                pool.clone(),
                registry.clone(),
                fast(&name),
                std::future::pending(),
            ))
        })
        .collect();

    let (epoch, _) = wait_until(&pool, id, "SUCCESS").await?;
    assert_eq!(epoch, 1);
    assert_eq!(calls.load(SeqCst), 1);

    workers.iter().for_each(|w| w.abort());
    cleanup(&pool, &name).await
}

#[tokio::test]
async fn shutdown_lets_running_work_finish() -> anyhow::Result<()> {
    let (pool, name) = setup().await?;
    let (registry, calls) = job(Duration::from_millis(500), Duration::ZERO);
    let id = queue::enqueue(&pool, &name, "job", json!(null), Default::default()).await?;

    let (stop, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(worker::run(
        pool.clone(),
        registry,
        fast(&name),
        async move {
            stopped.await.ok();
        },
    ));
    started(&calls).await?;
    stop.send(()).ok();
    handle.await??;

    wait_until(&pool, id, "SUCCESS").await?;
    cleanup(&pool, &name).await
}

#[tokio::test]
async fn shutdown_releases_work_that_takes_too_long() -> anyhow::Result<()> {
    let (pool, name) = setup().await?;
    let (registry, calls) = job(Duration::from_secs(600), Duration::ZERO);
    let id = queue::enqueue(&pool, &name, "job", json!(null), Default::default()).await?;

    let mut config = fast(&name);
    config.shutdown_timeout = Duration::from_millis(200);
    let (stop, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(worker::run(pool.clone(), registry, config, async move {
        stopped.await.ok();
    }));
    started(&calls).await?;
    stop.send(()).ok();
    handle.await??;

    let (_, owner) = wait_until(&pool, id, "ENQUEUED").await?;
    assert_eq!(owner, None);
    cleanup(&pool, &name).await
}
