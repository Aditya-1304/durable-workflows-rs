use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

use durablegres::{
    executor, queue,
    registry::Registry,
    worker::{self, WorkerConfig},
};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::task::JoinHandle;
use uuid::Uuid;

async fn setup() -> anyhow::Result<(PgPool, String)> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost/postgres".into());
    let pool = durablegres::connect(&url).await?;
    Ok((pool, format!("test-recovery-{}", Uuid::new_v4())))
}

fn config(queue: &str, max_recoveries: u32) -> WorkerConfig {
    let mut config = WorkerConfig::new(queue);
    config.app_version = queue.to_string();
    config.lease = Duration::from_millis(500);
    config.heartbeat = Duration::from_millis(100);
    config.reap_every = Duration::from_millis(100);
    config.max_recoveries = max_recoveries;
    config
}

fn spawn(
    pool: &PgPool,
    queue: &str,
    registry: Registry,
    max_recoveries: u32,
) -> JoinHandle<anyhow::Result<()>> {
    spawn_with(pool, registry, config(queue, max_recoveries))
}

fn spawn_with(
    pool: &PgPool,
    registry: Registry,
    config: WorkerConfig,
) -> JoinHandle<anyhow::Result<()>> {
    tokio::spawn(worker::run(
        pool.clone(),
        Arc::new(registry),
        config,
        std::future::pending(),
    ))
}

async fn enqueue(pool: &PgPool, queue: &str, name: &str) -> anyhow::Result<Uuid> {
    let opts = queue::EnqueueOptions {
        app_version: Some(queue.to_string()),
        ..Default::default()
    };
    queue::enqueue(pool, queue, name, json!(null), opts).await
}

async fn wait_until(
    pool: &PgPool,
    id: Uuid,
    status: &str,
) -> anyhow::Result<(i64, Option<String>)> {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let (current, epoch, error): (String, i64, Option<String>) =
                sqlx::query_as("SELECT status, epoch, error FROM workflows WHERE id = $1")
                    .bind(id)
                    .fetch_one(pool)
                    .await?;
            if current == status {
                return anyhow::Ok((epoch, error));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?
}

#[tokio::test]
async fn a_crash_loop_is_stopped_and_can_be_resumed() -> anyhow::Result<()> {
    let (pool, name) = setup().await?;
    let broken = Arc::new(AtomicBool::new(true));
    let first_step = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let (fault, runs) = (broken.clone(), first_step.clone());
    registry.register("poison", move |ctx, _: Value| {
        let (broken, runs) = (fault.clone(), runs.clone());
        Box::pin(async move {
            ctx.step("before", || async {
                runs.fetch_add(1, SeqCst);
                Ok(())
            })
            .await?;
            assert!(!broken.load(SeqCst), "poison");
            Ok(())
        })
    });
    let id = enqueue(&pool, &name, "poison").await?;
    let worker = spawn(&pool, &name, registry, 2);

    let (epoch, error) = wait_until(&pool, id, "CRASHED").await?;
    assert_eq!(epoch, 3);
    assert!(error.unwrap().contains("3 time(s)"));

    assert!(queue::resume(&pool, id).await?);
    assert!(!queue::resume(&pool, id).await?);
    let (epoch, _) = wait_until(&pool, id, "CRASHED").await?;
    assert_eq!(epoch, 6);

    broken.store(false, SeqCst);
    assert!(queue::resume(&pool, id).await?);
    let (epoch, error) = wait_until(&pool, id, "SUCCESS").await?;
    assert_eq!((epoch, error), (7, None));
    assert_eq!(first_step.load(SeqCst), 1);
    worker.abort();
    Ok(())
}

#[tokio::test]
async fn progress_between_crashes_resets_the_count() -> anyhow::Result<()> {
    let (pool, name) = setup().await?;
    let mut registry = Registry::new();
    registry.register("slow", |ctx, _: Value| {
        Box::pin(async move {
            for _ in 0..4 {
                let mut fresh = false;
                ctx.step("work", || {
                    fresh = true;
                    async { Ok(()) }
                })
                .await?;
                assert!(!fresh, "crash after every new step");
            }
            Ok(())
        })
    });
    let id = enqueue(&pool, &name, "slow").await?;
    let worker = spawn(&pool, &name, registry, 1);

    let (epoch, _) = wait_until(&pool, id, "SUCCESS").await?;
    assert_eq!(epoch, 5);
    worker.abort();
    Ok(())
}

#[tokio::test]
async fn a_parent_sees_its_crashed_child_as_failed() -> anyhow::Result<()> {
    let (pool, name) = setup().await?;
    let mut registry = Registry::new();
    registry.register("parent", |ctx, _: Value| {
        Box::pin(async move {
            let child = ctx.start_child("child", &()).await?;
            child.result::<()>(ctx).await
        })
    });
    registry.register("child", |ctx, _: Value| {
        Box::pin(async move {
            ctx.step("before", || async { Ok(()) }).await?;
            if true {
                panic!("poison");
            }
            Ok(())
        })
    });
    let id = enqueue(&pool, &name, "parent").await?;
    let worker = spawn(&pool, &name, registry, 0);

    let (_, error) = wait_until(&pool, id, "ERROR").await?;
    assert!(error.unwrap().contains("crashed 1 time(s)"));
    worker.abort();
    Ok(())
}

fn always_panics() -> Registry {
    let mut registry = Registry::new();
    registry.register("poison", |_, _: Value| {
        Box::pin(async {
            if true {
                panic!("poison");
            }
            Ok(())
        })
    });
    registry
}

#[tokio::test]
async fn another_queues_worker_applies_the_workflows_own_limit() -> anyhow::Result<()> {
    let (pool, name) = setup().await?;
    let mut strict = config(&name, 0);
    strict.lease = Duration::from_secs(600);
    strict.reap_every = Duration::from_secs(600);
    let mut lenient = config(&name, 100);
    lenient.queue = format!("{name}-other");

    let owner = spawn_with(&pool, always_panics(), strict);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let id = enqueue(&pool, &name, "poison").await?;
    let reaper = spawn_with(&pool, Registry::new(), lenient);

    let (epoch, _) = wait_until(&pool, id, "CRASHED").await?;
    assert_eq!(epoch, 1);
    owner.abort();
    reaper.abort();
    Ok(())
}

#[tokio::test]
async fn recover_stops_a_workflow_that_keeps_crashing() -> anyhow::Result<()> {
    let (admin, _) = setup().await?;
    let database = format!("recover_{}", Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {database}")))
        .execute(&admin)
        .await?;
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost/postgres".into());
    let (server, _) = url.rsplit_once('/').unwrap();
    let pool = durablegres::connect(&format!("{server}/{database}")).await?;

    let start = pool.clone();
    let run = tokio::spawn(async move {
        executor::start_workflow(&start, &always_panics(), "poison", json!(null)).await
    });
    assert!(run.await.unwrap_err().is_panic());
    sqlx::query("UPDATE workflows SET max_recoveries = 2")
        .execute(&pool)
        .await?;
    let recover = || {
        let pool = pool.clone();
        tokio::spawn(async move { executor::recover(&pool, &always_panics()).await })
    };
    for _ in 0..2 {
        assert!(recover().await.unwrap_err().is_panic());
    }
    recover().await??;
    let id: Uuid = sqlx::query_scalar("SELECT id FROM workflows WHERE status = 'CRASHED'")
        .fetch_one(&pool)
        .await?;

    assert!(queue::resume(&pool, id).await?);
    assert!(recover().await.unwrap_err().is_panic());

    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {database} WITH (FORCE)"
    )))
    .execute(&admin)
    .await?;
    Ok(())
}
