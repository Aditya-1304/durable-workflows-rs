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
use sqlx::{AssertSqlSafe, PgPool};
use tokio::{sync::Semaphore, task::JoinHandle};
use uuid::Uuid;

const WORKFLOWS: usize = 40;

struct Setup {
    admin: PgPool,
    observer: PgPool,
    database: String,
    gate: Arc<Semaphore>,
    calls: Arc<AtomicUsize>,
    worker: JoinHandle<anyhow::Result<()>>,
}

impl Setup {
    async fn new(output: fn(&Value) -> Value) -> anyhow::Result<Self> {
        let base = std::env::var("DATABASE_URL")
            .unwrap_or_else(|_| "postgres://postgres:pg@localhost/postgres".into());
        let admin = PgPool::connect(&base).await?;
        let database = format!("batching_{}", Uuid::new_v4().simple());
        sqlx::query(AssertSqlSafe(format!("CREATE DATABASE {database}")))
            .execute(&admin)
            .await?;
        let url = format!("{}/{database}", base.rsplit_once('/').unwrap().0);
        let pool = durablegres::connect(&format!("{url}?application_name=worker")).await?;
        let observer = PgPool::connect(&url).await?;

        let gate = Arc::new(Semaphore::new(0));
        let calls = Arc::new(AtomicUsize::new(0));
        let (held, seen) = (gate.clone(), calls.clone());
        let mut registry = Registry::new();
        registry.register("job", move |ctx, input: Value| {
            let (gate, calls) = (held.clone(), seen.clone());
            Box::pin(async move {
                ctx.step("work", || async {
                    gate.acquire().await?.forget();
                    calls.fetch_add(1, SeqCst);
                    Ok(output(&input))
                })
                .await?;
                Ok(())
            })
        });
        for n in 0..WORKFLOWS {
            queue::enqueue(&observer, "batching", "job", json!(n), Default::default()).await?;
        }
        let mut config = WorkerConfig::new("batching");
        config.concurrency = WORKFLOWS;
        let worker = tokio::spawn(worker::run(
            pool,
            Arc::new(registry),
            config,
            std::future::pending(),
        ));
        let setup = Self {
            admin,
            observer,
            database,
            gate,
            calls,
            worker,
        };
        setup.wait_for("RUNNING", WORKFLOWS).await?;
        Ok(setup)
    }

    async fn count(&self, status: &str) -> anyhow::Result<usize> {
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM workflows WHERE status = $1")
            .bind(status)
            .fetch_one(&self.observer)
            .await?;
        Ok(count as usize)
    }

    async fn wait_for(&self, status: &str, wanted: usize) -> anyhow::Result<()> {
        let mut found = 0;
        for _ in 0..200 {
            found = self.count(status).await?;
            if found == wanted {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let calls = self.calls.load(SeqCst);
        anyhow::bail!("expected {wanted} {status}, found {found} after {calls} step runs")
    }

    async fn finish(self) -> anyhow::Result<usize> {
        self.worker.abort();
        let _ = self.worker.await;
        self.observer.close().await;
        sqlx::query(AssertSqlSafe(format!(
            "DROP DATABASE {} WITH (FORCE)",
            self.database
        )))
        .execute(&self.admin)
        .await?;
        Ok(self.calls.load(SeqCst))
    }
}

#[tokio::test]
async fn an_unsavable_result_fails_only_its_own_workflow() -> anyhow::Result<()> {
    let setup = Setup::new(|input| match input.as_u64() {
        Some(7) => json!("bad\0text"),
        _ => json!("fine"),
    })
    .await?;
    setup.gate.add_permits(10 * WORKFLOWS);
    setup.wait_for("SUCCESS", WORKFLOWS - 1).await?;
    setup.wait_for("ERROR", 1).await?;
    assert_eq!(setup.finish().await?, WORKFLOWS);
    Ok(())
}

#[tokio::test]
async fn dropped_connections_do_not_run_steps_again() -> anyhow::Result<()> {
    let setup = Setup::new(|_| json!("fine")).await?;
    let mut block = setup.observer.begin().await?;
    sqlx::query("LOCK TABLE steps IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *block)
        .await?;
    setup.gate.add_permits(10 * WORKFLOWS);
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        sqlx::query(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
             WHERE datname = current_database() AND application_name = 'worker'",
        )
        .execute(&setup.observer)
        .await?;
    }
    block.rollback().await?;
    setup.wait_for("SUCCESS", WORKFLOWS).await?;
    assert_eq!(setup.finish().await?, WORKFLOWS);
    Ok(())
}
