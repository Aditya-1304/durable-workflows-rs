use std::{
    io::Write,
    sync::{Arc, Mutex},
    time::Duration,
};

use durablegres::{
    queue,
    registry::Registry,
    retry::StepOptions,
    worker::{self, WorkerConfig},
};
use serde_json::{Value, json};
use tracing_subscriber::fmt::format::FmtSpan;
use uuid::Uuid;

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn steps_are_traced_inside_their_workflow() -> anyhow::Result<()> {
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_span_events(FmtSpan::CLOSE)
        .with_writer(move || writer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost/postgres".into());
    let pool = durablegres::connect(&url).await?;
    let queue = format!("test-tracing-{}", Uuid::new_v4());

    let mut registry = Registry::new();
    registry.register("traced", |ctx, _: Value| {
        Box::pin(async move {
            let mut calls = 0;
            ctx.step_with_options("flaky", StepOptions::retries(3), || {
                calls += 1;
                let ok = calls == 2;
                async move {
                    anyhow::ensure!(ok, "first call fails");
                    Ok(())
                }
            })
            .await?;
            ctx.set_event("done", &true).await
        })
    });

    let id = queue::enqueue(&pool, &queue, "traced", json!(null), Default::default()).await?;
    let mut config = WorkerConfig::new(&queue);
    config.app_version = queue.clone();
    sqlx::query("UPDATE workflows SET app_version = $2 WHERE id = $1")
        .bind(id)
        .bind(&queue)
        .execute(&pool)
        .await?;
    let done = async {
        loop {
            let status: String = sqlx::query_scalar("SELECT status FROM workflows WHERE id = $1")
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap();
            if status == "SUCCESS" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let run = worker::run(pool.clone(), Arc::new(registry), config, done);
    tokio::time::timeout(Duration::from_secs(20), run).await??;

    let log = String::from_utf8(log.0.lock().unwrap().clone())?;
    let workflow =
        format!("workflow{{workflow_id={id} name=\"traced\" epoch=1 app_version=\"{queue}\"}}");
    let closed = |span: &str| {
        log.lines()
            .any(|line| line.contains(span) && line.contains("close"))
    };
    assert!(closed(&format!("{workflow}: ")), "{log}");
    let step = format!("{workflow}:step{{step_id=0 name=\"flaky\" kind=\"step\" attempt=1");
    assert!(closed(&step) && log.contains("attempt=2"), "{log}");
    let event = "step{step_id=1 name=\"durable::set_event:done\" kind=\"event\"}";
    assert!(closed(&format!("{workflow}:{event}")), "{log}");
    Ok(())
}
