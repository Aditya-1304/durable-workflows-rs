use std::{sync::Arc, time::Duration};

use durablegres::{
    queue,
    registry::Registry,
    retry::StepOptions,
    worker::{self, WorkerConfig},
};
use metrics_exporter_prometheus::PrometheusBuilder;
use serde_json::{Value, json};
use uuid::Uuid;

#[tokio::test]
async fn a_worker_reports_metrics() -> anyhow::Result<()> {
    let metrics = PrometheusBuilder::new().install_recorder()?;
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost/postgres".into());
    let pool = durablegres::connect(&url).await?;
    let name = format!("test-metrics-{}", Uuid::new_v4());

    let mut registry = Registry::new();
    registry.register("good", |ctx, _: Value| {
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
            ctx.sleep(Duration::from_millis(10)).await?;
            ctx.set_event("done", &true).await
        })
    });
    registry.register("bad", |ctx, _: Value| {
        Box::pin(async move {
            ctx.step("broken", || async { Err::<(), _>(anyhow::anyhow!("no")) })
                .await
        })
    });

    let options = |id| queue::EnqueueOptions {
        id: Some(id),
        app_version: Some(name.clone()),
        ..Default::default()
    };
    let ids = [Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7()];
    queue::enqueue(&pool, &name, "good", json!(null), options(ids[0])).await?;
    queue::enqueue(&pool, &name, "bad", json!(null), options(ids[1])).await?;
    queue::enqueue(&pool, &name, "good", json!(null), options(ids[2])).await?;
    sqlx::query("UPDATE workflows SET not_before = now() + interval '1 hour' WHERE id = $1")
        .bind(ids[2])
        .execute(&pool)
        .await?;

    let mut config = WorkerConfig::new(&name);
    config.app_version = name.clone();
    config.metrics_every = Duration::from_millis(50);
    let done = async {
        loop {
            let open: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM workflows
                 WHERE queue_name = $1 AND status IN ('ENQUEUED', 'RUNNING')",
            )
            .bind(&name)
            .fetch_one(&pool)
            .await
            .unwrap();
            if open == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let run = worker::run(pool.clone(), Arc::new(registry), config, done);
    tokio::time::timeout(Duration::from_secs(20), run).await??;

    let text = metrics.render();
    let depth =
        |state| format!("queue_depth{{queue=\"{name}\",app_version=\"{name}\",state=\"{state}\"}}");
    for line in [
        "workflows_started_total{workflow=\"good\"} 1".to_string(),
        "workflows_started_total{workflow=\"bad\"} 1".to_string(),
        "workflows_finished_total{workflow=\"good\",status=\"SUCCESS\"} 1".to_string(),
        "workflows_finished_total{workflow=\"bad\",status=\"ERROR\"} 1".to_string(),
        "steps_total{kind=\"step\",result=\"ok\"} 1".to_string(),
        "steps_total{kind=\"step\",result=\"error\"} 1".to_string(),
        "steps_total{kind=\"sleep\",result=\"ok\"} 1".to_string(),
        "steps_total{kind=\"event\",result=\"ok\"} 1".to_string(),
        "step_retries_total 1".to_string(),
        "step_save_seconds_count 3".to_string(),
        format!("queue_wait_seconds_count{{queue=\"{name}\"}} 2"),
        format!("slots{{queue=\"{name}\"}} 10"),
        format!("slots_busy{{queue=\"{name}\"}} 0"),
        format!("{} 0", depth("ready")),
        format!("{} 1", depth("waiting")),
    ] {
        let line = format!("durablegres_{line}");
        assert!(text.lines().any(|l| l == line), "missing {line} in\n{text}");
    }
    queue::cancel(&pool, ids[2]).await?;
    Ok(())
}
