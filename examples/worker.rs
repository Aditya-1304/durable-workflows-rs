use std::{net::SocketAddr, sync::Arc, time::Duration};

use metrics_exporter_prometheus::PrometheusBuilder;
use tokio::signal::unix::{SignalKind, signal};

use durablegres::{
    ctx::WorkflowCtx,
    queue,
    registry::Registry,
    worker::{self, WorkerConfig},
};

async fn three_steps(ctx: &mut WorkflowCtx, n: u32) -> anyhow::Result<u32> {
    for name in ["one", "two", "three"] {
        ctx.step(name, || async {
            let ms = std::env::var("STEP_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or_else(|| rand::random_range(50..=500));
            tokio::time::sleep(Duration::from_millis(ms)).await;
            Ok(())
        })
        .await?;
    }
    Ok(n)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost:5432/postgres".to_string());
    let pool = durablegres::connect(&url).await?;

    let mut registry = Registry::new();
    registry.register("three_steps", |ctx, n: u32| Box::pin(three_steps(ctx, n)));

    match std::env::args().nth(1).as_deref() {
        Some("enqueue") => {
            let count: u32 = std::env::args().nth(2).unwrap_or("10".into()).parse()?;
            for n in 0..count {
                queue::enqueue(&pool, "demo", "three_steps", n.into(), Default::default()).await?;
            }
            println!("enqueued {count} workflows");
        }
        Some("work") => {
            if let Ok(address) = std::env::var("METRICS_ADDR") {
                PrometheusBuilder::new()
                    .with_http_listener(address.parse::<SocketAddr>()?)
                    .set_buckets(&[0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 30.0])?
                    .install()?;
            }
            let config = WorkerConfig::new("demo");
            println!("worker {} polling", config.executor_id);
            let mut terminate = signal(SignalKind::terminate())?;
            let shutdown = async move {
                tokio::select! {
                    _ = terminate.recv() => {}
                    _ = tokio::signal::ctrl_c() => {}
                }
            };
            worker::run(pool, Arc::new(registry), config, shutdown).await?;
        }
        _ => eprintln!("usage: worker <enqueue [count]|work>"),
    }
    Ok(())
}
