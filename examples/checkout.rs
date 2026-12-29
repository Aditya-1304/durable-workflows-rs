use std::sync::Arc;

use tokio::signal::unix::{SignalKind, signal};

use durablegres::{
    queue::{self, EnqueueOptions},
    version,
    worker::{self, WorkerConfig},
};

#[path = "shared/checkout.rs"]
mod workflow;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost:5432/postgres".to_string());
    let pool = durablegres::connect(&url).await?;
    let app_version = std::env::var("APP_VERSION").unwrap_or_else(|_| version::DEFAULT.to_string());

    match std::env::args().nth(1).as_deref() {
        Some("enqueue") => {
            let count: u32 = std::env::args().nth(2).unwrap_or("1".into()).parse()?;
            for n in 0..count {
                let opts = EnqueueOptions {
                    app_version: Some(app_version.clone()),
                    ..Default::default()
                };
                queue::enqueue(&pool, "checkout", "checkout", n.into(), opts).await?;
            }
        }
        Some("work") => {
            let registry = workflow::registry(std::env::var("DEPLOY").as_deref() != Ok("v1"));
            let mut config = WorkerConfig::new("checkout");
            config.app_version = app_version;
            let mut terminate = signal(SignalKind::terminate())?;
            let shutdown = async move {
                terminate.recv().await;
            };
            worker::run(pool, Arc::new(registry), config, shutdown).await?;
        }
        _ => eprintln!("usage: checkout <enqueue [count]|work>"),
    }
    Ok(())
}
