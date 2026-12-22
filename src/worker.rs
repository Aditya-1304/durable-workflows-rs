use std::{sync::Arc, time::Duration};

use sqlx::PgPool;
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::{executor, queue, registry::Registry};

const MIN_IDLE: Duration = Duration::from_millis(100);
const MAX_IDLE: Duration = Duration::from_secs(2);

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub executor_id: String,
    pub queue: String,
    pub concurrency: usize,
    pub lease: Duration,
}

impl WorkerConfig {
    pub fn new(queue: impl Into<String>) -> Self {
        Self {
            executor_id: Uuid::new_v4().to_string(),
            queue: queue.into(),
            concurrency: 10,
            lease: Duration::from_secs(30),
        }
    }
}

pub async fn run(
    pool: PgPool,
    registry: Arc<Registry>,
    config: WorkerConfig,
) -> anyhow::Result<()> {
    let slots = Arc::new(Semaphore::new(config.concurrency));
    let mut idle = MIN_IDLE;

    loop {
        drop(slots.acquire().await?);
        let free = slots.available_permits() as i64;

        let claimed = queue::claim(
            &pool,
            &config.executor_id,
            &config.queue,
            free,
            config.lease,
        )
        .await
        .unwrap_or_else(|e| {
            tracing::warn!("claim failed: {e:#}");
            Vec::new()
        });

        if claimed.is_empty() {
            tokio::time::sleep(rand::random_range(idle / 2..=idle)).await;
            idle = (idle * 2).min(MAX_IDLE);
            continue;
        }
        idle = MIN_IDLE;

        for work in claimed {
            let permit = slots.clone().acquire_owned().await?;
            let pool = pool.clone();
            let registry = registry.clone();

            tokio::spawn(async move {
                let _permit = permit;

                let result = executor::run_workflow(
                    &pool, &registry, work.id, &work.name, work.input, work.epoch,
                )
                .await;

                if let Err(e) = result {
                    tracing::warn!(workflow_id = %work.id, "releasing workflow: {e:#}");
                    if let Err(e) = queue::release(&pool, work.id, work.epoch).await {
                        tracing::error!(workflow_id = %work.id, "release failed: {e:#}");
                    }
                }
            });
        }
    }
}
