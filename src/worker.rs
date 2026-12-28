use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::Duration,
};

use sqlx::PgPool;
use tokio::{
    sync::{Notify, Semaphore},
    task::JoinSet,
};
use uuid::Uuid;

use crate::{executor, failpoint::crash_point, notify, queue, registry::Registry, version};

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub executor_id: String,
    pub queue: String,
    pub app_version: String,
    pub concurrency: usize,
    pub poll_min: Duration,
    pub poll_max: Duration,
    pub lease: Duration,
    pub heartbeat: Duration,
    pub reap_every: Duration,
    pub shutdown_timeout: Duration,
}

impl WorkerConfig {
    pub fn new(queue: impl Into<String>) -> Self {
        Self {
            executor_id: Uuid::new_v4().to_string(),
            queue: queue.into(),
            app_version: version::DEFAULT.to_string(),
            concurrency: 10,
            poll_min: Duration::from_millis(100),
            poll_max: Duration::from_secs(2),
            lease: Duration::from_secs(30),
            heartbeat: Duration::from_secs(10),
            reap_every: Duration::from_secs(15),
            shutdown_timeout: Duration::from_secs(30),
        }
    }
}

type Running = Arc<Mutex<HashSet<(Uuid, i64)>>>;

struct Tracked {
    running: Running,
    key: (Uuid, i64),
}

impl Tracked {
    fn new(running: &Running, key: (Uuid, i64)) -> Self {
        running.lock().unwrap().insert(key);
        Self {
            running: running.clone(),
            key,
        }
    }
}

impl Drop for Tracked {
    fn drop(&mut self) {
        self.running.lock().unwrap().remove(&self.key);
    }
}

pub async fn run(
    pool: PgPool,
    registry: Arc<Registry>,
    config: WorkerConfig,
    shutdown: impl Future<Output = ()>,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        config.heartbeat < config.lease,
        "heartbeat must be shorter than the lease"
    );
    anyhow::ensure!(
        !config.poll_min.is_zero() && config.poll_min <= config.poll_max,
        "poll_min must be positive and no longer than poll_max"
    );

    let slots = Arc::new(Semaphore::new(config.concurrency));
    let running: Running = Arc::default();
    let mut tasks = JoinSet::new();
    let mut idle = config.poll_min;

    let mut background = JoinSet::new();
    background.spawn(heartbeat_loop(
        pool.clone(),
        config.clone(),
        running.clone(),
    ));
    background.spawn(reaper_loop(
        pool.clone(),
        config.app_version.clone(),
        config.reap_every,
    ));

    let bell = Arc::new(Notify::new());
    background.spawn(notify::listen(
        pool.clone(),
        config.queue.clone(),
        bell.clone(),
    ));

    tokio::pin!(shutdown);

    loop {
        while tasks.try_join_next().is_some() {}

        tokio::select! {
            biased;
            _ = &mut shutdown => break,
            permit = slots.acquire() => drop(permit?),
        }
        let free = slots.available_permits() as i64;

        let claimed = queue::claim(
            &pool,
            &config.executor_id,
            &config.queue,
            free,
            config.lease,
            &config.app_version,
        )
        .await
        .unwrap_or_else(|e| {
            tracing::warn!("claim failed: {e:#}");
            Vec::new()
        });

        if claimed.is_empty() {
            tokio::select! {
                biased;
                _ = &mut shutdown => break,
                _ = bell.notified() => idle = config.poll_min,
                _ = tokio::time::sleep(rand::random_range(idle / 2..=idle)) => {
                    idle = (idle * 2).min(config.poll_max);
                }
            }
            continue;
        }
        idle = config.poll_min;

        for work in claimed {
            let permit = slots.clone().acquire_owned().await?;
            let tracked = Tracked::new(&running, (work.id, work.epoch));
            let pool = pool.clone();
            let registry = registry.clone();

            tasks.spawn(async move {
                let _permit = permit;
                let _tracked = tracked;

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

    tracing::info!(running = tasks.len(), "shutting down");
    let drain = async { while tasks.join_next().await.is_some() {} };
    if tokio::time::timeout(config.shutdown_timeout, drain)
        .await
        .is_err()
    {
        tasks.shutdown().await;
    }
    background.shutdown().await;

    let released = queue::release_owned(&pool, &config.executor_id).await?;
    tracing::info!(released, "shutdown complete");
    Ok(())
}

async fn heartbeat_loop(pool: PgPool, config: WorkerConfig, running: Running) {
    let mut tick = tokio::time::interval(config.heartbeat);
    loop {
        tick.tick().await;
        let ids: Vec<Uuid> = running.lock().unwrap().iter().map(|(id, _)| *id).collect();
        if ids.is_empty() {
            continue;
        }
        crash_point!("heartbeat.before");
        if let Err(e) = queue::heartbeat(&pool, &config.executor_id, &ids, config.lease).await {
            tracing::warn!("heartbeat failed: {e:#}");
        }
    }
}

async fn reaper_loop(pool: PgPool, app_version: String, every: Duration) {
    let mut tick = tokio::time::interval(every);
    loop {
        tick.tick().await;
        match queue::reap(&pool, &app_version).await {
            Ok(0) => {}
            Ok(count) => tracing::warn!(count, "reaped expired leases"),
            Err(e) => tracing::warn!("reaper failed: {e:#}"),
        }
    }
}
