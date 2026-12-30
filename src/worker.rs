use std::{
    collections::HashSet,
    future::poll_fn,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::pin,
    sync::{Arc, Mutex},
    task::Poll,
    time::Duration,
};

use serde_json::Value;
use sqlx::PgPool;
use tokio::{
    sync::{Notify, Semaphore, oneshot},
    task::JoinSet,
};
use tracing::Instrument;
use uuid::Uuid;

use crate::{
    batch::{Batcher, Outcome, StartWrite},
    executor,
    failpoint::crash_point,
    notify,
    queue::{self, Claimed, EnqueueOptions},
    registry::Registry,
    stats, version,
};

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub executor_id: String,
    pub queue: String,
    pub app_version: String,
    pub concurrency: usize,
    pub claim_batch: usize,
    pub write_batch: usize,
    pub poll_min: Duration,
    pub poll_max: Duration,
    pub lease: Duration,
    pub heartbeat: Duration,
    pub reap_every: Duration,
    pub metrics_every: Duration,
    pub shutdown_timeout: Duration,
    pub max_recoveries: u32,
}

impl WorkerConfig {
    pub fn new(queue: impl Into<String>) -> Self {
        Self {
            executor_id: Uuid::new_v4().to_string(),
            queue: queue.into(),
            app_version: version::DEFAULT.to_string(),
            concurrency: 10,
            claim_batch: usize::MAX,
            write_batch: 32,
            poll_min: Duration::from_millis(100),
            poll_max: Duration::from_secs(2),
            lease: Duration::from_secs(30),
            heartbeat: Duration::from_secs(10),
            reap_every: Duration::from_secs(15),
            metrics_every: Duration::from_secs(5),
            shutdown_timeout: Duration::from_secs(30),
            max_recoveries: queue::DEFAULT_MAX_RECOVERIES,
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

type Tasks = Mutex<Option<(Batcher, JoinSet<()>)>>;

struct Inner {
    pool: PgPool,
    registry: Arc<Registry>,
    config: WorkerConfig,
    slots: Arc<Semaphore>,
    running: Running,
    tasks: Tasks,
}

#[derive(Clone)]
pub struct Worker(Arc<Inner>);

struct Accepting<'a>(&'a Tasks);

impl Drop for Accepting<'_> {
    fn drop(&mut self) {
        self.0.lock().unwrap().take();
    }
}

pub async fn run(
    pool: PgPool,
    registry: Arc<Registry>,
    config: WorkerConfig,
    shutdown: impl Future<Output = ()>,
) -> anyhow::Result<()> {
    Worker::new(pool, registry, config)?.run(shutdown).await
}

async fn execute(pool: PgPool, registry: Arc<Registry>, batcher: Batcher, work: Claimed) {
    let (id, name, epoch) = (work.id, work.name.clone(), work.epoch);
    if epoch == executor::FIRST_EPOCH {
        stats::started(&name);
    }
    let run = executor::run_claimed(&pool, &registry, Some(batcher), work);
    let given_up = match catch_panic(run).await {
        Some(Ok(())) => return,
        Some(Err(e)) => {
            tracing::warn!(workflow_id = %id, "releasing workflow: {e:#}");
            queue::release(&pool, id, epoch).await
        }
        None => {
            stats::panicked(&name);
            tracing::error!(workflow_id = %id, "workflow panicked");
            queue::expire(&pool, id, epoch).await
        }
    };
    if let Err(e) = given_up {
        tracing::error!(workflow_id = %id, "release failed: {e:#}");
    }
}

async fn catch_panic<T>(future: impl Future<Output = T>) -> Option<T> {
    let mut future = pin!(future);
    poll_fn(
        |cx| match catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(cx))) {
            Ok(poll) => poll.map(Some),
            Err(_) => Poll::Ready(None),
        },
    )
    .await
}

impl Worker {
    pub fn new(
        pool: PgPool,
        registry: Arc<Registry>,
        config: WorkerConfig,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            config.heartbeat < config.lease,
            "heartbeat must be shorter than the lease"
        );
        anyhow::ensure!(
            !config.poll_min.is_zero() && config.poll_min <= config.poll_max,
            "poll_min must be positive and no longer than poll_max"
        );
        anyhow::ensure!(
            !config.metrics_every.is_zero(),
            "metrics_every must be positive"
        );
        anyhow::ensure!(
            config.claim_batch > 0 && config.write_batch > 0,
            "claim_batch and write_batch must be positive"
        );
        Ok(Self(Arc::new(Inner {
            pool,
            registry,
            slots: Arc::new(Semaphore::new(config.concurrency)),
            config,
            running: Running::default(),
            tasks: Tasks::default(),
        })))
    }

    pub async fn start(
        &self,
        name: &str,
        input: Value,
        opts: EnqueueOptions,
    ) -> anyhow::Result<Uuid> {
        let Inner { pool, config, .. } = &*self.0;
        let id = opts.id.unwrap_or_else(Uuid::now_v7);
        let app_version = opts
            .app_version
            .unwrap_or_else(|| config.app_version.clone());

        if app_version == config.app_version
            && self.0.registry.get(name).is_some()
            && let Some(saved) = self.start_here(id, name, &input, opts.priority)
        {
            saved.await??;
            return Ok(id);
        }

        let opts = EnqueueOptions {
            id: Some(id),
            priority: opts.priority,
            app_version: Some(app_version),
        };
        queue::enqueue(pool, &config.queue, name, input, opts).await
    }

    fn start_here(
        &self,
        id: Uuid,
        name: &str,
        input: &Value,
        priority: i32,
    ) -> Option<oneshot::Receiver<anyhow::Result<()>>> {
        let inner = &self.0;
        let mut tasks = inner.tasks.lock().unwrap();
        let (batcher, tasks) = tasks.as_mut()?;
        let batcher = batcher.clone();
        while tasks.try_join_next().is_some() {}
        let permit = inner.slots.clone().try_acquire_owned().ok()?;

        let (saved, receiver) = oneshot::channel();
        let (pool, registry) = (inner.pool.clone(), inner.registry.clone());
        let running = inner.running.clone();
        let version = inner.config.app_version.clone();
        let start = Arc::new(StartWrite {
            id,
            name: name.to_string(),
            input: input.clone(),
            priority,
            queue: inner.config.queue.clone(),
            executor_id: inner.config.executor_id.clone(),
            lease: inner.config.lease,
            app_version: inner.config.app_version.clone(),
            max_recoveries: inner.config.max_recoveries,
        });

        tasks.spawn(async move {
            let _permit = permit;
            let inserted = match batcher.start(&start).await {
                Outcome::Saved => Ok(true),
                _ => queue::insert_running(&pool, &start).await,
            };
            let is_new = matches!(inserted, Ok(true));
            crash_point!("start.after_commit", is_new);
            let _tracked = is_new.then(|| Tracked::new(&running, (id, executor::FIRST_EPOCH)));
            let _ = saved.send(inserted.map(drop));
            if is_new {
                let work = Claimed {
                    id,
                    name: start.name.clone(),
                    input: start.input.clone(),
                    epoch: executor::FIRST_EPOCH,
                    parent_id: None,
                    waited: 0.0,
                };
                drop(start);
                let span = executor::workflow_span(id, &work.name, work.epoch, &version);
                execute(pool, registry, batcher, work)
                    .instrument(span)
                    .await;
            }
        });
        Some(receiver)
    }

    pub async fn run(&self, shutdown: impl Future<Output = ()>) -> anyhow::Result<()> {
        let Inner {
            pool,
            registry,
            config,
            slots,
            running,
            tasks,
        } = &*self.0;
        let mut background = JoinSet::new();
        {
            let mut tasks = tasks.lock().unwrap();
            anyhow::ensure!(tasks.is_none(), "this worker is already running");
            let batcher = Batcher::spawn(pool, &mut background, config.write_batch);
            *tasks = Some((batcher, JoinSet::new()));
        }
        let _accepting = Accepting(tasks);
        let mut idle = config.poll_min;

        stats::describe();
        background.spawn(stats::sample(pool.clone(), config.clone(), slots.clone()));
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
            tokio::select! {
                biased;
                _ = &mut shutdown => break,
                permit = slots.acquire() => drop(permit?),
            }
            let free = slots.available_permits().max(1);
            let limit = free.min(config.claim_batch) as i64;

            let claimed = queue::claim_with_limit(
                pool,
                &config.executor_id,
                &config.queue,
                limit,
                config.lease,
                &config.app_version,
                config.max_recoveries,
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

            let mut tasks = tasks.lock().unwrap();
            let Some((batcher, tasks)) = tasks.as_mut() else {
                break;
            };
            while tasks.try_join_next().is_some() {}
            for work in claimed {
                stats::queue_waited(&config.queue, work.waited);
                let permit = slots.clone().try_acquire_owned();
                let slots = slots.clone();
                let tracked = Tracked::new(running, (work.id, work.epoch));
                let (pool, registry) = (pool.clone(), registry.clone());
                let batcher = batcher.clone();
                let version = config.app_version.clone();
                tasks.spawn(async move {
                    let _tracked = tracked;
                    let _permit = match permit {
                        Ok(permit) => Ok(permit),
                        Err(_) => slots.acquire_owned().await,
                    };
                    let span = executor::workflow_span(work.id, &work.name, work.epoch, &version);
                    execute(pool, registry, batcher, work)
                        .instrument(span)
                        .await;
                });
            }
        }

        let running = tasks.lock().unwrap().take();
        let mut tasks = running.map(|(_, tasks)| tasks).unwrap_or_default();
        tracing::info!(running = tasks.len(), "shutting down");
        let drain = async { while tasks.join_next().await.is_some() {} };
        if tokio::time::timeout(config.shutdown_timeout, drain)
            .await
            .is_err()
        {
            tasks.shutdown().await;
        }
        background.shutdown().await;

        let released = queue::release_owned(pool, &config.executor_id).await?;
        tracing::info!(released, "shutdown complete");
        Ok(())
    }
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
            Ok(count) => {
                stats::reaped(count);
                tracing::warn!(count, "reaped expired leases");
            }
            Err(e) => tracing::warn!("reaper failed: {e:#}"),
        }
    }
}
