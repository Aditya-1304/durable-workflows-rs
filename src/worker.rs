//! Workers that run workflows from a queue.
//!
//! A worker claims workflows from one queue and runs them until it is told to stop. Run as many
//! workers as you like, in one process or on many machines. They coordinate only through Postgres.
//!
//! # Leases
//!
//! A worker owns each workflow through a lease, which it extends while the workflow runs. If the
//! process dies, the lease expires and another worker with the same `app_version` takes over. With
//! the default settings this takes up to about 45 seconds. For faster recovery, lower
//! [`lease`](WorkerConfig::lease), [`heartbeat`](WorkerConfig::heartbeat) and
//! [`reap_every`](WorkerConfig::reap_every).
//!
//! A worker that lost its lease cannot save anything more. A step it was running can still finish, at
//! the same time as the new worker runs that step again, which is one more reason to use idempotency
//! keys.
//!
//! Leases are extended from the same Tokio runtime that runs your steps. Move blocking work to
//! [`tokio::task::spawn_blocking`], so that it does not hold up the runtime until leases expire.
//!
//! # Failures
//!
//! | What happens | Result |
//! |--------------|--------|
//! | The workflow function returns an error | The workflow ends as `ERROR` |
//! | The function returns a [`sqlx::Error`], such as a lost connection | The workflow goes back to the queue and is tried again after five seconds |
//! | The workflow is not registered on this worker | The workflow goes back to the queue and is tried again after five seconds |
//! | The function panics | Counts as a crash. The workflow runs again after the next lease check |
//! | The process dies | Counts as a crash. The workflow runs again once its lease expires |
//!
//! A `sqlx::Error` counts as an ordinary failure if it reports a problem with the data itself, such as
//! a violated constraint. An error returned inside a step is always a failure of that step.
//!
//! A workflow that crashes repeatedly without completing a step in between is stopped. See
//! [`WorkerConfig::max_recoveries`].
//!
//! # Observability
//!
//! Each run of a workflow is a [`tracing`] span named `workflow`, and each step it executes is a span
//! named `step`.
//!
//! Metrics are recorded through the [`metrics`] crate. Install an exporter of your choice to collect
//! them.
//!
//! | Metric | Type | Labels |
//! |--------|------|--------|
//! | `durablegres_workflows_started_total` | Counter | `workflow` |
//! | `durablegres_workflows_finished_total` | Counter | `workflow`, `status` |
//! | `durablegres_workflow_panics_total` | Counter | `workflow` |
//! | `durablegres_workflows_crashed_total` | Counter | |
//! | `durablegres_steps_total` | Counter | `kind`, `result` |
//! | `durablegres_step_retries_total` | Counter | |
//! | `durablegres_fenced_total` | Counter | |
//! | `durablegres_leases_reaped_total` | Counter | |
//! | `durablegres_step_save_seconds` | Histogram | |
//! | `durablegres_queue_wait_seconds` | Histogram | `queue` |
//! | `durablegres_queue_depth` | Gauge | `queue`, `app_version`, `state` |
//! | `durablegres_slots_busy` | Gauge | `queue` |
//! | `durablegres_slots` | Gauge | `queue` |
//! | `durablegres_pool_connections_busy` | Gauge | |
//! | `durablegres_pool_connections_max` | Gauge | |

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

/// Settings for a [`Worker`].
///
/// Start from [`WorkerConfig::new`] and change what you need:
///
/// ```
/// use std::time::Duration;
///
/// use durablegres::worker::WorkerConfig;
///
/// let mut config = WorkerConfig::new("orders");
/// config.concurrency = 50;
/// config.lease = Duration::from_secs(15);
/// config.heartbeat = Duration::from_secs(5);
/// ```
#[derive(Debug, Clone)]
pub struct WorkerConfig {
    /// Identifies this worker as the owner of its workflows. Must be unique per worker. Defaults to a
    /// random UUID.
    pub executor_id: String,
    /// The queue to take workflows from.
    pub queue: String,
    /// The version of the code this worker runs. Only workflows with the same version are claimed.
    /// Defaults to [`version::DEFAULT`].
    ///
    /// See [`version`] for when to set your own.
    pub app_version: String,
    /// How many workflows run at the same time. Suspended workflows do not count. Defaults to 10.
    pub concurrency: usize,
    /// The most workflows to claim in one query. A worker never claims more than it has room for.
    /// Unlimited by default.
    pub claim_batch: usize,
    /// The most writes from different workflows to group into one transaction. Defaults to 32.
    ///
    /// Writes never wait for a group to fill. Set it to 1 to turn grouping off.
    pub write_batch: usize,
    /// How long to wait before checking an empty queue again. Defaults to 100 ms.
    ///
    /// The wait doubles while the queue stays empty, up to [`poll_max`](Self::poll_max). New workflows
    /// also wake the worker through Postgres notifications.
    pub poll_min: Duration,
    /// The longest wait between checks of an empty queue. Defaults to 2 seconds.
    pub poll_max: Duration,
    /// How long the worker owns a workflow without extending the lease. Defaults to 30 seconds.
    pub lease: Duration,
    /// How often leases are extended. Must be shorter than [`lease`](Self::lease). Defaults to 10
    /// seconds.
    pub heartbeat: Duration,
    /// How often to look for expired leases, including those of other workers. Defaults to 15 seconds.
    pub reap_every: Duration,
    /// How often to sample the queue, slot and connection gauges. Defaults to 5 seconds.
    pub metrics_every: Duration,
    /// How long running workflows may continue after shutdown begins. Defaults to 30 seconds.
    ///
    /// Workflows still running after that are interrupted and returned to the queue.
    pub shutdown_timeout: Duration,
    /// How many times in a row a workflow may crash without completing a step in between. Defaults to
    /// 20.
    ///
    /// One more crash stops the workflow with the status `CRASHED`. Use
    /// [`queue::resume`] to try it again.
    pub max_recoveries: u32,
}

impl WorkerConfig {
    /// Creates the default settings for a worker on `queue`.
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

/// A worker that can also start workflows directly.
///
/// Use this instead of [`run`] when the process that creates workflows also runs them.
/// [`Worker::start`] runs a new workflow at once, without a trip through the queue. Clones share the
/// same worker.
///
/// ```no_run
/// use std::sync::Arc;
///
/// use durablegres::{
///     registry::Registry,
///     worker::{Worker, WorkerConfig},
/// };
///
/// # async fn example(pool: sqlx::PgPool, registry: Registry) -> anyhow::Result<()> {
/// let worker = Worker::new(pool, Arc::new(registry), WorkerConfig::new("orders"))?;
///
/// let runner = worker.clone();
/// let running = tokio::spawn(async move {
///     runner
///         .run(async {
///             let _ = tokio::signal::ctrl_c().await;
///         })
///         .await
/// });
///
/// // For example, in a request handler:
/// let id = worker.start("order", 42.into(), Default::default()).await?;
///
/// running.await??;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Worker(Arc<Inner>);

struct Accepting<'a>(&'a Tasks);

impl Drop for Accepting<'_> {
    fn drop(&mut self) {
        self.0.lock().unwrap().take();
    }
}

/// Runs a worker until `shutdown` completes.
///
/// The worker then stops claiming workflows and waits up to
/// [`shutdown_timeout`](WorkerConfig::shutdown_timeout) for the running ones. Any that remain go back to
/// the queue, where another worker can claim them at once.
///
/// ```no_run
/// use std::sync::Arc;
///
/// use durablegres::{
///     registry::Registry,
///     worker::{self, WorkerConfig},
/// };
///
/// # async fn example(pool: sqlx::PgPool, registry: Registry) -> anyhow::Result<()> {
/// worker::run(pool, Arc::new(registry), WorkerConfig::new("orders"), async {
///     let _ = tokio::signal::ctrl_c().await;
/// })
/// .await?;
/// # Ok(())
/// # }
/// ```
///
/// # Errors
///
/// Returns an error if the settings are invalid, or if the remaining workflows cannot be returned to
/// the queue at shutdown. Database errors while running are logged and retried.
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
    /// Creates a worker. It does nothing until you call [`run`](Self::run).
    ///
    /// # Errors
    ///
    /// Returns an error if the settings are invalid, for example if the heartbeat is not shorter than the
    /// lease.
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

    /// Starts a workflow and returns its id once it is saved.
    ///
    /// The workflow runs in this process if the worker is running, has room, and has the workflow
    /// registered with the requested version. Otherwise it is added to the worker's queue. Either way it
    /// is durable once this returns.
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

    /// Runs the worker until `shutdown` completes. See [`run`] for how it shuts down.
    ///
    /// # Errors
    ///
    /// Returns an error if this worker is already running, or if the remaining workflows cannot be
    /// returned to the queue at shutdown.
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
