use std::time::Duration;

use metrics::{
    Unit, counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram,
};
use sqlx::PgPool;
use tokio::sync::Semaphore;
use tracing::Instrument;

use crate::{ctx::step_span, error::Error, worker::WorkerConfig};

const STARTED: &str = "durablegres_workflows_started_total";
const FINISHED: &str = "durablegres_workflows_finished_total";
const PANICS: &str = "durablegres_workflow_panics_total";
const CRASHED: &str = "durablegres_workflows_crashed_total";
const STEPS: &str = "durablegres_steps_total";
const RETRIES: &str = "durablegres_step_retries_total";
const FENCED: &str = "durablegres_fenced_total";
const REAPED: &str = "durablegres_leases_reaped_total";
const STEP_SAVE: &str = "durablegres_step_save_seconds";
const QUEUE_WAIT: &str = "durablegres_queue_wait_seconds";
const QUEUE_DEPTH: &str = "durablegres_queue_depth";
const SLOTS_BUSY: &str = "durablegres_slots_busy";
const SLOTS: &str = "durablegres_slots";
const POOL_BUSY: &str = "durablegres_pool_connections_busy";
const POOL_MAX: &str = "durablegres_pool_connections_max";

const DEPTH_LIMIT: i64 = 10_000;

pub(crate) fn describe() {
    describe_counter!(STARTED, "Workflows run for the first time");
    describe_counter!(FINISHED, "Workflows finished, by final status");
    describe_counter!(PANICS, "Workflow runs that panicked");
    describe_counter!(CRASHED, "Workflows stopped after repeated crashes");
    describe_counter!(STEPS, "Steps executed and saved, by kind and result");
    describe_counter!(RETRIES, "Step attempts that failed and were retried");
    describe_counter!(
        FENCED,
        "Runs stopped because another worker owns the workflow"
    );
    describe_counter!(REAPED, "Expired leases returned to the queue");
    describe_histogram!(STEP_SAVE, Unit::Seconds, "Time to save a step result");
    describe_histogram!(QUEUE_WAIT, Unit::Seconds, "Time from ready to claimed");
    describe_gauge!(QUEUE_DEPTH, "Queued workflows, counting at most 10000");
    describe_gauge!(SLOTS_BUSY, "Worker slots in use");
    describe_gauge!(SLOTS, "Worker slots in total");
    describe_gauge!(POOL_BUSY, "Database connections in use");
    describe_gauge!(POOL_MAX, "Largest allowed number of database connections");
}

pub(crate) fn started(workflow: &str) {
    counter!(STARTED, "workflow" => workflow.to_string()).increment(1);
}

pub(crate) fn finished(workflow: &str, status: &'static str) {
    counter!(FINISHED, "workflow" => workflow.to_string(), "status" => status).increment(1);
}

pub(crate) fn panicked(workflow: &str) {
    counter!(PANICS, "workflow" => workflow.to_string()).increment(1);
}

pub(crate) fn crashed() {
    counter!(CRASHED).increment(1);
}

pub(crate) fn step(kind: &'static str, result: &'static str) {
    counter!(STEPS, "kind" => kind, "result" => result).increment(1);
}

pub(crate) fn retried() {
    counter!(RETRIES).increment(1);
}

pub(crate) fn fenced() {
    counter!(FENCED).increment(1);
}

pub(crate) fn reaped(leases: u64) {
    counter!(REAPED).increment(leases);
}

pub(crate) fn step_saved(took: Duration) {
    histogram!(STEP_SAVE).record(took);
}

pub(crate) fn queue_waited(queue: &str, seconds: f64) {
    histogram!(QUEUE_WAIT, "queue" => queue.to_string()).record(seconds.max(0.0));
}

pub(crate) async fn observe_step<T>(
    step_id: i32,
    name: &str,
    kind: &'static str,
    run: impl Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    let result = run.instrument(step_span(step_id, name, kind)).await;
    match &result {
        Ok(_) => step(kind, "ok"),
        Err(e) if matches!(e.downcast_ref(), Some(Error::StepFailed { .. })) => step(kind, "error"),
        Err(_) => {}
    }
    result
}

pub(crate) async fn sample(pool: PgPool, config: WorkerConfig, slots: std::sync::Arc<Semaphore>) {
    let mut tick = tokio::time::interval(config.metrics_every);
    loop {
        tick.tick().await;
        let busy = config.concurrency.saturating_sub(slots.available_permits());
        let connections = (pool.size() as usize).saturating_sub(pool.num_idle());
        gauge!(SLOTS_BUSY, "queue" => config.queue.clone()).set(busy as f64);
        gauge!(SLOTS, "queue" => config.queue.clone()).set(config.concurrency as f64);
        gauge!(POOL_BUSY).set(connections as f64);
        gauge!(POOL_MAX).set(f64::from(pool.options().get_max_connections()));

        match queue_depth(&pool, &config).await {
            Ok((ready, waiting)) => {
                for (state, count) in [("ready", ready), ("waiting", waiting)] {
                    gauge!(
                        QUEUE_DEPTH,
                        "queue" => config.queue.clone(),
                        "app_version" => config.app_version.clone(),
                        "state" => state
                    )
                    .set(count as f64);
                }
            }
            Err(e) => tracing::warn!("could not measure the queue: {e:#}"),
        }
    }
}

async fn queue_depth(pool: &PgPool, config: &WorkerConfig) -> sqlx::Result<(i64, i64)> {
    sqlx::query_as(
        "SELECT count(*) FILTER (WHERE ready), count(*) FILTER (WHERE NOT ready)
         FROM (
             SELECT not_before IS NULL OR not_before <= now() AS ready FROM workflows
             WHERE status = 'ENQUEUED' AND queue_name = $1 AND app_version = $2
             ORDER BY priority, created_at
             LIMIT $3
         ) queued",
    )
    .bind(&config.queue)
    .bind(&config.app_version)
    .bind(DEPTH_LIMIT)
    .fetch_one(pool)
    .await
}
