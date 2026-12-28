use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use durable::{
    ctx::WorkflowCtx,
    queue,
    registry::Registry,
    worker::{self, WorkerConfig},
};
use hdrhistogram::Histogram;
use serde_json::{Value, json};
use sqlx::postgres::PgPoolOptions;
use tokio::{sync::oneshot, task::JoinSet, time::MissedTickBehavior};

const DRAIN: Duration = Duration::from_secs(120);

type Latencies = Arc<Mutex<Histogram<u64>>>;

fn setting<T: std::str::FromStr>(name: &str, default: T) -> anyhow::Result<T>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    match std::env::var(name) {
        Ok(value) => Ok(value.parse()?),
        Err(_) => Ok(default),
    }
}

async fn noop(ctx: &mut WorkflowCtx, input: Value, steps: Latencies) -> anyhow::Result<()> {
    let measured = input["measured"] == true;
    for _ in 0..input["steps"].as_u64().unwrap_or(1) {
        let started = Instant::now();
        ctx.step("noop", || async { Ok(()) }).await?;
        if measured {
            steps
                .lock()
                .unwrap()
                .record(started.elapsed().as_micros() as u64)?;
        }
    }
    Ok(())
}

fn millis(histogram: &Histogram<u64>, quantile: f64) -> f64 {
    histogram.value_at_quantile(quantile) as f64 / 1000.0
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let url = std::env::var("DATABASE_URL")?;
    let rate: u32 = setting("RATE", 100)?;
    let seconds: u32 = setting("DURATION", 30)?;
    let warmup: u32 = setting("WARMUP", 5)?;
    let steps: u32 = setting("STEPS", 3)?;
    let concurrency: usize = setting("CONCURRENCY", 100)?;
    let pool_size: u32 = setting("POOL", 16)?;
    let poll_ms: u64 = setting("POLL_MS", 100)?;
    anyhow::ensure!(
        rate > 0 && seconds > 0,
        "RATE and DURATION must be positive"
    );

    let options = PgPoolOptions::new().max_connections(pool_size);
    let pool = durable::connect_with(&url, options).await?;
    let generator = PgPoolOptions::new()
        .max_connections(8)
        .connect(&url)
        .await?;

    let step_latency: Latencies = Arc::new(Mutex::new(Histogram::new(3)?));
    let mut registry = Registry::new();
    let recorder = step_latency.clone();
    registry.register("noop", move |ctx, input: Value| {
        Box::pin(noop(ctx, input, recorder.clone()))
    });

    let mut config = WorkerConfig::new("bench");
    config.concurrency = concurrency;
    config.poll_min = Duration::from_millis(poll_ms);
    let (stop, stopped) = oneshot::channel::<()>();
    let worker = tokio::spawn(worker::run(
        pool.clone(),
        Arc::new(registry),
        config,
        async {
            let _ = stopped.await;
        },
    ));

    let period = Duration::from_secs(1) / rate;
    let mut ticks = tokio::time::interval(period);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Burst);
    let start: DateTime<Utc> = Utc::now();
    let mut sends = JoinSet::new();

    for n in 0..rate * (warmup + seconds) {
        ticks.tick().await;
        let scheduled = start + period * n;
        let input = json!({
            "scheduled": scheduled,
            "measured": n >= rate * warmup,
            "steps": steps,
        });
        let generator = generator.clone();
        sends.spawn(async move {
            queue::enqueue(&generator, "bench", "noop", input, Default::default()).await
        });
    }
    while let Some(sent) = sends.join_next().await {
        sent??;
    }

    let deadline = Instant::now() + DRAIN;
    loop {
        let open: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM workflows WHERE status IN ('ENQUEUED', 'RUNNING')",
        )
        .fetch_one(&generator)
        .await?;
        if open == 0 {
            break;
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "{open} workflows left after {DRAIN:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let _ = stop.send(());
    worker.await??;

    let finished: Vec<i64> = sqlx::query_scalar(
        "SELECT (EXTRACT(EPOCH FROM (updated_at - (input->>'scheduled')::timestamptz)) * 1e6)::bigint
         FROM workflows WHERE status = 'SUCCESS' AND (input->>'measured')::boolean",
    )
    .fetch_all(&generator)
    .await?;
    let expected = (rate * seconds) as usize;
    anyhow::ensure!(
        finished.len() == expected,
        "{} of {expected} workflows succeeded",
        finished.len()
    );

    let window: f64 = sqlx::query_scalar(
        "SELECT EXTRACT(EPOCH FROM (max(updated_at) - min((input->>'scheduled')::timestamptz)))::float8
         FROM workflows WHERE (input->>'measured')::boolean",
    )
    .fetch_one(&generator)
    .await?;

    let mut workflow_latency = Histogram::<u64>::new(3)?;
    for micros in finished {
        workflow_latency.record(micros.max(0) as u64)?;
    }
    let step_latency = step_latency.lock().unwrap();

    println!(
        "{steps},{rate},{concurrency},{pool_size},{:.1},{:.2},{:.2},{:.2},{:.2},{:.2},{:.2}",
        expected as f64 / window,
        millis(&workflow_latency, 0.5),
        millis(&workflow_latency, 0.99),
        millis(&workflow_latency, 1.0),
        millis(&step_latency, 0.5),
        millis(&step_latency, 0.99),
        millis(&step_latency, 1.0),
    );
    Ok(())
}
