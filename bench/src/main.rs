use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use engine::{Engine, Latencies, Settings};
use hdrhistogram::Histogram;
use serde_json::json;
use sqlx::PgPool;
use tokio::{task::JoinSet, time::MissedTickBehavior};
use uuid::Uuid;

mod engine;

const DRAIN: Duration = Duration::from_secs(120);

fn setting<T: std::str::FromStr>(name: &str, default: T) -> anyhow::Result<T>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    match std::env::var(name) {
        Ok(value) => Ok(value.parse()?),
        Err(_) => Ok(default),
    }
}

fn millis(histogram: &Histogram<u64>, quantile: f64) -> f64 {
    histogram.value_at_quantile(quantile) as f64 / 1000.0
}

fn random_text(length: usize) -> String {
    let mut text = String::with_capacity(length + 32);
    while text.len() < length {
        text.push_str(&Uuid::new_v4().simple().to_string());
    }
    text.truncate(length);
    text
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let name: String = setting("ENGINE", "durable".to_string())?;
    let rate: u32 = setting("RATE", 100)?;
    let seconds: u32 = setting("DURATION", 30)?;
    let warmup: u32 = setting("WARMUP", 5)?;
    let steps: u32 = setting("STEPS", 3)?;
    let poll_ms: u64 = setting("POLL_MS", 0)?;
    let write_batch: usize = setting("WRITE_BATCH", 0)?;
    let settle: u64 = setting("SETTLE", 15)?;
    let settings = Settings {
        url: std::env::var("DATABASE_URL")?,
        concurrency: setting("CONCURRENCY", 100)?,
        claim_batch: setting("CLAIM_BATCH", usize::MAX)?,
        write_batch: (write_batch > 0).then_some(write_batch),
        pool_size: setting("POOL", 16)?,
        poll: (poll_ms > 0).then(|| Duration::from_millis(poll_ms)),
        workers: setting("WORKERS", 1)?,
        enqueue_pool: setting("ENQUEUE_POOL", 8)?,
        payload: setting("PAYLOAD", 0)?,
    };
    anyhow::ensure!(
        rate > 0 && seconds > 0,
        "RATE and DURATION must be positive"
    );

    let step_latency: Latencies = Arc::new(Mutex::new(Histogram::new(3)?));
    let engine = Arc::new(Engine::start(&name, &settings, step_latency.clone()).await?);
    let mut helpers = Vec::new();
    for _ in 1..settings.workers {
        helpers.push(Engine::start(&name, &settings, step_latency.clone()).await?);
    }
    let observer = PgPool::connect(&settings.url).await?;
    tokio::time::sleep(Duration::from_secs(settle)).await;

    let period = Duration::from_secs(1) / rate;
    let mut ticks = tokio::time::interval(period);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Burst);
    let start = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs_f64();
    let total = rate * (warmup + seconds);
    let mut scheduled = HashMap::new();
    let mut sends = JoinSet::new();

    for n in 0..total {
        ticks.tick().await;
        let id = Uuid::now_v7();
        let measured = n >= rate * warmup;
        if measured {
            scheduled.insert(id.to_string(), start + (period * n).as_secs_f64());
        }
        let mut input = json!({ "measured": measured, "steps": steps });
        if settings.payload > 0 {
            input["data"] = random_text(settings.payload).into();
        }
        let engine = engine.clone();
        sends.spawn(async move { engine.submit(id, input).await });
    }
    while let Some(sent) = sends.join_next().await {
        sent??;
    }

    let tables = engine.tables();
    let deadline = Instant::now() + DRAIN;
    loop {
        let open: i64 = sqlx::query_scalar(tables.open).fetch_one(&observer).await?;
        if open == 0 {
            break;
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "{open} workflows left after {DRAIN:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let finished: Vec<(String, f64)> = sqlx::query_as(tables.finished).fetch_all(&observer).await?;
    let recorded: i64 = sqlx::query_scalar(tables.steps)
        .fetch_one(&observer)
        .await?;
    anyhow::ensure!(
        finished.len() == total as usize && recorded == i64::from(total * steps),
        "expected {total} workflows and {} steps, got {} and {recorded}",
        total * steps,
        finished.len()
    );

    let mut workflow_latency = Histogram::<u64>::new(3)?;
    let mut last: f64 = 0.0;
    let mut stalled = BTreeSet::new();
    for (id, at) in &finished {
        if let Some(due) = scheduled.get(id) {
            workflow_latency.record(((at - due).max(0.0) * 1e6) as u64)?;
            last = last.max(*at);
            if at - due > 0.1 {
                stalled.insert((due - start) as u32);
            }
        }
    }
    let first = start + (period * (rate * warmup)).as_secs_f64();

    {
        let step_latency = step_latency.lock().unwrap();
        println!(
            "{name},{steps},{rate},{},{},{:.1},{:.2},{:.2},{:.2},{:.2},{:.2},{:.2}",
            settings.concurrency,
            settings.pool_size,
            scheduled.len() as f64 / (last - first),
            millis(&workflow_latency, 0.5),
            millis(&workflow_latency, 0.99),
            millis(&workflow_latency, 1.0),
            millis(&step_latency, 0.5),
            millis(&step_latency, 0.99),
            millis(&step_latency, 1.0),
        );
    }

    if stalled.len() < 40 {
        eprintln!("seconds with a workflow over 100 ms: {stalled:?}");
    }

    for helper in helpers {
        helper.stop().await?;
    }
    match Arc::try_unwrap(engine) {
        Ok(engine) => engine.stop().await,
        Err(_) => anyhow::bail!("engine is still in use"),
    }
}
