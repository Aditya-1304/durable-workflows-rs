use std::{
    os::unix::process::ExitStatusExt,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};

use durablegres::{
    queue,
    registry::Registry,
    signal,
    worker::{self, WorkerConfig},
};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::{process::Command, sync::oneshot, task::JoinHandle, task::JoinSet};
use uuid::Uuid;

struct Worker {
    stop: oneshot::Sender<()>,
    handle: JoinHandle<anyhow::Result<()>>,
}

impl Worker {
    fn start(pool: &PgPool, registry: &Arc<Registry>, config: WorkerConfig) -> Self {
        let (stop, stopped) = oneshot::channel();
        let handle = tokio::spawn(worker::run(
            pool.clone(),
            registry.clone(),
            config,
            async move {
                let _ = stopped.await;
            },
        ));
        Self { stop, handle }
    }

    async fn stop(self) -> anyhow::Result<()> {
        let _ = self.stop.send(());
        self.handle.await?
    }
}

async fn setup() -> anyhow::Result<(PgPool, String)> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost/postgres".into());
    let pool = durablegres::connect(&url).await?;
    Ok((pool, format!("test-timers-signals-{}", Uuid::new_v4())))
}

fn registry() -> (Arc<Registry>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let before = Arc::new(AtomicUsize::new(0));
    let after = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();

    let (seen_before, seen_after) = (before.clone(), after.clone());
    registry.register("nap", move |ctx, secs: u64| {
        let (before, after) = (seen_before.clone(), seen_after.clone());
        Box::pin(async move {
            ctx.step("before", || async {
                before.fetch_add(1, SeqCst);
                Ok(())
            })
            .await?;
            ctx.sleep(Duration::from_secs(secs)).await?;
            ctx.step("after", || async {
                after.fetch_add(1, SeqCst);
                Ok(())
            })
            .await?;
            Ok(())
        })
    });

    registry.register("ask", |ctx, secs: u64| {
        Box::pin(async move {
            ctx.recv::<String>("approval", Duration::from_secs(secs))
                .await
        })
    });

    registry.register("nap_then_ask", |ctx, secs: u64| {
        Box::pin(async move {
            ctx.sleep(Duration::from_secs(secs)).await?;
            ctx.recv::<String>("approval", Duration::from_secs(60))
                .await
        })
    });

    registry.register("publish", |ctx, _: Value| {
        Box::pin(async move {
            ctx.set_event("payment_url", &"https://pay.example/1")
                .await?;
            ctx.sleep(Duration::from_secs(6)).await?;
            Ok(())
        })
    });

    (Arc::new(registry), before, after)
}

async fn enqueue(pool: &PgPool, queue: &str, name: &str, input: Value) -> anyhow::Result<Uuid> {
    queue::enqueue(pool, queue, name, input, Default::default()).await
}

async fn count(
    pool: &PgPool,
    queue: &str,
    status: &str,
    reason: Option<&str>,
) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar(
        "SELECT count(*) FROM workflows
         WHERE queue_name = $1 AND status = $2 AND wait_reason IS NOT DISTINCT FROM $3",
    )
    .bind(queue)
    .bind(status)
    .bind(reason)
    .fetch_one(pool)
    .await?)
}

async fn wait_count(
    pool: &PgPool,
    queue: &str,
    status: &str,
    reason: Option<&str>,
    want: i64,
    within: Duration,
) -> anyhow::Result<()> {
    let start = Instant::now();
    loop {
        let found = count(pool, queue, status, reason).await?;
        if found == want {
            return Ok(());
        }
        anyhow::ensure!(
            start.elapsed() < within,
            "expected {want} workflows {status} {reason:?}, found {found} after {within:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn output(pool: &PgPool, id: Uuid) -> anyhow::Result<Value> {
    let output: Option<Value> = sqlx::query_scalar("SELECT output FROM workflows WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await?;
    Ok(output.unwrap_or(Value::Null))
}

async fn wake_at(pool: &PgPool, id: Uuid) -> anyhow::Result<Value> {
    Ok(
        sqlx::query_scalar("SELECT output FROM steps WHERE workflow_id = $1 AND kind = 'sleep'")
            .bind(id)
            .fetch_one(pool)
            .await?,
    )
}

async fn consumed(pool: &PgPool, id: Uuid) -> anyhow::Result<Vec<Option<i32>>> {
    Ok(sqlx::query_scalar(
        "SELECT consumed_by_step FROM notifications WHERE workflow_id = $1 ORDER BY id",
    )
    .bind(id)
    .fetch_all(pool)
    .await?)
}

async fn cleanup(pool: &PgPool, queue: &str) -> anyhow::Result<()> {
    for query in [
        "DELETE FROM notifications WHERE workflow_id IN (SELECT id FROM workflows WHERE queue_name = $1)",
        "DELETE FROM workflow_events WHERE workflow_id IN (SELECT id FROM workflows WHERE queue_name = $1)",
        "DELETE FROM steps WHERE workflow_id IN (SELECT id FROM workflows WHERE queue_name = $1)",
        "DELETE FROM workflows WHERE queue_name = $1",
    ] {
        sqlx::query(query).bind(queue).execute(pool).await?;
    }
    Ok(())
}

#[tokio::test]
async fn sleep_survives_a_worker_restart() -> anyhow::Result<()> {
    let (pool, name) = setup().await?;
    let (registry, before, after) = registry();
    let id = enqueue(&pool, &name, "nap", json!(8)).await?;
    let limit = Duration::from_secs(20);

    let worker = Worker::start(&pool, &registry, WorkerConfig::new(&name));
    wait_count(&pool, &name, "ENQUEUED", Some("sleep"), 1, limit).await?;
    worker.stop().await?;

    let (owned, scheduled): (bool, bool) = sqlx::query_as(
        "SELECT executor_id IS NOT NULL, not_before > now() FROM workflows WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await?;
    assert!(!owned);
    assert!(scheduled);
    assert_eq!(after.load(SeqCst), 0);
    let first_wake_at = wake_at(&pool, id).await?;

    let worker = Worker::start(&pool, &registry, WorkerConfig::new(&name));
    wait_count(&pool, &name, "SUCCESS", None, 1, limit).await?;
    worker.stop().await?;

    assert_eq!(before.load(SeqCst), 1);
    assert_eq!(after.load(SeqCst), 1);
    assert_eq!(wake_at(&pool, id).await?, first_wake_at);
    let (on_time, epoch): (bool, i64) = sqlx::query_as(
        "SELECT s.completed_at >= (t.output #>> '{}')::timestamptz, w.epoch
         FROM workflows w
         JOIN steps s ON s.workflow_id = w.id AND s.name = 'after'
         JOIN steps t ON t.workflow_id = w.id AND t.kind = 'sleep'
         WHERE w.id = $1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await?;
    assert!(on_time);
    assert_eq!(epoch, 2);

    cleanup(&pool, &name).await
}

#[tokio::test]
async fn duplicate_signal_is_consumed_once() -> anyhow::Result<()> {
    let (pool, name) = setup().await?;
    let (registry, _, _) = registry();
    let id = enqueue(&pool, &name, "ask", json!(60)).await?;
    let limit = Duration::from_secs(20);

    let worker = Worker::start(&pool, &registry, WorkerConfig::new(&name));
    wait_count(&pool, &name, "ENQUEUED", Some("recv:approval"), 1, limit).await?;

    assert!(signal::send(&pool, id, "approval", json!("yes"), &name).await?);
    assert!(!signal::send(&pool, id, "approval", json!("yes"), &name).await?);
    wait_count(&pool, &name, "SUCCESS", None, 1, limit).await?;
    worker.stop().await?;

    assert_eq!(output(&pool, id).await?, json!("yes"));
    assert_eq!(consumed(&pool, id).await?, vec![Some(1)]);
    cleanup(&pool, &name).await
}

#[tokio::test]
async fn recv_times_out_with_none() -> anyhow::Result<()> {
    let (pool, name) = setup().await?;
    let (registry, _, _) = registry();
    let id = enqueue(&pool, &name, "ask", json!(2)).await?;

    let worker = Worker::start(&pool, &registry, WorkerConfig::new(&name));
    wait_count(&pool, &name, "SUCCESS", None, 1, Duration::from_secs(20)).await?;
    worker.stop().await?;

    assert_eq!(output(&pool, id).await?, Value::Null);
    let waited: bool = sqlx::query_scalar(
        "SELECT r.completed_at >= (d.output #>> '{}')::timestamptz
         FROM steps d JOIN steps r ON r.workflow_id = d.workflow_id AND r.kind = 'recv'
         WHERE d.workflow_id = $1 AND d.kind = 'recv_deadline'",
    )
    .bind(id)
    .fetch_one(&pool)
    .await?;
    assert!(waited);
    cleanup(&pool, &name).await
}

#[tokio::test]
async fn signal_does_not_cut_a_sleep_short() -> anyhow::Result<()> {
    let (pool, name) = setup().await?;
    let (registry, _, _) = registry();
    let id = enqueue(&pool, &name, "nap_then_ask", json!(8)).await?;
    let limit = Duration::from_secs(20);

    let worker = Worker::start(&pool, &registry, WorkerConfig::new(&name));
    wait_count(&pool, &name, "ENQUEUED", Some("sleep"), 1, limit).await?;

    let not_before = "SELECT not_before::text FROM workflows WHERE id = $1";
    let first: String = sqlx::query_scalar(not_before)
        .bind(id)
        .fetch_one(&pool)
        .await?;
    signal::send(&pool, id, "approval", json!("early"), &name).await?;
    let second: String = sqlx::query_scalar(not_before)
        .bind(id)
        .fetch_one(&pool)
        .await?;
    assert_eq!(first, second);

    wait_count(&pool, &name, "SUCCESS", None, 1, limit).await?;
    worker.stop().await?;
    assert_eq!(output(&pool, id).await?, json!("early"));
    cleanup(&pool, &name).await
}

#[tokio::test]
async fn signals_racing_the_suspend_are_not_lost() -> anyhow::Result<()> {
    let (pool, name) = setup().await?;
    let (registry, _, _) = registry();
    let mut ids = Vec::new();
    for _ in 0..30 {
        ids.push(enqueue(&pool, &name, "ask", json!(120)).await?);
    }

    let worker = Worker::start(&pool, &registry, WorkerConfig::new(&name));
    let mut sends = JoinSet::new();
    for id in ids {
        let pool = pool.clone();
        sends.spawn(async move {
            tokio::time::sleep(Duration::from_millis(rand::random_range(0..400))).await;
            signal::send(&pool, id, "approval", json!("yes"), &id.to_string()).await
        });
    }
    while let Some(sent) = sends.join_next().await {
        assert!(sent??);
    }

    wait_count(&pool, &name, "SUCCESS", None, 30, Duration::from_secs(30)).await?;
    worker.stop().await?;

    let delivered: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM workflows WHERE queue_name = $1 AND output = '\"yes\"'::jsonb",
    )
    .bind(&name)
    .fetch_one(&pool)
    .await?;
    assert_eq!(delivered, 30);
    cleanup(&pool, &name).await
}

#[tokio::test]
async fn events_can_be_read_while_the_workflow_runs() -> anyhow::Result<()> {
    let (pool, name) = setup().await?;
    let (registry, _, _) = registry();
    let id = enqueue(&pool, &name, "publish", json!(null)).await?;

    let missing: Option<String> =
        signal::get_event(&pool, id, "payment_url", Duration::from_millis(300)).await?;
    assert_eq!(missing, None);

    let worker = Worker::start(&pool, &registry, WorkerConfig::new(&name));
    let url: Option<String> =
        signal::get_event(&pool, id, "payment_url", Duration::from_secs(10)).await?;
    assert_eq!(url.as_deref(), Some("https://pay.example/1"));

    wait_count(&pool, &name, "SUCCESS", None, 1, Duration::from_secs(20)).await?;
    worker.stop().await?;
    cleanup(&pool, &name).await
}

#[tokio::test]
async fn crash_before_commit_leaves_the_message_unread() -> anyhow::Result<()> {
    let (pool, name) = setup().await?;
    let (registry, _, _) = registry();
    let id = enqueue(&pool, &name, "ask", json!(60)).await?;
    signal::send(&pool, id, "approval", json!("yes"), &name).await?;

    let status = tokio::time::timeout(
        Duration::from_secs(30),
        Command::new(std::env::current_exe()?)
            .args(["crash_child", "--exact"])
            .env("CRASH_QUEUE", &name)
            .env("CRASH_AFTER", "durable::recv:approval")
            .kill_on_drop(true)
            .status(),
    )
    .await??;
    assert_eq!(status.signal(), Some(6), "child should die by SIGABRT");

    assert_eq!(consumed(&pool, id).await?, vec![None]);
    let received: i64 =
        sqlx::query_scalar("SELECT count(*) FROM steps WHERE workflow_id = $1 AND kind = 'recv'")
            .bind(id)
            .fetch_one(&pool)
            .await?;
    assert_eq!(received, 0);

    let mut config = WorkerConfig::new(&name);
    config.reap_every = Duration::from_millis(200);
    let worker = Worker::start(&pool, &registry, config);
    wait_count(&pool, &name, "SUCCESS", None, 1, Duration::from_secs(20)).await?;
    worker.stop().await?;

    assert_eq!(output(&pool, id).await?, json!("yes"));
    assert_eq!(consumed(&pool, id).await?, vec![Some(1)]);
    cleanup(&pool, &name).await
}

#[tokio::test]
async fn crash_child() -> anyhow::Result<()> {
    let Ok(name) = std::env::var("CRASH_QUEUE") else {
        return Ok(());
    };
    let (pool, _) = setup().await?;
    let (registry, _, _) = registry();
    let mut config = WorkerConfig::new(name);
    config.lease = Duration::from_secs(2);
    config.heartbeat = Duration::from_millis(500);
    worker::run(pool, registry, config, std::future::pending()).await
}

#[tokio::test]
async fn cli_sends_signals_and_lists_waiting() -> anyhow::Result<()> {
    let (pool, name) = setup().await?;
    let (registry, _, _) = registry();
    let id = enqueue(&pool, &name, "ask", json!(60)).await?;
    let limit = Duration::from_secs(20);

    let worker = Worker::start(&pool, &registry, WorkerConfig::new(&name));
    wait_count(&pool, &name, "ENQUEUED", Some("recv:approval"), 1, limit).await?;

    let cli = async |args: &[&str]| -> anyhow::Result<String> {
        let out = Command::new(env!("CARGO_BIN_EXE_durablegres"))
            .args(args)
            .output()
            .await?;
        anyhow::ensure!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        Ok(String::from_utf8(out.stdout)?)
    };

    let id_text = id.to_string();
    assert!(
        cli(&["list", "--waiting", "--queue", &name])
            .await?
            .contains(&id_text[28..])
    );

    worker.stop().await?;
    let send = ["signal", &id_text, "approval", "\"yes\"", &name];
    assert!(cli(&send).await?.starts_with("sent"));
    assert!(cli(&send).await?.starts_with("duplicate"));

    let worker = Worker::start(&pool, &registry, WorkerConfig::new(&name));
    wait_count(&pool, &name, "SUCCESS", None, 1, limit).await?;
    worker.stop().await?;
    assert_eq!(output(&pool, id).await?, json!("yes"));
    cleanup(&pool, &name).await
}

#[tokio::test]
#[ignore]
async fn two_minute_sleep_with_all_workers_down() -> anyhow::Result<()> {
    let (pool, name) = setup().await?;
    let (registry, before, after) = registry();
    let id = enqueue(&pool, &name, "nap", json!(120)).await?;

    let worker = Worker::start(&pool, &registry, WorkerConfig::new(&name));
    wait_count(
        &pool,
        &name,
        "ENQUEUED",
        Some("sleep"),
        1,
        Duration::from_secs(20),
    )
    .await?;
    worker.stop().await?;
    let first_wake_at = wake_at(&pool, id).await?;

    println!("all workers stopped, waiting 3 minutes");
    tokio::time::sleep(Duration::from_secs(180)).await;

    let restarted = Instant::now();
    let worker = Worker::start(&pool, &registry, WorkerConfig::new(&name));
    wait_count(&pool, &name, "SUCCESS", None, 1, Duration::from_secs(20)).await?;
    worker.stop().await?;

    println!("woke {:?} after restart", restarted.elapsed());
    assert_eq!(before.load(SeqCst), 1);
    assert_eq!(after.load(SeqCst), 1);
    assert_eq!(wake_at(&pool, id).await?, first_wake_at);
    cleanup(&pool, &name).await
}

fn rss_kb() -> anyhow::Result<i64> {
    let status = std::fs::read_to_string("/proc/self/status")?;
    let line = status
        .lines()
        .find_map(|l| l.strip_prefix("VmRSS:"))
        .ok_or_else(|| anyhow::anyhow!("VmRSS missing"))?;
    Ok(line.trim().trim_end_matches("kB").trim().parse()?)
}

#[tokio::test]
#[ignore]
async fn ten_thousand_sleepers_use_flat_memory() -> anyhow::Result<()> {
    const SLEEPERS: i64 = 10_000;
    let secs: u64 = std::env::var("SLEEPERS_SECS")
        .unwrap_or_else(|_| "180".into())
        .parse()?;
    let (pool, name) = setup().await?;
    let (registry, _, _) = registry();

    let mut config = WorkerConfig::new(&name);
    config.concurrency = 50;
    let worker = Worker::start(&pool, &registry, config);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let idle = rss_kb()?;

    sqlx::query(
        "INSERT INTO workflows (id, name, input, status, queue_name, app_version)
         SELECT gen_random_uuid(), 'nap', to_jsonb($1::bigint), 'ENQUEUED', $2, $4
         FROM generate_series(1, $3)",
    )
    .bind(secs as i64)
    .bind(&name)
    .bind(SLEEPERS)
    .bind(durablegres::version::DEFAULT)
    .execute(&pool)
    .await?;

    let start = Instant::now();
    wait_count(
        &pool,
        &name,
        "ENQUEUED",
        Some("sleep"),
        SLEEPERS,
        Duration::from_secs(secs),
    )
    .await?;
    let asleep = rss_kb()?;
    println!(
        "{SLEEPERS} asleep after {:?}; rss idle {idle} kB, asleep {asleep} kB, growth {} kB",
        start.elapsed(),
        asleep - idle
    );
    assert!(
        asleep - idle < 100_000,
        "memory grew by {} kB",
        asleep - idle
    );

    wait_count(
        &pool,
        &name,
        "SUCCESS",
        None,
        SLEEPERS,
        Duration::from_secs(secs + 300),
    )
    .await?;
    worker.stop().await?;
    println!("all {SLEEPERS} woke and finished in {:?}", start.elapsed());

    let steps: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM steps s JOIN workflows w ON w.id = s.workflow_id
         WHERE w.queue_name = $1",
    )
    .bind(&name)
    .fetch_one(&pool)
    .await?;
    assert_eq!(steps, SLEEPERS * 3);
    cleanup(&pool, &name).await
}
