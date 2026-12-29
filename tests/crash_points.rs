#![cfg(feature = "failpoints")]

use std::{
    collections::BTreeSet,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, ensure};
use durablegres::{queue, signal};
use serde_json::{Value, json};
use sqlx::{AssertSqlSafe, PgPool};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
    sync::Semaphore,
    task::JoinSet,
    time::Instant,
};
use uuid::Uuid;

const WORKER: &str = env!("CARGO_BIN_EXE_crash-worker");
const PARALLEL: usize = 4;
const WORKERS: usize = 3;
const PAUSE: Duration = Duration::from_secs(3);
const HITS: [u32; 3] = [1, 2, 3];
const FAILPOINTS: [&str; 11] = [
    "claim.after_commit",
    "start.after_commit",
    "heartbeat.before",
    "step.before_run",
    "step.after_run_before_checkpoint",
    "checkpoint.after_commit_before_return",
    "sleep.after_record_before_suspend",
    "recv.after_consume_before_commit",
    "child.after_insert_before_record",
    "saga.after_compensation_run",
    "complete.before_status",
];

#[derive(Clone, Copy, Debug)]
enum Scenario {
    Order,
    Direct,
    Approval,
    Trip,
    Fanout,
}

const SCENARIOS: [Scenario; 5] = [
    Scenario::Order,
    Scenario::Direct,
    Scenario::Approval,
    Scenario::Trip,
    Scenario::Fanout,
];

type Journal = &'static [(&'static str, &'static str)];

impl Scenario {
    fn name(self) -> &'static str {
        match self {
            Self::Order => "order",
            Self::Direct => "direct",
            Self::Approval => "approval",
            Self::Trip => "trip",
            Self::Fanout => "fanout",
        }
    }

    fn service(self) -> Option<(&'static str, &'static str)> {
        match self {
            Self::Order | Self::Direct => Some(("fake-payments", "PAYMENTS_URL")),
            Self::Trip | Self::Fanout => Some(("fake-travel", "TRAVEL_URL")),
            Self::Approval => None,
        }
    }

    fn workflows(self) -> Vec<(&'static str, &'static str, Journal)> {
        match self {
            Self::Order | Self::Direct => vec![(
                self.name(),
                "SUCCESS",
                &[
                    ("reserve_inventory", "step"),
                    ("charge_card", "step"),
                    ("record_order", "tx"),
                    ("send_email", "step"),
                ],
            )],
            Self::Approval => vec![(
                "approval",
                "SUCCESS",
                &[
                    ("request_approval", "step"),
                    ("durable::sleep", "sleep"),
                    ("durable::recv:approval", "recv_deadline"),
                    ("durable::recv:approval", "recv"),
                    ("apply_decision", "step"),
                ],
            )],
            Self::Trip => vec![(
                "trip",
                "ERROR",
                &[
                    ("book_flight", "step"),
                    ("book_hotel", "step"),
                    ("book_car", "step"),
                    ("compensate:book_car", "compensate"),
                    ("compensate:book_hotel", "compensate"),
                    ("compensate:book_flight", "compensate"),
                ],
            )],
            Self::Fanout => {
                let parent: Journal = &[
                    ("durable::child:leg", "child"),
                    ("durable::child:leg", "child"),
                    ("durable::child:leg", "child"),
                    ("durable::recv:__child_done:*", "recv_deadline"),
                    ("durable::recv:__child_done:*", "recv"),
                    ("durable::recv:__child_done:*", "recv_deadline"),
                    ("durable::recv:__child_done:*", "recv"),
                    ("durable::recv:__child_done:*", "recv_deadline"),
                    ("durable::recv:__child_done:*", "recv"),
                ];
                let leg: Journal = &[("book_leg", "step")];
                let mut all = vec![("fanout", "SUCCESS", parent)];
                all.extend([("leg", "SUCCESS", leg); 3]);
                all
            }
        }
    }

    fn messages(self) -> i64 {
        match self {
            Self::Approval => 1,
            Self::Fanout => 3,
            _ => 0,
        }
    }
}

#[derive(Default)]
struct Chaos {
    kills: u32,
    pauses: u32,
    reaped: usize,
    fenced: usize,
}

async fn send_signal(signal: &str, pid: u32) -> anyhow::Result<()> {
    let status = Command::new("kill")
        .args([signal, &pid.to_string()])
        .status()
        .await?;
    ensure!(status.success(), "kill {signal} failed");
    Ok(())
}

struct Env {
    pool: PgPool,
    url: String,
    service: Option<(&'static str, String, Child)>,
    log: PathBuf,
    start: Option<Uuid>,
}

impl Env {
    fn worker(&self, failpoints: Option<&str>) -> anyhow::Result<Child> {
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log)?;
        let mut command = Command::new(WORKER);
        command
            .env("DATABASE_URL", &self.url)
            .env_remove("FAILPOINTS")
            .env_remove("CRASH_AFTER")
            .env_remove("START_ID")
            .stdout(log.try_clone()?)
            .stderr(log)
            .kill_on_drop(true);
        if let Some((variable, address, _)) = &self.service {
            command.env(variable, address);
        }
        if let Some(id) = self.start {
            command.env("START_ID", id.to_string());
        }
        if let Some(failpoints) = failpoints {
            command.env("FAILPOINTS", failpoints);
        }
        Ok(command.spawn()?)
    }

    async fn settled(&self, scenario: Scenario, id: Uuid) -> anyhow::Result<bool> {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM workflows
             WHERE id = $1 AND wait_reason = 'recv:approval')",
        )
        .bind(id)
        .fetch_one(&self.pool)
        .await?;
        if waiting {
            signal::send(&self.pool, id, "approval", json!("yes"), "approve").await?;
        }

        let (total, open): (i64, i64) = sqlx::query_as(
            "SELECT count(*),
                    count(*) FILTER (WHERE status IN ('ENQUEUED', 'RUNNING'))
             FROM workflows",
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(total == scenario.workflows().len() as i64 && open == 0)
    }

    async fn settle(
        &self,
        scenario: Scenario,
        id: Uuid,
        workers: &mut [Child],
    ) -> anyhow::Result<bool> {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            for worker in workers.iter_mut() {
                if let Some(status) = worker.try_wait()? {
                    ensure!(status.signal() == Some(6), "worker exited with {status}");
                    return Ok(false);
                }
            }
            if self.settled(scenario, id).await? {
                return Ok(true);
            }
            ensure!(Instant::now() < deadline, "I1: workflows did not settle");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn disturb(
        &self,
        scenario: Scenario,
        id: Uuid,
        workers: &mut [Child],
        chaos: &mut Chaos,
    ) -> anyhow::Result<()> {
        for _ in 0..rand::random_range(1..=8) {
            let next = Instant::now() + Duration::from_millis(rand::random_range(50..=1200));
            while Instant::now() < next {
                if self.settled(scenario, id).await? {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }

            let worker = &mut workers[rand::random_range(0..WORKERS)];
            if let Some(status) = worker.try_wait()? {
                anyhow::bail!("worker exited on its own with {status}");
            }
            if rand::random_range(0..4) == 0 {
                let pid = worker.id().context("no pid")?;
                send_signal("-STOP", pid).await?;
                tokio::time::sleep(PAUSE).await;
                send_signal("-CONT", pid).await?;
                chaos.pauses += 1;
            } else {
                worker.kill().await?;
                *worker = self.worker(None)?;
                chaos.kills += 1;
            }
        }
        Ok(())
    }

    async fn stats(&self) -> anyhow::Result<Value> {
        let (_, address, _) = self.service.as_ref().context("no fake service")?;
        Ok(reqwest::get(format!("{address}/stats"))
            .await?
            .json()
            .await?)
    }

    async fn count(&self, sql: &'static str) -> anyhow::Result<i64> {
        Ok(sqlx::query_scalar(sql).fetch_one(&self.pool).await?)
    }

    async fn check(&self, scenario: Scenario) -> anyhow::Result<()> {
        let expected = scenario.workflows();
        let rows: Vec<(Uuid, String, String, Option<String>)> = sqlx::query_as(
            "SELECT id, name, status, error FROM workflows ORDER BY parent_id NULLS FIRST",
        )
        .fetch_all(&self.pool)
        .await?;
        ensure!(rows.len() == expected.len(), "I1: {} workflows", rows.len());

        for ((id, name, status, error), (want_name, want_status, journal)) in
            rows.into_iter().zip(expected)
        {
            ensure!(name == want_name, "I1: unexpected workflow {name}");
            ensure!(status == want_status, "I1: {name} is {status}: {error:?}");
            if status == "ERROR" {
                ensure!(
                    error
                        .as_deref()
                        .is_some_and(|e| e.starts_with("compensated:")),
                    "I4: {error:?}"
                );
            }

            let steps: Vec<(i32, String, String)> = sqlx::query_as(
                "SELECT step_id, name, kind FROM steps WHERE workflow_id = $1 ORDER BY step_id",
            )
            .bind(id)
            .fetch_all(&self.pool)
            .await?;
            let matches = steps.len() == journal.len()
                && steps.iter().zip(journal).enumerate().all(
                    |(position, ((step_id, name, kind), (want, want_kind)))| {
                        let named = match want.strip_suffix('*') {
                            Some(prefix) => name.starts_with(prefix),
                            None => name == want,
                        };
                        *step_id == position as i32 && named && kind == want_kind
                    },
                );
            ensure!(matches, "I2: journal of {name} is {steps:?}");
        }

        match scenario {
            Scenario::Order | Scenario::Direct => {
                let stats = self.stats().await?;
                ensure!(
                    stats["total_charges"] == 1 && stats["charges"][0]["completed"] == true,
                    "I3: {stats}"
                );
                let entries = self.count("SELECT count(*) FROM ledger").await?;
                ensure!(entries == 1, "I3: {entries} ledger entries");
            }
            Scenario::Trip | Scenario::Fanout => {
                let stats = self.stats().await?;
                let bookings = stats["bookings"].as_array().context("no bookings")?;
                ensure!(bookings.len() == 3, "I3: {stats}");
                let undone = matches!(scenario, Scenario::Trip);
                for booking in bookings {
                    let booked = booking["booked"] == true;
                    ensure!(booked == (booking["service"] != "cars"), "I3: {booking}");
                    ensure!(booking["cancelled"] == undone, "I4: {booking}");
                    ensure!(
                        booking["cancels_applied"] == i32::from(undone && booked),
                        "I4: {booking}"
                    );
                }
            }
            Scenario::Approval => {}
        }

        let consumed = self
            .count(
                "SELECT count(*) FROM notifications n
                 JOIN steps s ON s.workflow_id = n.workflow_id
                  AND s.step_id = n.consumed_by_step
                  AND s.kind = 'recv' AND s.output = n.payload",
            )
            .await?;
        let sent = self.count("SELECT count(*) FROM notifications").await?;
        ensure!(
            sent == scenario.messages() && consumed == sent,
            "I5: {sent} sent, {consumed} consumed correctly"
        );
        let shared = self
            .count(
                "SELECT count(*) FROM (SELECT 1 FROM notifications
                 GROUP BY workflow_id, consumed_by_step HAVING count(*) > 1) d",
            )
            .await?;
        ensure!(shared == 0, "I5: two messages consumed by one step");

        let audited = self.count("SELECT count(*) FROM write_audit").await?;
        let stale = self
            .count(
                "SELECT count(*) FROM write_audit
                 WHERE writer_epoch IS DISTINCT FROM workflow_epoch",
            )
            .await?;
        ensure!(
            audited > 0 && stale == 0,
            "I6: {stale} stale of {audited} writes"
        );
        Ok(())
    }
}

async fn start_service(binary: &str, url: &str) -> anyhow::Result<(Child, String)> {
    let path = Path::new(WORKER).with_file_name(binary);
    let mut child = Command::new(path)
        .env("DATABASE_URL", url)
        .env("PORT", "0")
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(child.stdout.take().context("no stdout")?).lines();
    let line = lines.next_line().await?.context("service did not start")?;
    let address = line.split_whitespace().last().context("no address")?;
    Ok((child, address.to_string()))
}

async fn prepare(
    base: &str,
    database: &str,
    log: PathBuf,
    scenario: Scenario,
) -> anyhow::Result<(Env, Uuid)> {
    let url = format!("{}/{database}", base.rsplit_once('/').context("bad url")?.0);
    let pool = durablegres::connect(&url).await?;
    sqlx::raw_sql(include_str!("crash/audit.sql"))
        .execute(&pool)
        .await?;

    let service = match scenario.service() {
        Some((binary, variable)) => {
            let (child, address) = start_service(binary, &url).await?;
            Some((variable, address, child))
        }
        None => None,
    };
    let start = matches!(scenario, Scenario::Direct).then(Uuid::new_v4);
    let env = Env {
        pool,
        url,
        service,
        log,
        start,
    };
    if let Some(id) = start {
        return Ok((env, id));
    }

    let id = queue::enqueue(
        &env.pool,
        "crash",
        scenario.name(),
        Value::Null,
        Default::default(),
    )
    .await?;
    Ok((env, id))
}

async fn run_case(
    base: &str,
    database: &str,
    log: PathBuf,
    failpoint: &str,
    scenario: Scenario,
    hit: u32,
) -> anyhow::Result<bool> {
    let (env, id) = prepare(base, database, log, scenario).await?;
    let spec = match hit {
        1 => format!("{failpoint}=1*return"),
        n => format!("{failpoint}={}*off->1*return", n - 1),
    };
    let mut worker = [env.worker(Some(&spec))?];
    let fired = !env.settle(scenario, id, &mut worker).await?;
    if fired {
        worker = [env.worker(None)?];
        ensure!(
            env.settle(scenario, id, &mut worker).await?,
            "worker died again after restart"
        );
    }
    worker[0].kill().await?;

    env.check(scenario).await?;
    env.pool.close().await;
    Ok(fired)
}

async fn run_chaos(
    base: &str,
    database: &str,
    log: PathBuf,
    scenario: Scenario,
) -> anyhow::Result<Chaos> {
    let (env, id) = prepare(base, database, log, scenario).await?;
    let mut workers = Vec::new();
    for _ in 0..WORKERS {
        workers.push(env.worker(None)?);
    }

    let mut chaos = Chaos::default();
    env.disturb(scenario, id, &mut workers, &mut chaos).await?;
    ensure!(
        env.settle(scenario, id, &mut workers).await?,
        "worker aborted on its own"
    );
    for worker in &mut workers {
        worker.kill().await?;
    }

    env.check(scenario).await?;
    env.pool.close().await;

    let log = std::fs::read_to_string(&env.log)?;
    chaos.reaped = log.matches("reaped expired leases").count();
    chaos.fenced = log.matches("fenced").count();
    Ok(chaos)
}

async fn isolated<T>(
    admin: PgPool,
    database: String,
    case: impl Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<anyhow::Result<T>> {
    sqlx::query(AssertSqlSafe(format!("CREATE DATABASE {database}")))
        .execute(&admin)
        .await?;
    let result = case.await;
    sqlx::query(AssertSqlSafe(format!(
        "DROP DATABASE {database} WITH (FORCE)"
    )))
    .execute(&admin)
    .await?;
    Ok(result)
}

async fn setup() -> anyhow::Result<(String, PgPool, String)> {
    let built = Command::new(env!("CARGO"))
        .args(["build", "-q", "-p", "fake-payments", "-p", "fake-travel"])
        .status()
        .await?;
    ensure!(built.success(), "could not build the fake services");

    let base = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost:5432/postgres".into());
    let admin = PgPool::connect(&base).await?;
    let run = Uuid::new_v4().simple().to_string()[..8].to_string();
    Ok((base, admin, run))
}

fn log_path(database: &str) -> PathBuf {
    Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{database}.log"))
}

#[tokio::test(flavor = "multi_thread")]
async fn every_crash_point_keeps_the_invariants() -> anyhow::Result<()> {
    let (base, admin, run) = setup().await?;
    let filter = std::env::var("CRASH_FILTER").unwrap_or_default();
    let slots = Arc::new(Semaphore::new(PARALLEL));
    let mut cases = JoinSet::new();
    let mut number = 0;

    for failpoint in FAILPOINTS {
        for scenario in SCENARIOS {
            for hit in HITS {
                let label = format!("{failpoint} {} {hit}", scenario.name());
                if !label.contains(&filter) {
                    continue;
                }
                number += 1;
                let database = format!("crash_{run}_{number}");
                let log = log_path(&database);
                let (base, admin, slots) = (base.clone(), admin.clone(), slots.clone());

                cases.spawn(async move {
                    let _slot = slots.acquire_owned().await?;
                    let case = run_case(&base, &database, log.clone(), failpoint, scenario, hit);
                    let result = isolated(admin, database.clone(), case).await?;
                    if result.is_ok() {
                        let _ = std::fs::remove_file(&log);
                    }
                    anyhow::Ok((label, failpoint, result, log))
                });
            }
        }
    }

    let mut reached = BTreeSet::new();
    let mut failures = Vec::new();
    while let Some(case) = cases.join_next().await {
        let (label, failpoint, result, log) = case??;
        match result {
            Ok(true) => {
                reached.insert(failpoint);
                println!("pass       {label}");
            }
            Ok(false) => println!("not hit    {label}"),
            Err(e) => {
                println!("FAIL       {label}: {e:#}");
                failures.push(format!("{label}: {e:#} (log: {})", log.display()));
            }
        }
    }

    ensure!(number > 0, "CRASH_FILTER matched no case");
    ensure!(failures.is_empty(), "{}", failures.join("\n"));
    if filter.is_empty() {
        let missed: Vec<_> = FAILPOINTS
            .iter()
            .filter(|f| !reached.contains(*f))
            .collect();
        ensure!(missed.is_empty(), "never reached: {missed:?}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn random_kills_keep_the_invariants() -> anyhow::Result<()> {
    let (base, admin, run) = setup().await?;
    let runs: usize = std::env::var("CHAOS_RUNS")
        .unwrap_or_else(|_| "1000".into())
        .parse()?;
    let slots = Arc::new(Semaphore::new(PARALLEL));
    let mut cases = JoinSet::new();

    for number in 0..runs {
        let scenario = SCENARIOS[number % SCENARIOS.len()];
        let database = format!("chaos_{run}_{number}");
        let log = log_path(&database);
        let (base, admin, slots) = (base.clone(), admin.clone(), slots.clone());

        cases.spawn(async move {
            let _slot = slots.acquire_owned().await?;
            let case = run_chaos(&base, &database, log.clone(), scenario);
            let result = isolated(admin, database.clone(), case).await?;
            if result.is_ok() {
                let _ = std::fs::remove_file(&log);
            }
            anyhow::Ok((number, scenario, result, log))
        });
    }

    let mut totals = [(0, 0); SCENARIOS.len()];
    let mut chaos = Chaos::default();
    let mut failures = Vec::new();
    while let Some(case) = cases.join_next().await {
        let (number, scenario, result, log) = case??;
        let total = &mut totals[scenario as usize];
        total.0 += 1;
        match result {
            Ok(one) => {
                total.1 += 1;
                chaos.kills += one.kills;
                chaos.pauses += one.pauses;
                chaos.reaped += one.reaped;
                chaos.fenced += one.fenced;
            }
            Err(e) => {
                let failure = format!(
                    "run {number} {}: {e:#} (log: {})",
                    scenario.name(),
                    log.display()
                );
                println!("FAIL {failure}");
                failures.push(failure);
            }
        }
        let done: usize = totals.iter().map(|(ran, _)| ran).sum();
        if done.is_multiple_of(100) {
            println!("{done}/{runs} runs done");
        }
    }

    for (scenario, (ran, passed)) in SCENARIOS.iter().zip(totals) {
        println!("{:<10} {passed}/{ran} passed", scenario.name());
    }
    println!(
        "{} kills, {} pauses, {} lease reaps, {} fenced log lines",
        chaos.kills, chaos.pauses, chaos.reaped, chaos.fenced
    );
    ensure!(failures.is_empty(), "{} runs failed", failures.len());
    Ok(())
}
