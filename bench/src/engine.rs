use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use dbos::{
    Client, ClientConfig, ClientConnection, ClientDatabase, Config, DBOS, EnqueueOptions,
    QueueConflict, QueueOptions, StartOptions, WorkflowRef,
};
use durablegres::{
    ctx::WorkflowCtx,
    queue,
    registry::Registry,
    worker::{Worker, WorkerConfig},
};
use hdrhistogram::Histogram;
use serde_json::Value;
use sqlx::PgPool;
use tokio::{sync::oneshot, task::JoinHandle};
use uuid::Uuid;

const QUEUE: &str = "bench";
const WORKFLOW: &str = "noop";

pub type Latencies = Arc<Mutex<Histogram<u64>>>;

pub struct Settings {
    pub url: String,
    pub concurrency: usize,
    pub claim_batch: usize,
    pub write_batch: Option<usize>,
    pub pool_size: u32,
    pub poll: Option<Duration>,
    pub workers: u32,
    pub enqueue_pool: u32,
    pub payload: usize,
}

pub enum Engine {
    Durable {
        generator: PgPool,
        direct: Option<Worker>,
        stop: oneshot::Sender<()>,
        task: JoinHandle<anyhow::Result<()>>,
    },
    DbosQueue {
        client: Client,
        dbos: DBOS,
    },
    DbosDirect {
        workflow: WorkflowRef<Value, ()>,
        dbos: DBOS,
    },
}

pub struct Tables {
    pub open: &'static str,
    pub finished: &'static str,
    pub steps: &'static str,
}

const DURABLE_TABLES: Tables = Tables {
    open: "SELECT count(*) FROM workflows WHERE status IN ('ENQUEUED', 'RUNNING')",
    finished: "SELECT id::text, EXTRACT(EPOCH FROM updated_at)::float8 FROM workflows
               WHERE status = 'SUCCESS'",
    steps: "SELECT count(*) FROM steps",
};

const DBOS_TABLES: Tables = Tables {
    open: "SELECT count(*) FROM dbos.workflow_status WHERE status IN ('ENQUEUED', 'PENDING')",
    finished: "SELECT workflow_uuid, completed_at / 1000.0::float8 FROM dbos.workflow_status
               WHERE status = 'SUCCESS'",
    steps: "SELECT count(*) FROM dbos.operation_outputs",
};

fn record(input: &Value, started: Instant, latencies: &Latencies) {
    if input["measured"] == true {
        let elapsed = started.elapsed().as_micros() as u64;
        latencies.lock().unwrap().record(elapsed).unwrap();
    }
}

fn step_count(input: &Value) -> u64 {
    input["steps"].as_u64().unwrap_or(1)
}

async fn durable_noop(
    ctx: &mut WorkflowCtx,
    input: Value,
    latencies: Latencies,
) -> anyhow::Result<()> {
    for _ in 0..step_count(&input) {
        let started = Instant::now();
        let output = &input["data"];
        ctx.step("noop", || async { Ok(output.clone()) }).await?;
        record(&input, started, &latencies);
    }
    Ok(())
}

async fn dbos_noop(input: Value, latencies: Latencies) -> dbos::Result<()> {
    for _ in 0..step_count(&input) {
        let started = Instant::now();
        let output = &input["data"];
        dbos::step("noop", || async { Ok(output.clone()) }).await?;
        record(&input, started, &latencies);
    }
    Ok(())
}

impl Engine {
    pub async fn start(
        name: &str,
        settings: &Settings,
        latencies: Latencies,
    ) -> anyhow::Result<Self> {
        match name {
            "durable" => Self::durable(settings, latencies, false).await,
            "durable-direct" => Self::durable(settings, latencies, true).await,
            "dbos-default" => Self::dbos_queue(settings, latencies, QueueOptions::default()).await,
            "dbos" | "dbos-1ms" => {
                let fallback = if name == "dbos" { 10 } else { 1 };
                let options = QueueOptions {
                    worker_concurrency: Some(settings.concurrency as i32),
                    polling_interval: settings.poll.unwrap_or(Duration::from_millis(fallback)),
                    ..Default::default()
                };
                Self::dbos_queue(settings, latencies, options).await
            }
            "dbos-direct" => {
                let connections = settings.pool_size + 1 + settings.enqueue_pool;
                let (dbos, workflow) = launch(settings, connections, latencies).await?;
                Ok(Self::DbosDirect { workflow, dbos })
            }
            other => anyhow::bail!("unknown engine {other}"),
        }
    }

    async fn durable(
        settings: &Settings,
        latencies: Latencies,
        direct: bool,
    ) -> anyhow::Result<Self> {
        let connections = settings.pool_size + if direct { settings.enqueue_pool } else { 0 };
        let options = durablegres::pool_options().max_connections(connections);
        let pool = durablegres::connect_with(&settings.url, options).await?;
        let generator = durablegres::pool_options()
            .max_connections(settings.enqueue_pool)
            .connect(&settings.url)
            .await?;

        let mut registry = Registry::new();
        registry.register(WORKFLOW, move |ctx, input: Value| {
            Box::pin(durable_noop(ctx, input, latencies.clone()))
        });

        let mut config = WorkerConfig::new(QUEUE);
        config.concurrency = settings.concurrency;
        config.claim_batch = settings.claim_batch;
        if let Some(write_batch) = settings.write_batch {
            config.write_batch = write_batch;
        }
        if let Some(poll) = settings.poll {
            config.poll_min = poll;
        }
        let (stop, stopped) = oneshot::channel();
        let worker = Worker::new(pool, Arc::new(registry), config)?;
        let running = worker.clone();
        let task = tokio::spawn(async move {
            running
                .run(async {
                    let _ = stopped.await;
                })
                .await
        });
        Ok(Self::Durable {
            generator,
            direct: direct.then_some(worker),
            stop,
            task,
        })
    }

    async fn dbos_queue(
        settings: &Settings,
        latencies: Latencies,
        options: QueueOptions,
    ) -> anyhow::Result<Self> {
        let (dbos, _) = launch(settings, settings.pool_size + 1, latencies).await?;
        dbos.register_queue(QUEUE, options, QueueConflict::AlwaysUpdate)
            .await?;

        let mut database = ClientDatabase::new(&settings.url);
        database.max_connections = settings.enqueue_pool;
        let mut config = ClientConfig::new(&settings.url);
        config.app_name = Some("bench".to_string());
        config.connection = ClientConnection::Database(database);
        let client = Client::connect(config).await?;
        Ok(Self::DbosQueue { client, dbos })
    }

    pub fn tables(&self) -> &'static Tables {
        match self {
            Self::Durable { .. } => &DURABLE_TABLES,
            _ => &DBOS_TABLES,
        }
    }

    pub async fn submit(&self, id: Uuid, input: Value) -> anyhow::Result<()> {
        match self {
            Self::Durable {
                generator, direct, ..
            } => {
                let options = queue::EnqueueOptions {
                    id: Some(id),
                    ..Default::default()
                };
                match direct {
                    Some(worker) => worker.start(WORKFLOW, input, options).await?,
                    None => queue::enqueue(generator, QUEUE, WORKFLOW, input, options).await?,
                };
            }
            Self::DbosQueue { client, .. } => {
                let id = id.to_string();
                let mut options = EnqueueOptions::new(QUEUE);
                options.workflow_id = Some(&id);
                client
                    .enqueue_with::<_, (), dbos::EngineOnly>(WORKFLOW, input, options)
                    .await?;
            }
            Self::DbosDirect { workflow, .. } => {
                let id = id.to_string();
                let options = StartOptions {
                    workflow_id: Some(&id),
                    ..Default::default()
                };
                workflow.start_with(input, options).await?;
            }
        }
        Ok(())
    }

    pub async fn stop(self) -> anyhow::Result<()> {
        match self {
            Self::Durable { stop, task, .. } => {
                let _ = stop.send(());
                task.await??;
            }
            Self::DbosQueue { dbos, .. } | Self::DbosDirect { dbos, .. } => dbos.shutdown().await,
        }
        Ok(())
    }
}

async fn launch(
    settings: &Settings,
    connections: u32,
    latencies: Latencies,
) -> anyhow::Result<(DBOS, WorkflowRef<Value, ()>)> {
    let mut config = Config::new("bench", &settings.url);
    config.app_version = Some("bench".to_string());
    config.executor_id = Some(Uuid::new_v4().to_string());
    config.max_connections = connections;
    let dbos = DBOS::new(config);
    let workflow = dbos.register_workflow(WORKFLOW, move |input: Value| {
        dbos_noop(input, latencies.clone())
    })?;
    dbos.launch().await?;
    Ok((dbos, workflow))
}
