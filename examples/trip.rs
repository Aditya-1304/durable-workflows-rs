use std::{sync::Arc, time::Duration};

use durablegres::{
    ctx::WorkflowCtx,
    executor, queue,
    registry::Registry,
    retry::permanent,
    saga::Saga,
    worker::{self, WorkerConfig},
};

const SERVICES: &str = "http://127.0.0.1:4001";

async fn post(path: String, key: String) -> anyhow::Result<()> {
    let response = reqwest::Client::new()
        .post(format!("{SERVICES}/{path}"))
        .header("Idempotency-Key", key)
        .send()
        .await?;
    let status = response.status();
    if status.is_success() {
        Ok(())
    } else if status.is_client_error() {
        Err(permanent(format!("{path} rejected: {status}")))
    } else {
        anyhow::bail!("{path} failed: {status}")
    }
}

async fn book(service: &'static str, key: String, failing: String) -> anyhow::Result<()> {
    println!(">>> book {service}");
    let query = if service == failing {
        "?fail=always"
    } else {
        ""
    };
    post(format!("{service}/book{query}"), key).await
}

async fn cancel(service: &'static str, key: String) -> anyhow::Result<()> {
    println!(">>> cancel {service}");
    post(format!("{service}/cancel"), key).await
}

async fn book_all(
    ctx: &mut WorkflowCtx,
    saga: &mut Saga<'static>,
    failing: &str,
) -> anyhow::Result<()> {
    for (step, service) in [
        ("book_flight", "flights"),
        ("book_hotel", "hotels"),
        ("book_car", "cars"),
    ] {
        ctx.saga_step(
            saga,
            step,
            |key| book(service, key, failing.to_string()),
            move |key| cancel(service, key),
        )
        .await?;
    }
    Ok(())
}

async fn trip(ctx: &mut WorkflowCtx, failing: String) -> anyhow::Result<()> {
    let mut saga = Saga::new();
    if let Err(e) = book_all(ctx, &mut saga, &failing).await {
        return saga.compensate(ctx, e).await;
    }
    Ok(())
}

async fn leg(ctx: &mut WorkflowCtx, n: u32) -> anyhow::Result<u32> {
    ctx.step_with_key("book_leg", |key| async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        post("flights/book".to_string(), key).await?;
        Ok(n)
    })
    .await
}

async fn fanout(ctx: &mut WorkflowCtx, count: u32) -> anyhow::Result<usize> {
    let mut children = Vec::new();
    for n in 0..count {
        children.push(ctx.start_child("leg", &n).await?);
    }
    let mut results = Vec::new();
    for child in &children {
        results.push(child.result::<u32>(ctx).await?);
    }
    Ok(results.len())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost:5432/postgres".to_string());
    let pool = durablegres::connect(&url).await?;

    let mut registry = Registry::new();
    registry.register("trip", |ctx, failing: String| Box::pin(trip(ctx, failing)));
    registry.register("leg", |ctx, n: u32| Box::pin(leg(ctx, n)));
    registry.register("fanout", |ctx, count: u32| Box::pin(fanout(ctx, count)));

    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();

    match args.as_slice() {
        ["start", rest @ ..] => {
            let failing = rest.first().copied().unwrap_or("none");
            let id = executor::start_workflow(&pool, &registry, "trip", failing.into()).await?;
            println!("workflow {id} done");
        }
        ["recover"] => executor::recover(&pool, &registry).await?,
        ["fanout"] => {
            let id =
                queue::enqueue(&pool, "travel", "fanout", 50.into(), Default::default()).await?;
            println!("enqueued {id}");
        }
        ["work"] => {
            let mut config = WorkerConfig::new("travel");
            config.lease = Duration::from_secs(3);
            config.heartbeat = Duration::from_secs(1);
            config.reap_every = Duration::from_secs(1);
            worker::run(pool, Arc::new(registry), config, async {
                let _ = tokio::signal::ctrl_c().await;
            })
            .await?;
        }
        _ => eprintln!("usage: trip <start [flights|hotels|cars]|recover|fanout|work>"),
    }
    Ok(())
}
