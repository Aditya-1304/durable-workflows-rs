use std::{sync::Arc, time::Duration};

use durablegres::{
    ctx::WorkflowCtx,
    failpoint::FailScenario,
    queue::EnqueueOptions,
    registry::Registry,
    retry::{StepOptions, permanent},
    saga::Saga,
    worker::{Worker, WorkerConfig},
};
use serde_json::{Value, json};

async fn post(url: String, key: String, body: Value) -> anyhow::Result<()> {
    let response = reqwest::Client::new()
        .post(&url)
        .header("Idempotency-Key", key)
        .json(&body)
        .send()
        .await?;
    let status = response.status();
    if status.is_success() {
        Ok(())
    } else if status.is_client_error() && status != reqwest::StatusCode::CONFLICT {
        Err(permanent(format!("{url} rejected: {status}")))
    } else {
        anyhow::bail!("{url} failed: {status}")
    }
}

fn travel(path: &str) -> anyhow::Result<String> {
    Ok(format!("{}/{path}", std::env::var("TRAVEL_URL")?))
}

async fn pause() -> anyhow::Result<()> {
    tokio::time::sleep(Duration::from_millis(300)).await;
    Ok(())
}

async fn order(ctx: &mut WorkflowCtx) -> anyhow::Result<()> {
    ctx.step("reserve_inventory", pause).await?;
    ctx.step_with_key_options("charge_card", StepOptions::retries(5), |key| async move {
        let url = format!("{}/charge", std::env::var("PAYMENTS_URL")?);
        post(url, key, json!({ "amount_cents": 4999 })).await
    })
    .await?;
    ctx.tx_step("record_order", |conn| {
        Box::pin(async move {
            sqlx::query("INSERT INTO ledger (entry) VALUES ('order')")
                .execute(conn)
                .await?;
            Ok(())
        })
    })
    .await?;
    ctx.step("send_email", pause).await
}

async fn approval(ctx: &mut WorkflowCtx) -> anyhow::Result<()> {
    ctx.step("request_approval", pause).await?;
    ctx.sleep(Duration::from_secs(6)).await?;
    let decision: Option<String> = ctx.recv("approval", Duration::from_secs(60)).await?;
    anyhow::ensure!(decision.as_deref() == Some("yes"), "not approved");
    ctx.step("apply_decision", pause).await
}

async fn book(service: &'static str, key: String) -> anyhow::Result<()> {
    pause().await?;
    let query = if service == "cars" {
        "?fail=always"
    } else {
        ""
    };
    post(travel(&format!("{service}/book{query}"))?, key, Value::Null).await
}

async fn cancel(service: &'static str, key: String) -> anyhow::Result<()> {
    pause().await?;
    post(travel(&format!("{service}/cancel"))?, key, Value::Null).await
}

async fn book_all(ctx: &mut WorkflowCtx, saga: &mut Saga<'static>) -> anyhow::Result<()> {
    for (step, service) in [
        ("book_flight", "flights"),
        ("book_hotel", "hotels"),
        ("book_car", "cars"),
    ] {
        ctx.saga_step(
            saga,
            step,
            |key| book(service, key),
            move |key| cancel(service, key),
        )
        .await?;
    }
    Ok(())
}

async fn trip(ctx: &mut WorkflowCtx) -> anyhow::Result<()> {
    let mut saga = Saga::new();
    if let Err(e) = book_all(ctx, &mut saga).await {
        return saga.compensate(ctx, e).await;
    }
    Ok(())
}

async fn leg(ctx: &mut WorkflowCtx) -> anyhow::Result<()> {
    ctx.step_with_key("book_leg", |key| book("flights", key))
        .await
}

async fn fanout(ctx: &mut WorkflowCtx) -> anyhow::Result<()> {
    let mut children = Vec::new();
    for _ in 0..3 {
        children.push(ctx.start_child("leg", &Value::Null).await?);
    }
    for child in &children {
        child.result::<()>(ctx).await?;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _scenario = FailScenario::setup();
    tracing_subscriber::fmt::init();
    let pool = durablegres::connect(&std::env::var("DATABASE_URL")?).await?;

    let mut registry = Registry::new();
    registry.register("order", |ctx, _: Value| Box::pin(order(ctx)));
    registry.register("direct", |ctx, _: Value| Box::pin(order(ctx)));
    registry.register("approval", |ctx, _: Value| Box::pin(approval(ctx)));
    registry.register("trip", |ctx, _: Value| Box::pin(trip(ctx)));
    registry.register("leg", |ctx, _: Value| Box::pin(leg(ctx)));
    registry.register("fanout", |ctx, _: Value| Box::pin(fanout(ctx)));

    let mut config = WorkerConfig::new("crash");
    config.lease = Duration::from_secs(2);
    config.heartbeat = Duration::from_millis(200);
    config.reap_every = Duration::from_millis(200);
    let worker = Worker::new(pool, Arc::new(registry), config)?;
    let start = async {
        if let Ok(id) = std::env::var("START_ID") {
            let opts = EnqueueOptions {
                id: Some(id.parse()?),
                ..Default::default()
            };
            worker.start("direct", Value::Null, opts).await?;
        }
        anyhow::Ok(())
    };
    tokio::try_join!(worker.run(std::future::pending()), start)?;
    Ok(())
}
