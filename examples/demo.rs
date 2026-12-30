use std::{sync::Arc, time::Duration};

use durablegres::{
    ctx::WorkflowCtx,
    queue,
    registry::Registry,
    worker::{self, WorkerConfig},
};
use serde_json::{Value, json};
use sqlx::PgPool;

const STEPS: [(&str, &str); 5] = [
    ("reserve_stock", "shelf B4"),
    ("charge_card", "payment ch_1042"),
    ("pack_order", "box 7"),
    ("ship_order", "tracking 1Z999"),
    ("send_email", "delivered"),
];

async fn order(ctx: &mut WorkflowCtx, _: Value) -> anyhow::Result<String> {
    for (name, result) in STEPS {
        ctx.step(name, || async move {
            println!("  ... {name}");
            tokio::time::sleep(Duration::from_millis(1200)).await;
            println!("  \x1b[32mok\x1b[0m  {name}");
            Ok(result.to_string())
        })
        .await?;
    }
    Ok("order complete".to_string())
}

async fn until_finished(pool: PgPool) {
    loop {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let open: Result<bool, _> = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM workflows
             WHERE queue_name = 'orders' AND status IN ('ENQUEUED', 'RUNNING'))",
        )
        .fetch_one(&pool)
        .await;
        if matches!(open, Ok(false)) {
            break;
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost:5432/postgres".to_string());
    let pool = durablegres::connect(&url).await?;

    match std::env::args().nth(1).as_deref() {
        Some("order") => {
            let id = queue::enqueue(
                &pool,
                "orders",
                "order",
                json!({ "item": "keyboard" }),
                Default::default(),
            )
            .await?;
            println!("{id}");
        }
        Some("work") => {
            let mut registry = Registry::new();
            registry.register("order", |ctx, input: Value| Box::pin(order(ctx, input)));
            let mut config = WorkerConfig::new("orders");
            config.lease = Duration::from_secs(2);
            config.heartbeat = Duration::from_millis(500);
            config.reap_every = Duration::from_millis(500);
            println!("worker started");
            worker::run(
                pool.clone(),
                Arc::new(registry),
                config,
                until_finished(pool),
            )
            .await?;
            println!("all orders finished");
        }
        _ => eprintln!("usage: demo <order|work>"),
    }
    Ok(())
}
