use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use durable::retry::StepOptions;

use durable::replay::{self, ReplayOutcome};
use durable::{ctx::WorkflowCtx, executor, registry::Registry};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Order {
    id: String,
    amount_cents: i64,
}

#[derive(Serialize, Deserialize)]
struct Receipt {
    reservation: String,
    payment: String,
}

async fn order_workflow(ctx: &mut WorkflowCtx, order: Order) -> anyhow::Result<Receipt> {
    let placed_at = ctx.now().await?;
    println!(">>> placed_at = {placed_at}");
    let reservation = ctx
        .step("reserve_inventory", || async {
            println!(">>> EXECUTING reserve_inventory");
            tokio::time::sleep(Duration::from_secs(3)).await;
            Ok(format!("hold-{}", order.id))
        })
        .await?;

    let payment = ctx
        .step_with_key("charge_card", |key| {
            let order_id = order.id.clone();
            let amount_cents = order.amount_cents;
            async move {
                println!(">>> EXECUTING charge_card with key {key}");
                tokio::time::sleep(Duration::from_secs(3)).await;
                Ok(format!("pay-{order_id}-{amount_cents}"))
            }
        })
        .await?;

    ctx.step("send_email", || async {
        println!(">>> EXECUTING send_email");
        tokio::time::sleep(Duration::from_secs(3)).await;
        Ok(())
    })
    .await?;

    static CALLS: AtomicU32 = AtomicU32::new(0);
    let tries = ctx
        .step_with_options("flaky_call", StepOptions::retries(5), || async {
            let n = CALLS.fetch_add(1, Ordering::SeqCst) + 1;
            println!(">>> flaky_call attempt {n}");
            if n < 3 {
                anyhow::bail!("simulated 503");
            }
            Ok(n)
        })
        .await?;
    println!(">>> flaky_call succeeded on attempt {tries}");

    Ok(Receipt {
        reservation,
        payment,
    })
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost:5432/postgres".to_string());
    let pool = durable::connect(&url).await?;

    let mut registry = Registry::new();
    registry.register("order", |ctx, order: Order| {
        Box::pin(order_workflow(ctx, order))
    });

    match std::env::args().nth(1).as_deref() {
        Some("start") => {
            let input = serde_json::json!({ "id": "o-1", "amount_cents": 4999 });
            let id = executor::start_workflow(&pool, &registry, "order", input).await?;
            println!("workflow {id} finished");
        }
        Some("recover") => {
            executor::recover(&pool, &registry).await?;
            println!("recovery done");
        }
        Some("replay") => {
            let id: uuid::Uuid = std::env::args()
                .nth(2)
                .ok_or_else(|| anyhow::anyhow!("usage: order replay <workflow-id>"))?
                .parse()?;
            match replay::replay(&pool, &registry, id).await? {
                ReplayOutcome::Completed => {
                    println!("replay OK: whole workflow matches its journal")
                }
                ReplayOutcome::StoppedAt(n) => println!("replay OK up to step {n}"),
            }
        }
        _ => eprintln!("usage: order <start|recover|replay <workflow-id>>"),
    }
    Ok(())
}
