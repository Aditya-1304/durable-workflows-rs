use std::time::Duration;

use durablegres::retry::StepOptions;

use durablegres::replay::{self, ReplayOutcome};
use durablegres::{ctx::WorkflowCtx, executor, registry::Registry};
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
            tokio::time::sleep(Duration::from_millis(300)).await;
            Ok(format!("hold-{}", order.id))
        })
        .await?;

    // NO_KEYS=1 turns the Idempotency-Key header off, for the before/after demo.
    let use_keys = std::env::var("NO_KEYS").is_err();
    let client = reqwest::Client::new();

    let payment = ctx
        .step_with_key_options("charge_card", StepOptions::retries(5), |key| {
            let client = client.clone();
            let order_id = order.id.clone();
            let amount_cents = order.amount_cents;
            async move {
                println!(">>> EXECUTING charge_card (key {key})");
                charge(&client, use_keys.then_some(key), &order_id, amount_cents).await
            }
        })
        .await?;

    ctx.step("send_email", || async {
        println!(">>> EXECUTING send_email");
        tokio::time::sleep(Duration::from_millis(300)).await;
        Ok(())
    })
    .await?;

    Ok(Receipt {
        reservation,
        payment,
    })
}

/// Call the fake payment service and classify the outcome:
///   2xx           -> success
///   4xx (not 409) -> permanent: retrying the same request can't help
///   409, 5xx, I/O -> transient: worth retrying
async fn charge(
    client: &reqwest::Client,
    key: Option<String>,
    order_id: &str,
    amount_cents: i64,
) -> anyhow::Result<String> {
    let mut req = client
        .post("http://127.0.0.1:4000/charge")
        .json(&serde_json::json!({ "order_id": order_id, "amount_cents": amount_cents }));
    if let Some(key) = key {
        req = req.header("Idempotency-Key", key);
    }

    let resp = req.send().await?; // network errors are transient (plain anyhow error)
    let status = resp.status();
    let body: serde_json::Value = resp.json().await?;

    if status.is_success() {
        Ok(body["charge_id"].as_str().unwrap_or_default().to_string())
    } else if status.is_client_error() && status != reqwest::StatusCode::CONFLICT {
        Err(durablegres::retry::permanent(format!(
            "payment rejected ({status}): {body}"
        )))
    } else {
        anyhow::bail!("payment service said {status}: {body}")
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost:5432/postgres".to_string());
    let pool = durablegres::connect(&url).await?;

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
