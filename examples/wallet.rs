use std::sync::OnceLock;

use durablegres::{ctx::WorkflowCtx, executor, registry::Registry};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

static POOL: OnceLock<PgPool> = OnceLock::new();

#[derive(Serialize, Deserialize)]
struct Debit {
    order_id: String,
    amount_cents: i64,
}

async fn wallet_workflow(ctx: &mut WorkflowCtx, debit: Debit) -> anyhow::Result<i64> {
    let ledger_id: i64 = if std::env::var("PLAIN").is_ok() {
        // WITHOUT tx_step: the INSERT commits on its own, the checkpoint is a separate write.
        ctx.step("debit_wallet", || {
            let order_id = debit.order_id.clone();
            let amount = debit.amount_cents;
            async move {
                let (id,): (i64,) = sqlx::query_as(
                    "INSERT INTO ledger (order_id, amount_cents) VALUES ($1, $2) RETURNING id",
                )
                .bind(order_id)
                .bind(amount)
                .fetch_one(POOL.get().unwrap())
                .await?;
                Ok(id)
            }
        })
        .await?
    } else {
        // WITH tx_step: the INSERT and the checkpoint commit together, or not at all.
        ctx.tx_step("debit_wallet", |conn| {
            Box::pin(async move {
                let (id,): (i64,) = sqlx::query_as(
                    "INSERT INTO ledger (order_id, amount_cents) VALUES ($1, $2) RETURNING id",
                )
                .bind(&debit.order_id)
                .bind(debit.amount_cents)
                .fetch_one(conn)
                .await?;
                Ok(id)
            })
        })
        .await?
    };

    ctx.step("send_receipt", || async {
        println!(">>> EXECUTING send_receipt");
        Ok(())
    })
    .await?;
    Ok(ledger_id)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost:5432/postgres".to_string());
    let pool = durablegres::connect(&url).await?;
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS ledger (
           id BIGSERIAL PRIMARY KEY, order_id TEXT NOT NULL, amount_cents BIGINT NOT NULL)",
    )
    .execute(&pool)
    .await?;
    POOL.set(pool.clone()).ok();

    let mut registry = Registry::new();
    registry.register("wallet", |ctx, d: Debit| Box::pin(wallet_workflow(ctx, d)));

    match std::env::args().nth(1).as_deref() {
        Some("start") => {
            let input = serde_json::json!({ "order_id": "o-1", "amount_cents": 4999 });
            let id = executor::start_workflow(&pool, &registry, "wallet", input).await?;
            println!("workflow {id} finished");
        }
        Some("recover") => {
            executor::recover(&pool, &registry).await?;
            println!("recovery done");
        }
        _ => eprintln!("usage: wallet <start|recover>"),
    }
    Ok(())
}
