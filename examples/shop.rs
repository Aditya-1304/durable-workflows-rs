use std::{sync::Arc, time::Duration};

use anyhow::Result;
use durablegres::{
    ctx::WorkflowCtx,
    queue,
    registry::Registry,
    worker::{self, WorkerConfig},
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::task::JoinSet;

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Clone, Serialize, Deserialize)]
struct Order {
    item: String,
    approval: bool,
}

async fn order(ctx: &mut WorkflowCtx, order: Order, shop: Shop) -> Result<String> {
    ctx.step("reserve_stock", || shop.reserve()).await?;
    ctx.step_with_key("charge_card", |key| shop.charge(key))
        .await?;
    ctx.step("pack_order", || shop.pack()).await?;

    if order.approval {
        let approved: Option<bool> = ctx.recv("approval", DAY).await?;
        anyhow::ensure!(approved == Some(true), "not approved");
    }

    ctx.step("ship_order", || shop.ship()).await?;
    ctx.step("send_email", || shop.email()).await?;
    Ok(format!("{} shipped", order.item))
}

#[derive(Clone)]
struct Shop {
    pool: PgPool,
    fast: bool,
}

impl Shop {
    async fn work(&self, name: &str, result: &str) -> Result<String> {
        if self.fast {
            tokio::time::sleep(Duration::from_millis(rand::random_range(20..=80))).await;
        } else {
            println!("  … {name}");
            tokio::time::sleep(Duration::from_millis(1200)).await;
            println!("  \x1b[32m✓\x1b[0m {name}");
        }
        Ok(result.to_string())
    }

    async fn reserve(&self) -> Result<String> {
        self.work("reserve_stock", "shelf B4").await
    }

    async fn charge(&self, key: String) -> Result<String> {
        sqlx::query(
            "INSERT INTO shop_payments (idempotency_key) VALUES ($1)
             ON CONFLICT (idempotency_key) DO UPDATE SET requests = shop_payments.requests + 1",
        )
        .bind(key)
        .execute(&self.pool)
        .await?;
        self.work("charge_card", "paid").await
    }

    async fn pack(&self) -> Result<String> {
        self.work("pack_order", "box 7").await
    }

    async fn ship(&self) -> Result<String> {
        self.work("ship_order", "tracking 1Z999").await
    }

    async fn email(&self) -> Result<String> {
        self.work("send_email", "delivered").await
    }
}

async fn place(pool: &PgPool, order: Order, count: u32) -> Result<()> {
    sqlx::raw_sql(
        "CREATE TABLE IF NOT EXISTS shop_payments (
             idempotency_key TEXT PRIMARY KEY,
             requests        INT NOT NULL DEFAULT 1
         )",
    )
    .execute(pool)
    .await?;
    if count == 1 {
        let input = serde_json::to_value(order)?;
        let id = queue::enqueue(pool, "orders", "order", input, Default::default()).await?;
        println!("{id}");
        return Ok(());
    }
    let mut placing = JoinSet::new();
    for _ in 0..count {
        let (pool, input) = (pool.clone(), serde_json::to_value(&order)?);
        placing.spawn(async move {
            queue::enqueue(&pool, "orders", "order", input, Default::default()).await
        });
    }
    while let Some(placed) = placing.join_next().await {
        placed??;
    }
    println!("{count} orders placed");
    Ok(())
}

async fn report(pool: &PgPool, item: &str) -> Result<()> {
    loop {
        let open: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM workflows
             WHERE queue_name = 'orders' AND input->>'item' = $1
               AND status IN ('ENQUEUED', 'RUNNING')",
        )
        .bind(item)
        .fetch_one(pool)
        .await?;
        if open == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let (orders, shipped, crashed, requests, payments): (i64, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT count(*), count(*) FILTER (WHERE status = 'SUCCESS'),
                count(*) FILTER (WHERE epoch > 1),
                COALESCE(sum(p.requests), 0)::bigint, count(p.idempotency_key)
         FROM workflows w
         LEFT JOIN shop_payments p ON split_part(p.idempotency_key, ':', 1) = w.id::text
         WHERE queue_name = 'orders' AND input->>'item' = $1",
    )
    .bind(item)
    .fetch_one(pool)
    .await?;
    println!("orders placed       {orders:>6}");
    println!("orders shipped      {shipped:>6}");
    println!("hit by a crash      {crashed:>6}");
    println!("charge requests     {requests:>6}");
    println!("payments taken      {payments:>6}");
    Ok(())
}

async fn work(pool: PgPool, fast: bool) -> Result<()> {
    let shop = Shop {
        pool: pool.clone(),
        fast,
    };
    let mut registry = Registry::new();
    registry.register("order", move |ctx, input: Order| {
        Box::pin(order(ctx, input, shop.clone()))
    });
    let mut config = WorkerConfig::new("orders");
    config.concurrency = if fast { 50 } else { 10 };
    config.lease = Duration::from_secs(2);
    config.heartbeat = Duration::from_millis(500);
    config.reap_every = Duration::from_millis(500);
    println!("worker started");
    worker::run(pool, Arc::new(registry), config, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
}

#[tokio::main]
async fn main() -> Result<()> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost:5432/postgres".to_string());
    let pool = durablegres::connect(&url).await?;
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let order = |item: &str, approval| Order {
        item: item.to_string(),
        approval,
    };

    match args.as_slice() {
        ["order", item] => place(&pool, order(item, false), 1).await,
        ["order", item, "--approval"] => place(&pool, order(item, true), 1).await,
        ["order", item, "--count", count] => place(&pool, order(item, false), count.parse()?).await,
        ["worker"] => work(pool, false).await,
        ["worker", "--fast"] => work(pool, true).await,
        ["report", item] => report(&pool, item).await,
        _ => {
            eprintln!(
                "usage: shop <order <item> [--approval | --count <n>] | worker [--fast] | report <item>>"
            );
            std::process::exit(2);
        }
    }
}
