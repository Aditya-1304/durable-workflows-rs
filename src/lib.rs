use std::time::Duration;

use sqlx::{Connection, PgPool, postgres::PgPoolOptions};

mod batch;
pub mod child;
pub mod ctx;
pub mod error;
pub mod executor;
pub mod failpoint;
pub mod fixture;
mod notify;
mod persist;
pub mod queue;
pub mod registry;
pub mod replay;
pub mod retry;
pub mod saga;
pub mod signal;
mod stats;
pub mod version;
pub mod worker;

const TRUST_IDLE: Duration = Duration::from_secs(1);

pub fn pool_options() -> PgPoolOptions {
    PgPoolOptions::new()
        .max_connections(10)
        .test_before_acquire(false)
        .before_acquire(|conn, meta| {
            Box::pin(async move { Ok(meta.idle_for < TRUST_IDLE || conn.ping().await.is_ok()) })
        })
}

pub async fn connect(url: &str) -> anyhow::Result<PgPool> {
    connect_with(url, pool_options()).await
}

pub async fn connect_with(url: &str, options: PgPoolOptions) -> anyhow::Result<PgPool> {
    let pool = options.connect(url).await?;
    sqlx::migrate!().run(&pool).await?;
    Ok(pool)
}
