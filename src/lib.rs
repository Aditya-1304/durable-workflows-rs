use sqlx::{PgPool, postgres::PgPoolOptions};

pub mod child;
pub mod ctx;
pub mod error;
pub mod executor;
pub mod failpoint;
pub mod fixture;
mod notify;
pub mod queue;
pub mod registry;
pub mod replay;
pub mod retry;
pub mod saga;
pub mod signal;
pub mod version;
pub mod worker;

pub async fn connect(url: &str) -> anyhow::Result<PgPool> {
    connect_with(url, PgPoolOptions::new().max_connections(10)).await
}

pub async fn connect_with(url: &str, options: PgPoolOptions) -> anyhow::Result<PgPool> {
    let pool = options.connect(url).await?;
    sqlx::migrate!().run(&pool).await?;
    Ok(pool)
}
