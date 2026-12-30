//! Crash injection for the crate's own tests.
//!
//! The `failpoints` feature adds named points at which a test can abort the process. It is meant for
//! testing durablegres itself. Do not enable it in production.

/// Re-exported from the [`fail`] crate. Sets up failpoints for a test.
pub use fail::FailScenario;

macro_rules! crash_point {
    ($name:literal) => {
        fail::fail_point!($name, |_| std::process::abort())
    };
    ($name:literal, $cond:expr) => {
        fail::fail_point!($name, $cond, |_| std::process::abort())
    };
}

pub(crate) use crash_point;

#[cfg(feature = "failpoints")]
pub(crate) async fn stamp_epoch(conn: &mut sqlx::PgConnection, epoch: i64) -> sqlx::Result<()> {
    sqlx::query("SELECT set_config('durable.writer_epoch', $1, true)")
        .bind(epoch.to_string())
        .execute(conn)
        .await?;
    Ok(())
}

#[cfg(not(feature = "failpoints"))]
pub(crate) async fn stamp_epoch(_: &mut sqlx::PgConnection, _: i64) -> sqlx::Result<()> {
    Ok(())
}
