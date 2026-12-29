use anyhow::Context;
use durablegres::fixture::{self, Fixture};

#[path = "../examples/shared/checkout.rs"]
mod checkout;

#[tokio::test]
async fn recorded_journals_still_replay() -> anyhow::Result<()> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost/postgres".into());
    let pool = durablegres::connect(&url).await?;
    let registry = checkout::registry(true);

    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");
    let mut checked = 0;
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        let recorded: Fixture = serde_json::from_str(&std::fs::read_to_string(&path)?)?;
        fixture::check(&pool, &registry, &recorded)
            .await
            .with_context(|| format!("{} no longer replays", path.display()))?;
        checked += 1;
    }
    anyhow::ensure!(checked > 0, "no fixtures in {dir}");
    Ok(())
}
