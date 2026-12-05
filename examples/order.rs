#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let url = "postgres://postgres:pg@localhost:5432/postgres";
    let _pool = durable::connect(url).await?;
    println!("connected, migrations applied");
    Ok(())
}
