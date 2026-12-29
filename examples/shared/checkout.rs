use std::time::Duration;

use durablegres::{ctx::WorkflowCtx, registry::Registry};

async fn checkout(ctx: &mut WorkflowCtx, order: u32, fraud_check: bool) -> anyhow::Result<u32> {
    ctx.step("reserve", || async { Ok(()) }).await?;
    if fraud_check && ctx.patched("fraud-check").await? {
        ctx.step("fraud_check", || async { Ok(()) }).await?;
    }
    ctx.sleep(Duration::from_secs(15)).await?;
    ctx.step("charge", || async { Ok(()) }).await?;
    Ok(order)
}

pub fn registry(fraud_check: bool) -> Registry {
    let mut registry = Registry::new();
    registry.register("checkout", move |ctx, order: u32| {
        Box::pin(checkout(ctx, order, fraud_check))
    });
    registry
}
