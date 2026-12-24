use crate::{ctx::WorkflowCtx, error::Error, registry::BoxFut, retry::StepOptions};
use serde::{Serialize, de::DeserializeOwned};

const UNDO_ATTEMPTS: u32 = 10;

type Undo<'a> = Box<dyn FnMut(String) -> BoxFut<'a, anyhow::Result<()>> + Send + 'a>;

struct Compensation<'a> {
    name: String,
    key: String,
    undo: Undo<'a>,
}

#[derive(Default)]
pub struct Saga<'a> {
    compensations: Vec<Compensation<'a>>,
}

impl<'a> Saga<'a> {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn compensate<T>(
        &mut self,
        ctx: &mut WorkflowCtx,
        cause: anyhow::Error,
    ) -> anyhow::Result<T> {
        if !is_business_failure(&cause) {
            return Err(cause);
        }

        let mut failed = Vec::new();
        while let Some(Compensation {
            name,
            key,
            mut undo,
        }) = self.compensations.pop()
        {
            let step_name = format!("compensate:{name}");
            let result: anyhow::Result<()> = ctx
                .run_step(
                    &step_name,
                    "compensate",
                    StepOptions::retries(UNDO_ATTEMPTS),
                    |_own_key| undo(key.clone()),
                )
                .await;

            if let Err(e) = result {
                if !is_business_failure(&e) {
                    return Err(e);
                }
                tracing::error!(step = %step_name, "COMPENSATION FAILED, needs a human: {e:#}");
                failed.push(name);
            }
        }

        if failed.is_empty() {
            Err(anyhow::anyhow!("compensated: {cause:#}"))
        } else {
            Err(anyhow::anyhow!(
                "compensation incomplete for {}: {cause:#}",
                failed.join(", ")
            ))
        }
    }
}

fn is_business_failure(e: &anyhow::Error) -> bool {
    if e.downcast_ref::<sqlx::Error>().is_some() {
        return false;
    }
    matches!(
        e.downcast_ref::<Error>(),
        None | Some(Error::StepFailed { .. } | Error::ChildFailed { .. })
    )
}

impl WorkflowCtx {
    pub async fn saga_step<'a, T, F, Fut, C, CFut>(
        &mut self,
        saga: &mut Saga<'a>,
        name: &str,
        action: F,
        mut undo: C,
    ) -> anyhow::Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnMut(String) -> Fut,
        Fut: Future<Output = anyhow::Result<T>>,
        C: FnMut(String) -> CFut + Send + 'a,
        CFut: Future<Output = anyhow::Result<()>> + Send + 'a,
    {
        saga.compensations.push(Compensation {
            name: name.to_string(),
            key: format!("{}:{}", self.workflow_id, self.next_step),
            undo: Box::new(move |key| Box::pin(undo(key))),
        });
        self.step_with_key(name, action).await
    }
}
