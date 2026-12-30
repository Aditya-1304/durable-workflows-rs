//! Sagas: undoing completed steps when a later one fails.
//!
//! A saga pairs each step with an action that undoes it. If the workflow cannot go on, the undo actions
//! run in reverse order. They are saved like any other step, so compensation continues after a crash.
//!
//! ```no_run
//! use durablegres::{ctx::WorkflowCtx, saga::Saga};
//!
//! # async fn book_flight(trip: u32, key: String) -> anyhow::Result<()> { Ok(()) }
//! # async fn cancel_flight(trip: u32, key: String) -> anyhow::Result<()> { Ok(()) }
//! # async fn book_hotel(trip: u32, key: String) -> anyhow::Result<()> { Ok(()) }
//! # async fn cancel_hotel(trip: u32, key: String) -> anyhow::Result<()> { Ok(()) }
//! async fn book(ctx: &mut WorkflowCtx, saga: &mut Saga<'_>, trip: u32) -> anyhow::Result<()> {
//!     ctx.saga_step(
//!         saga,
//!         "flight",
//!         |key| book_flight(trip, key),
//!         move |key| cancel_flight(trip, key),
//!     )
//!     .await?;
//!     ctx.saga_step(
//!         saga,
//!         "hotel",
//!         |key| book_hotel(trip, key),
//!         move |key| cancel_hotel(trip, key),
//!     )
//!     .await?;
//!     Ok(())
//! }
//!
//! async fn trip(ctx: &mut WorkflowCtx, trip: u32) -> anyhow::Result<()> {
//!     let mut saga = Saga::new();
//!     match book(ctx, &mut saga, trip).await {
//!         Ok(()) => Ok(()),
//!         Err(e) => saga.compensate(ctx, e).await,
//!     }
//! }
//! ```
//!
//! Compensation runs only when you call [`Saga::compensate`]. Cancelling a workflow does not run it.

use crate::{ctx::WorkflowCtx, error::Error, registry::BoxFut, retry::StepOptions};
use serde::{Serialize, de::DeserializeOwned};

const UNDO_ATTEMPTS: u32 = 10;

type Undo<'a> = Box<dyn FnMut(String) -> BoxFut<'a, anyhow::Result<()>> + Send + 'a>;

struct Compensation<'a> {
    name: String,
    key: String,
    undo: Undo<'a>,
}

/// The undo actions of the steps started so far.
#[derive(Default)]
pub struct Saga<'a> {
    compensations: Vec<Compensation<'a>>,
}

impl<'a> Saga<'a> {
    /// Creates a saga with no undo actions.
    pub fn new() -> Self {
        Self::default()
    }

    /// Runs the undo actions, latest first, and returns an error that contains `cause`.
    ///
    /// Each action is attempted up to 10 times. If one still fails, it is logged, the remaining actions
    /// run anyway, and the returned error names the steps that were not undone.
    ///
    /// Pass every error here without checking it first. If `cause` only means that the run has to stop, as
    /// when the workflow is suspended or the database is unreachable, nothing is undone and `cause` is
    /// returned unchanged.
    ///
    /// # Errors
    ///
    /// Always returns an error. The result type is generic so that you can return it directly from a
    /// workflow.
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
    /// Runs a step and registers the action that undoes it.
    ///
    /// Both closures receive the same idempotency key, so the undo action can refer to the original
    /// request. The step is attempted once.
    ///
    /// If the step itself fails, its undo action also runs during compensation, because the step may have
    /// taken effect before it failed. The undo action can run more than once. It must therefore be
    /// idempotent, and must succeed when there is nothing to undo.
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
