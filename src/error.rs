//! Errors returned by workflow operations.
//!
//! Operations return [`anyhow::Error`]. Use [`downcast_ref`](anyhow::Error::downcast_ref) to get the
//! [`Error`] inside.
//!
//! Some variants are not failures but the way durablegres stops a run, for example when a workflow is
//! suspended. A workflow that handles errors must return the ones it does not recognize:
//!
//! ```no_run
//! use durablegres::{ctx::WorkflowCtx, error::Error};
//!
//! # async fn fast_quote() -> anyhow::Result<u64> { Ok(1) }
//! # async fn slow_quote() -> anyhow::Result<u64> { Ok(1) }
//! async fn quote(ctx: &mut WorkflowCtx, _: ()) -> anyhow::Result<u64> {
//!     match ctx.step("fast_quote", fast_quote).await {
//!         Err(e) if matches!(e.downcast_ref(), Some(Error::StepFailed { .. })) => {
//!             ctx.step("slow_quote", slow_quote).await
//!         }
//!         result => result,
//!     }
//! }
//! ```

use uuid::Uuid;

/// An error from a workflow operation.
///
/// Workflow code can handle [`StepFailed`](Self::StepFailed) and [`ChildFailed`](Self::ChildFailed).
/// It must return the other variants.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The code asked for a different operation than the journal has at this step.
    ///
    /// The workflow stops with the status `NONDETERMINISTIC`. See [`version`](crate::version) for how
    /// to change the code of running workflows.
    #[error(
        "non-determinism in workflow {workflow_id} at step {step_id}: \
         journal has {expected_kind}:'{expected}' but code called {got_kind}:'{got}'"
    )]
    NonDeterminism {
        /// The workflow id.
        workflow_id: Uuid,
        /// The position of the step in the journal, starting at 0.
        step_id: i32,
        /// The step name in the journal.
        expected: String,
        /// The kind of operation in the journal.
        expected_kind: String,
        /// The step name the code asked for.
        got: String,
        /// The kind of operation the code asked for.
        got_kind: String,
    },

    /// This run no longer owns the workflow, so its writes are rejected.
    ///
    /// This happens when the lease expired and another worker took over, or when the workflow was
    /// cancelled.
    #[error("fenced: workflow {workflow_id} is no longer owned at epoch {epoch}")]
    Fenced {
        /// The workflow id.
        workflow_id: Uuid,
        /// The claim that is no longer valid.
        epoch: i64,
    },

    /// The workflow is waiting for a timer or a message and has left the worker.
    ///
    /// A worker runs it again when the wait is over.
    #[error("workflow {workflow_id} suspended")]
    Suspended {
        /// The workflow id.
        workflow_id: Uuid,
    },

    /// A child workflow failed, was cancelled, or was stopped after repeated crashes.
    #[error("child workflow {child_id} failed: {message}")]
    ChildFailed {
        /// The workflow id of the child.
        child_id: Uuid,
        /// The child's error.
        message: String,
    },

    /// A replay reached the first operation that is not in the journal.
    ///
    /// Occurs only in [replays](crate::replay).
    #[error("replay reached the end of the journal at step {step_id}")]
    ReplayEnd {
        /// The position of the operation, starting at 0.
        step_id: i32,
    },

    /// A step failed and has no attempts left.
    #[error("step {step_id} '{name}' failed after {attempts} attempt(s): {message}")]
    StepFailed {
        /// The position of the step in the journal, starting at 0.
        step_id: i32,
        /// The name of the step.
        name: String,
        /// How many attempts were made.
        attempts: i32,
        /// The error from the last attempt.
        message: String,
    },
}
