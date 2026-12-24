use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(
        "non-determinism in workflow {workflow_id} at step {step_id}: \
         journal has {expected_kind}:'{expected}' but code called {got_kind}:'{got}'"
    )]
    NonDeterminism {
        workflow_id: Uuid,
        step_id: i32,
        expected: String,
        expected_kind: String,
        got: String,
        got_kind: String,
    },

    #[error("fenced: workflow {workflow_id} is no longer owned at epoch {epoch}")]
    Fenced { workflow_id: Uuid, epoch: i64 },

    #[error("workflow {workflow_id} suspended")]
    Suspended { workflow_id: Uuid },

    #[error("child workflow {child_id} failed: {message}")]
    ChildFailed { child_id: Uuid, message: String },

    #[error("replay reached the end of the journal at step {step_id}")]
    ReplayEnd { step_id: i32 },

    #[error("step {step_id} '{name}' failed after {attempts} attempt(s): {message}")]
    StepFailed {
        step_id: i32,
        name: String,
        attempts: i32,
        message: String,
    },
}
