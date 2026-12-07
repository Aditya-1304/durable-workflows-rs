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

    #[error("replay reached the end of the journal at step {step_id}")]
    ReplayEnd { step_id: i32 },
}
