//! Retry settings for steps.
//!
//! Steps are attempted once unless you pass [`StepOptions`]. Any error is retried, except those made
//! with [`permanent`]:
//!
//! ```no_run
//! use durablegres::{
//!     ctx::WorkflowCtx,
//!     retry::{StepOptions, permanent},
//! };
//!
//! # async fn request(id: u32) -> anyhow::Result<u16> { Ok(200) }
//! async fn charge(id: u32) -> anyhow::Result<()> {
//!     match request(id).await? {
//!         200 => Ok(()),
//!         402 => Err(permanent("card declined")),
//!         status => anyhow::bail!("unexpected status {status}"),
//!     }
//! }
//!
//! async fn order(ctx: &mut WorkflowCtx, id: u32) -> anyhow::Result<()> {
//!     ctx.step_with_options("charge", StepOptions::retries(5), || charge(id)).await
//! }
//! ```

use std::time::Duration;

/// How often and how quickly a step is retried.
///
/// The wait before each retry is random, between zero and a limit that starts at `base_delay` and
/// doubles after every attempt, up to `max_delay`. The workflow keeps its place on the worker while it
/// waits.
#[derive(Debug, Clone)]
pub struct StepOptions {
    /// The number of attempts, including the first. Defaults to 1.
    pub max_attempts: u32,
    /// The longest wait before the first retry. Defaults to 100 ms.
    pub base_delay: Duration,
    /// The longest wait before any retry. Defaults to 10 seconds.
    pub max_delay: Duration,
}

impl Default for StepOptions {
    fn default() -> Self {
        Self {
            max_attempts: 1,
            base_delay: Duration::from_millis(100),
            max_delay: Duration::from_secs(10),
        }
    }
}

impl StepOptions {
    /// Allows up to `max_attempts` attempts, with the default delays.
    pub fn retries(max_attempts: u32) -> Self {
        Self {
            max_attempts,
            ..Default::default()
        }
    }

    /// Returns a random wait to use after the given failed attempt, counting from 1.
    pub fn backoff(&self, attempt: u32) -> Duration {
        let exp = self
            .base_delay
            .saturating_mul(2u32.saturating_pow(attempt.saturating_sub(1)));
        let cap = exp.min(self.max_delay);
        Duration::from_millis(rand::random_range(0..=cap.as_millis() as u64))
    }
}

/// An error that controls how a step is retried.
#[derive(Debug, thiserror::Error)]
pub enum StepError {
    /// The step cannot succeed and is not retried. Create it with [`permanent`].
    #[error("permanent failure: {0}")]
    Permanent(String),
}

/// Creates an error that fails the step without further retries.
///
/// Use it when trying again cannot help, such as for a declined card or an invalid request.
pub fn permanent(msg: impl Into<String>) -> anyhow::Error {
    StepError::Permanent(msg.into()).into()
}

/// Returns whether the error was made with [`permanent`].
pub fn is_permanent(e: &anyhow::Error) -> bool {
    matches!(e.downcast_ref::<StepError>(), Some(StepError::Permanent(_)))
}
