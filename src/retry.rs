use std::time::Duration;

#[derive(Debug, Clone)]
pub struct StepOptions {
    pub max_attempts: u32,
    pub base_delay: Duration,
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
    pub fn retries(max_attempts: u32) -> Self {
        Self {
            max_attempts,
            ..Default::default()
        }
    }

    pub fn backoff(&self, attempt: u32) -> Duration {
        let exp = self
            .base_delay
            .saturating_mul(2u32.saturating_pow(attempt.saturating_sub(1)));
        let cap = exp.min(self.max_delay);
        Duration::from_millis(rand::random_range(0..=cap.as_millis() as u64))
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StepError {
    #[error("permanent failure: {0}")]
    Permanent(String),
}

pub fn permanent(msg: impl Into<String>) -> anyhow::Error {
    StepError::Permanent(msg.into()).into()
}

pub fn is_permanent(e: &anyhow::Error) -> bool {
    matches!(e.downcast_ref::<StepError>(), Some(StepError::Permanent(_)))
}
