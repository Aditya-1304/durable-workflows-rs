use std::time::Duration;

use tokio::time::Instant;

pub(crate) const PATIENCE: Duration = Duration::from_secs(30);

const REJECTED: [&str; 3] = ["22", "23", "54"];
const MAX_DELAY: Duration = Duration::from_secs(1);

pub(crate) fn is_rejected(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Encode(_) => true,
        sqlx::Error::Database(e) => e
            .code()
            .is_some_and(|code| REJECTED.iter().any(|class| code.starts_with(class))),
        _ => false,
    }
}

pub(crate) fn rejection(error: &anyhow::Error) -> Option<String> {
    let error = error.downcast_ref::<sqlx::Error>()?;
    is_rejected(error).then(|| error.to_string())
}

pub(crate) fn is_transient(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<sqlx::Error>()
        .is_some_and(|e| !is_rejected(e))
}

pub(crate) fn storable(text: &str) -> String {
    text.replace('\0', "\u{FFFD}")
}

pub(crate) struct Backoff {
    deadline: Instant,
    delay: Duration,
}

impl Backoff {
    pub fn new() -> Self {
        Self {
            deadline: Instant::now() + PATIENCE,
            delay: Duration::from_millis(2),
        }
    }

    pub async fn wait(&mut self) -> bool {
        if Instant::now() >= self.deadline {
            return false;
        }
        tokio::time::sleep(rand::random_range(self.delay / 2..=self.delay)).await;
        self.delay = (self.delay * 2).min(MAX_DELAY);
        true
    }
}

macro_rules! retry {
    ($save:expr) => {{
        let mut backoff = $crate::persist::Backoff::new();
        loop {
            let result = $save;
            match &result {
                Err(e) if $crate::persist::is_transient(e) => {
                    tracing::warn!("save failed, retrying: {e:#}");
                }
                _ => break result,
            }
            if !backoff.wait().await {
                break result;
            }
        }
    }};
}

pub(crate) use retry;
