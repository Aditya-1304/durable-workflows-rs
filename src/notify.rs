use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};

use sqlx::{
    PgPool,
    postgres::{PgListener, PgPoolOptions},
};
use tokio::sync::Notify;

const CHANNEL: &str = "durable_queue";
const WINDOW: Duration = Duration::from_millis(5);
const RECONNECT: Duration = Duration::from_secs(1);

static PENDING: LazyLock<Mutex<HashMap<String, BTreeSet<String>>>> = LazyLock::new(Mutex::default);

struct Window {
    database: String,
    open: bool,
}

impl Window {
    fn open(database: String, queue: String) -> Option<Self> {
        let mut pending = PENDING.lock().unwrap();
        if let Some(queues) = pending.get_mut(&database) {
            queues.insert(queue);
            return None;
        }
        pending.insert(database.clone(), BTreeSet::new());
        Some(Self {
            database,
            open: true,
        })
    }

    fn take(&mut self) -> Option<Vec<String>> {
        let mut pending = PENDING.lock().unwrap();
        let queues = pending.get_mut(&self.database).map(std::mem::take)?;
        if queues.is_empty() {
            pending.remove(&self.database);
            self.open = false;
            return None;
        }
        Some(queues.into_iter().collect())
    }
}

impl Drop for Window {
    fn drop(&mut self) {
        if self.open {
            PENDING.lock().unwrap().remove(&self.database);
        }
    }
}

pub(crate) async fn wake(pool: &PgPool, queue: String) {
    let options = pool.connect_options();
    let database = format!(
        "{}:{}/{}",
        options.get_host(),
        options.get_port(),
        options.get_database().unwrap_or_default()
    );
    let Some(mut window) = Window::open(database, queue.clone()) else {
        return;
    };

    send(pool, &[queue]).await;

    let pool = pool.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(WINDOW).await;
            match window.take() {
                Some(queues) => send(&pool, &queues).await,
                None => break,
            }
        }
    });
}

async fn send(pool: &PgPool, queues: &[String]) {
    let sent = sqlx::query(
        "SELECT set_config('synchronous_commit', 'off', true), pg_notify($1, queue)
         FROM unnest($2::text[]) AS queue",
    )
    .bind(CHANNEL)
    .bind(queues)
    .execute(pool)
    .await;
    if let Err(e) = sent {
        tracing::warn!("could not notify workers, they will poll instead: {e:#}");
    }
}

pub(crate) async fn listen(pool: PgPool, queue: String, bell: Arc<Notify>) {
    loop {
        if let Err(e) = relay(&pool, &queue, &bell).await {
            tracing::warn!("listener failed, polling until it reconnects: {e:#}");
        }
        tokio::time::sleep(RECONNECT).await;
    }
}

async fn relay(pool: &PgPool, queue: &str, bell: &Notify) -> sqlx::Result<()> {
    let own = PgPoolOptions::new()
        .max_connections(1)
        .max_lifetime(None)
        .idle_timeout(None)
        .connect_with((*pool.connect_options()).clone())
        .await?;
    let mut listener = PgListener::connect_with(&own).await?;
    listener.listen(CHANNEL).await?;
    bell.notify_one();

    loop {
        match listener.try_recv().await? {
            Some(message) if message.payload() != queue => {}
            _ => bell.notify_one(),
        }
    }
}
