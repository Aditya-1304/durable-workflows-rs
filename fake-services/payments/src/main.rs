use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use serde_json::{Value, json};
use sqlx::{PgPool, postgres::PgPoolOptions};
use uuid::Uuid;

#[derive(Clone)]
struct App {
    pool: PgPool,
    fail_before: Arc<AtomicU32>, // next N requests: 503 before doing anything
    fail_after: Arc<AtomicU32>,  // next N requests: charge applied, then 503
}

/// Atomically take one "failure token" if any are left.
fn take(counter: &AtomicU32) -> bool {
    counter
        .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
        .is_ok()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost:5432/postgres".to_string());
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(&url)
        .await?;

    sqlx::query(
        "CREATE TABLE IF NOT EXISTS charges (
           idempotency_key TEXT PRIMARY KEY,
           amount_cents    BIGINT NOT NULL,
           request         JSONB NOT NULL,
           response        JSONB,
           created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
         )",
    )
    .execute(&pool)
    .await?;

    let app = App {
        pool,
        fail_before: Arc::new(AtomicU32::new(0)),
        fail_after: Arc::new(AtomicU32::new(0)),
    };

    let router = Router::new()
        .route("/charge", post(charge))
        .route("/stats", get(stats))
        .route("/admin/fail", post(admin_fail))
        .route("/admin/reset", post(admin_reset))
        .with_state(app);

    let port: u16 = match std::env::var("PORT") {
        Ok(port) => port.parse()?,
        Err(_) => 4000,
    };
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    println!(
        "fake payments listening on http://{}",
        listener.local_addr()?
    );
    axum::serve(listener, router).await?;
    Ok(())
}

async fn charge(
    State(app): State<App>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let task = tokio::spawn(async move { charge_inner(&app, &headers, body).await });
    let result = match task.await {
        Ok(result) => result.map_err(|e| e.to_string()),
        Err(e) => Err(e.to_string()),
    };
    match result {
        Ok((status, v)) => (status, Json(v)),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e })),
        ),
    }
}

async fn charge_inner(
    app: &App,
    headers: &HeaderMap,
    body: Value,
) -> Result<(StatusCode, Value), sqlx::Error> {
    let Some(amount) = body["amount_cents"].as_i64() else {
        return Ok((
            StatusCode::BAD_REQUEST,
            json!({ "error": "amount_cents required" }),
        ));
    };

    if take(&app.fail_before) {
        return Ok((
            StatusCode::SERVICE_UNAVAILABLE,
            json!({ "error": "simulated outage" }),
        ));
    }

    let key = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("nokey-{}", Uuid::new_v4()));

    let inserted = sqlx::query(
        "INSERT INTO charges (idempotency_key, amount_cents, request)
         VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
    )
    .bind(&key)
    .bind(amount)
    .bind(&body)
    .execute(&app.pool)
    .await?;

    if inserted.rows_affected() == 1 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let response = json!({
            "charge_id": Uuid::new_v4().to_string(),
            "amount_cents": amount,
            "status": "succeeded",
        });
        sqlx::query("UPDATE charges SET response = $2 WHERE idempotency_key = $1")
            .bind(&key)
            .bind(&response)
            .execute(&app.pool)
            .await?;

        if take(&app.fail_after) {
            return Ok((
                StatusCode::SERVICE_UNAVAILABLE,
                json!({ "error": "simulated: charge applied, response lost" }),
            ));
        }
        return Ok((StatusCode::OK, response));
    }

    let (saved_request, saved_response): (Value, Option<Value>) =
        sqlx::query_as("SELECT request, response FROM charges WHERE idempotency_key = $1")
            .bind(&key)
            .fetch_one(&app.pool)
            .await?;

    if saved_request != body {
        return Ok((
            StatusCode::UNPROCESSABLE_ENTITY,
            json!({ "error": "idempotency key reused with a different request body" }),
        ));
    }
    match saved_response {
        None => Ok((
            StatusCode::CONFLICT,
            json!({ "error": "a request with this key is still in flight" }),
        )),
        Some(r) => Ok((StatusCode::OK, r)),
    }
}

async fn stats(State(app): State<App>) -> Json<Value> {
    let rows: Vec<(String, i64, bool)> = sqlx::query_as(
        "SELECT idempotency_key, amount_cents, response IS NOT NULL
         FROM charges ORDER BY created_at",
    )
    .fetch_all(&app.pool)
    .await
    .unwrap_or_default();

    let charges: Vec<Value> = rows
        .iter()
        .map(|(k, a, done)| json!({ "key": k, "amount_cents": a, "completed": done }))
        .collect();
    Json(json!({ "total_charges": charges.len(), "charges": charges }))
}

async fn admin_fail(State(app): State<App>, Query(q): Query<HashMap<String, u32>>) -> Json<Value> {
    app.fail_before
        .store(q.get("before").copied().unwrap_or(0), Ordering::SeqCst);
    app.fail_after
        .store(q.get("after").copied().unwrap_or(0), Ordering::SeqCst);
    Json(json!({ "ok": true }))
}

async fn admin_reset(State(app): State<App>) -> Json<Value> {
    let _ = sqlx::query("TRUNCATE charges").execute(&app.pool).await;
    Json(json!({ "ok": true }))
}
