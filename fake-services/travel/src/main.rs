use std::collections::HashMap;

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use serde_json::{Value, json};
use sqlx::{PgPool, postgres::PgPoolOptions};
use uuid::Uuid;

type Reply = (StatusCode, Json<Value>);

fn reply(status: StatusCode, body: Value) -> Reply {
    (status, Json(body))
}

fn db_error(e: sqlx::Error) -> Reply {
    reply(
        StatusCode::INTERNAL_SERVER_ERROR,
        json!({ "error": e.to_string() }),
    )
}

fn booking_key(headers: &HeaderMap) -> Result<String, Reply> {
    headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
        .ok_or_else(|| {
            reply(
                StatusCode::BAD_REQUEST,
                json!({ "error": "Idempotency-Key required" }),
            )
        })
}

fn roll(rate: f64) -> bool {
    ((Uuid::new_v4().as_u128() % 1000) as f64) < rate * 1000.0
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
        "CREATE TABLE IF NOT EXISTS travel_bookings (
           service         TEXT NOT NULL,
           booking_key     TEXT NOT NULL,
           booked          BOOLEAN NOT NULL,
           cancelled       BOOLEAN NOT NULL,
           cancel_requests INT NOT NULL DEFAULT 0,
           cancels_applied INT NOT NULL DEFAULT 0,
           cancelled_at    TIMESTAMPTZ,
           PRIMARY KEY (service, booking_key)
         )",
    )
    .execute(&pool)
    .await?;

    let router = Router::new()
        .route("/{service}/book", post(book))
        .route("/{service}/cancel", post(cancel))
        .route("/stats", get(stats))
        .with_state(pool);

    let port: u16 = match std::env::var("PORT") {
        Ok(port) => port.parse()?,
        Err(_) => 4001,
    };
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    println!("fake travel listening on http://{}", listener.local_addr()?);
    axum::serve(listener, router).await?;
    Ok(())
}

async fn book(
    State(pool): State<PgPool>,
    Path(service): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Reply {
    let key = match booking_key(&headers) {
        Ok(key) => key,
        Err(e) => return e,
    };
    if q.get("fail").is_some_and(|v| v == "always") {
        return reply(
            StatusCode::UNPROCESSABLE_ENTITY,
            json!({ "error": "sold out" }),
        );
    }
    if q.get("fail_rate")
        .and_then(|v| v.parse().ok())
        .is_some_and(roll)
    {
        return reply(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({ "error": "try again" }),
        );
    }

    let saved: Result<bool, sqlx::Error> = sqlx::query_scalar(
        "INSERT INTO travel_bookings (service, booking_key, booked, cancelled)
         VALUES ($1, $2, true, false)
         ON CONFLICT (service, booking_key) DO UPDATE SET booking_key = EXCLUDED.booking_key
         RETURNING cancelled",
    )
    .bind(&service)
    .bind(&key)
    .fetch_one(&pool)
    .await;

    match saved {
        Ok(false) => reply(StatusCode::OK, json!({ "booking": key })),
        Ok(true) => reply(
            StatusCode::UNPROCESSABLE_ENTITY,
            json!({ "error": "booking was already cancelled" }),
        ),
        Err(e) => db_error(e),
    }
}

async fn cancel(
    State(pool): State<PgPool>,
    Path(service): Path<String>,
    headers: HeaderMap,
) -> Reply {
    let key = match booking_key(&headers) {
        Ok(key) => key,
        Err(e) => return e,
    };

    let saved = sqlx::query(
        "INSERT INTO travel_bookings AS b
           (service, booking_key, booked, cancelled, cancel_requests, cancelled_at)
         VALUES ($1, $2, false, true, 1, now())
         ON CONFLICT (service, booking_key) DO UPDATE SET
           cancelled = true,
           cancel_requests = b.cancel_requests + 1,
           cancels_applied = b.cancels_applied + (b.booked AND NOT b.cancelled)::int,
           cancelled_at = COALESCE(b.cancelled_at, now())",
    )
    .bind(&service)
    .bind(&key)
    .execute(&pool)
    .await;

    match saved {
        Ok(_) => reply(StatusCode::OK, json!({ "cancelled": key })),
        Err(e) => db_error(e),
    }
}

async fn stats(State(pool): State<PgPool>) -> Reply {
    let rows: Result<Vec<(String, String, bool, bool, i32, i32)>, sqlx::Error> = sqlx::query_as(
        "SELECT service, booking_key, booked, cancelled, cancel_requests, cancels_applied
         FROM travel_bookings ORDER BY service, booking_key",
    )
    .fetch_all(&pool)
    .await;

    match rows {
        Ok(rows) => {
            let bookings: Vec<Value> = rows
                .into_iter()
                .map(|(service, key, booked, cancelled, requests, applied)| {
                    json!({
                        "service": service,
                        "key": key,
                        "booked": booked,
                        "cancelled": cancelled,
                        "cancel_requests": requests,
                        "cancels_applied": applied,
                    })
                })
                .collect();
            reply(StatusCode::OK, json!({ "bookings": bookings }))
        }
        Err(e) => db_error(e),
    }
}
