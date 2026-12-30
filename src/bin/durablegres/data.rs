use anyhow::Context;
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::view;

const STATUSES: [&str; 8] = [
    "enqueued",
    "waiting",
    "running",
    "success",
    "error",
    "crashed",
    "cancelled",
    "nondeterministic",
];

#[derive(Serialize, sqlx::FromRow)]
pub struct Listed {
    pub id: Uuid,
    pub name: String,
    pub status: String,
    pub queue_name: String,
    pub wait_reason: Option<String>,
    pub not_before: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub error: Option<String>,
    pub worker_lost: bool,
}

#[derive(Serialize, sqlx::FromRow)]
pub struct VersionCount {
    pub app_version: String,
    pub status: String,
    pub count: i64,
}

#[derive(Serialize, sqlx::FromRow)]
pub struct Workflow {
    pub id: Uuid,
    pub name: String,
    pub status: String,
    pub queue_name: String,
    pub priority: i32,
    pub app_version: String,
    pub epoch: i64,
    pub crashes: i32,
    pub max_recoveries: i32,
    pub executor_id: Option<String>,
    pub worker_lost: bool,
    pub parent_id: Option<Uuid>,
    pub wait_reason: Option<String>,
    pub not_before: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub input: Value,
    pub output: Option<Value>,
    pub error: Option<String>,
}

impl Workflow {
    pub fn finished(&self) -> bool {
        !matches!(self.status.as_str(), "ENQUEUED" | "RUNNING")
    }
}

#[derive(Serialize, sqlx::FromRow)]
pub struct Step {
    pub step_id: i32,
    pub name: String,
    pub kind: String,
    pub attempts: i32,
    pub completed_at: DateTime<Utc>,
    pub output: Option<Value>,
    pub error: Option<String>,
}

#[derive(Serialize, sqlx::FromRow)]
pub struct Child {
    pub id: Uuid,
    pub name: String,
    pub status: String,
    pub wait_reason: Option<String>,
}

#[derive(Serialize)]
pub struct Details {
    #[serde(flatten)]
    pub workflow: Workflow,
    pub steps: Vec<Step>,
    pub children: Vec<Child>,
}

pub async fn find(pool: &PgPool, text: &str, allow_last: bool) -> anyhow::Result<Uuid> {
    if let Ok(id) = text.parse() {
        return Ok(id);
    }
    if text == "last" {
        anyhow::ensure!(
            allow_last,
            "last only works with show and export, use an id here"
        );
        return sqlx::query_scalar("SELECT id FROM workflows ORDER BY created_at DESC LIMIT 1")
            .fetch_optional(pool)
            .await?
            .context("there are no workflows yet");
    }
    let text = text.to_lowercase();
    anyhow::ensure!(
        text.len() >= 4 && text.chars().all(|c| c.is_ascii_hexdigit() || c == '-'),
        "{text} is not a workflow id, see durablegres list"
    );
    let found: Vec<(Uuid, String)> = sqlx::query_as(
        "SELECT id, name FROM workflows
         WHERE right(id::text, length($1)) = $1 OR left(id::text, length($1)) = $1
         ORDER BY created_at DESC LIMIT 6",
    )
    .bind(&text)
    .fetch_all(pool)
    .await?;
    match found.as_slice() {
        [] => anyhow::bail!("no workflow with id {text}, see durablegres list"),
        [(id, _)] => Ok(*id),
        many => {
            let mut message =
                format!("{text} matches several workflows, use the last 8 characters:");
            for (id, name) in many {
                message += &format!("\n  {}  {name}  ({id})", view::short_id(*id));
            }
            anyhow::bail!(message)
        }
    }
}

pub struct Filter<'a> {
    pub status: Option<&'a str>,
    pub name: Option<&'a str>,
    pub queue: Option<&'a str>,
    pub limit: i64,
}

pub async fn list(pool: &PgPool, filter: Filter<'_>) -> anyhow::Result<(Vec<Listed>, i64)> {
    let status = filter.status.map(str::to_lowercase);
    if let Some(status) = &status {
        let hint = crate::args::closest(status, STATUSES);
        anyhow::ensure!(
            STATUSES.contains(&status.as_str()),
            "unknown status {status}{hint}\nUse one of: {}",
            STATUSES.join(", ")
        );
    }
    const MATCHES: &str = "
        ($1::text IS NULL OR status = CASE $1 WHEN 'waiting' THEN 'ENQUEUED' ELSE upper($1) END)
        AND ($1::text IS NULL OR $1 NOT IN ('waiting', 'enqueued')
             OR (wait_reason IS NOT NULL) = ($1 = 'waiting'))
        AND ($2::text IS NULL OR name = $2)
        AND ($3::text IS NULL OR queue_name = $3)";
    let rows = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT id, name, status, queue_name, wait_reason, not_before, created_at, error,
                COALESCE(status = 'RUNNING' AND lease_expires_at < now(), false) AS worker_lost
         FROM workflows WHERE {MATCHES} ORDER BY created_at DESC LIMIT $4"
    )))
    .bind(&status)
    .bind(filter.name)
    .bind(filter.queue)
    .bind(filter.limit)
    .fetch_all(pool)
    .await?;
    let total = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM workflows WHERE {MATCHES}"
    )))
    .bind(&status)
    .bind(filter.name)
    .bind(filter.queue)
    .fetch_one(pool)
    .await?;
    Ok((rows, total))
}

pub async fn by_version(pool: &PgPool) -> sqlx::Result<Vec<VersionCount>> {
    sqlx::query_as(
        "SELECT app_version, status, count(*) AS count FROM workflows
         GROUP BY app_version, status
         ORDER BY app_version, status",
    )
    .fetch_all(pool)
    .await
}

pub async fn details(pool: &PgPool, id: Uuid) -> anyhow::Result<Details> {
    let workflow = sqlx::query_as(
        "SELECT id, name, status, queue_name, priority, app_version, epoch, crashes,
                max_recoveries, executor_id, parent_id, wait_reason, not_before, created_at,
                updated_at, input, output, error,
                COALESCE(status = 'RUNNING' AND lease_expires_at < now(), false) AS worker_lost
         FROM workflows WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?
    .with_context(|| format!("no workflow with id {id}, see durablegres list"))?;

    let steps = sqlx::query_as(
        "SELECT step_id, name, kind, attempts, completed_at, output, error
         FROM steps WHERE workflow_id = $1 ORDER BY step_id",
    )
    .bind(id)
    .fetch_all(pool)
    .await?;

    let children = sqlx::query_as(
        "SELECT w.id, w.name, w.status, w.wait_reason FROM steps s
         JOIN workflows w ON w.id = (s.output #>> '{}')::uuid
         WHERE s.workflow_id = $1 AND s.kind = 'child' AND s.output IS NOT NULL
         ORDER BY s.step_id",
    )
    .bind(id)
    .fetch_all(pool)
    .await?;

    Ok(Details {
        workflow,
        steps,
        children,
    })
}

pub async fn app_version(pool: &PgPool, id: Uuid) -> anyhow::Result<String> {
    sqlx::query_scalar("SELECT app_version FROM workflows WHERE id = $1")
        .bind(id)
        .fetch_optional(pool)
        .await?
        .with_context(|| format!("no workflow with id {id}, see durablegres list"))
}
