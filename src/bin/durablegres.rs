use std::io::{ErrorKind, Write};

use anyhow::Context;
use chrono::{DateTime, Utc};
use durablegres::{fixture, queue, signal, version};
use serde::Serialize;
use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;

const HELP: &str = "Inspect and control durablegres workflows

Usage: durablegres [--json] <command>

Commands:
  list [--waiting | --by-version]
      Show the 50 newest workflows, only waiting ones, or counts per version
  show <workflow-id>
      Show one workflow with its steps, parent and children
  signal <workflow-id> <topic> '<json>' [message-id]
      Send a message to a workflow; the same message id is delivered once
  cancel <workflow-id>
      Stop a queued, waiting or running workflow
  resume <workflow-id>
      Queue a CRASHED workflow again
  fork <workflow-id> --from-step <n> [--app-version <version>]
      Copy a workflow and run it again from step n
  export <workflow-id>
      Print a workflow's journal as a replay test fixture

Options:
  --json         Print JSON
  -h, --help     Print this help
  -V, --version  Print the version

Environment:
  DATABASE_URL   Default: postgres://postgres:pg@localhost:5432/postgres";

const SHORT: usize = 60;
const TIME: &str = "%Y-%m-%d %H:%M:%S UTC";

macro_rules! outln {
    ($($text:tt)*) => {
        if let Err(e) = writeln!(std::io::stdout(), $($text)*) {
            std::process::exit(i32::from(e.kind() != ErrorKind::BrokenPipe));
        }
    };
}

#[derive(Serialize, sqlx::FromRow)]
struct Listed {
    id: Uuid,
    name: String,
    status: String,
    wait_reason: Option<String>,
    not_before: Option<DateTime<Utc>>,
}

#[derive(Serialize, sqlx::FromRow)]
struct VersionCount {
    app_version: String,
    status: String,
    count: i64,
}

#[derive(Serialize, sqlx::FromRow)]
struct Workflow {
    id: Uuid,
    name: String,
    status: String,
    queue_name: String,
    priority: i32,
    app_version: String,
    epoch: i64,
    crashes: i32,
    max_recoveries: i32,
    executor_id: Option<String>,
    parent_id: Option<Uuid>,
    wait_reason: Option<String>,
    not_before: Option<DateTime<Utc>>,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    input: Value,
    output: Option<Value>,
    error: Option<String>,
}

#[derive(Serialize, sqlx::FromRow)]
struct Step {
    step_id: i32,
    name: String,
    kind: String,
    attempts: i32,
    completed_at: DateTime<Utc>,
    output: Option<Value>,
    error: Option<String>,
}

#[derive(Serialize, sqlx::FromRow)]
struct Child {
    id: Uuid,
    name: String,
    status: String,
}

#[derive(Serialize)]
struct Details {
    #[serde(flatten)]
    workflow: Workflow,
    steps: Vec<Step>,
    children: Vec<Child>,
}

async fn details(pool: &PgPool, id: Uuid) -> anyhow::Result<Details> {
    let workflow = sqlx::query_as(
        "SELECT id, name, status, queue_name, priority, app_version, epoch, crashes,
                max_recoveries, executor_id, parent_id, wait_reason, not_before, created_at,
                updated_at, input, output, error
         FROM workflows WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?
    .with_context(|| format!("no workflow with id {id}"))?;

    let steps = sqlx::query_as(
        "SELECT step_id, name, kind, attempts, completed_at, output, error
         FROM steps WHERE workflow_id = $1 ORDER BY step_id",
    )
    .bind(id)
    .fetch_all(pool)
    .await?;

    let children = sqlx::query_as(
        "SELECT w.id, w.name, w.status FROM steps s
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

fn shorten(text: &str) -> String {
    let line = text.replace(['\n', '\r'], " ");
    if line.chars().count() <= SHORT {
        return line;
    }
    let start: String = line.chars().take(SHORT).collect();
    format!("{start}...")
}

fn field(name: &str, value: impl std::fmt::Display) {
    outln!("{name:<10} {value}");
}

fn print_details(details: &Details) {
    let w = &details.workflow;
    field("id", w.id);
    field("name", &w.name);
    field("status", &w.status);
    field(
        "queue",
        format!("{} (priority {})", w.queue_name, w.priority),
    );
    field("version", &w.app_version);
    field("epoch", w.epoch);
    if w.crashes > 0 {
        field(
            "crashes",
            format!("{} (limit {})", w.crashes, w.max_recoveries),
        );
    }
    if let Some(worker) = &w.executor_id {
        field("worker", worker);
    }
    if let Some(parent) = w.parent_id {
        field("parent", parent);
    }
    if w.status == "ENQUEUED"
        && let (Some(reason), Some(until)) = (&w.wait_reason, w.not_before)
    {
        field("waiting", format!("{reason} until {}", until.format(TIME)));
    }
    field("created", w.created_at.format(TIME));
    field("updated", w.updated_at.format(TIME));
    field("input", shorten(&w.input.to_string()));
    if let Some(output) = &w.output {
        field("output", shorten(&output.to_string()));
    }
    if let Some(error) = &w.error {
        field("error", error);
    }

    if !details.steps.is_empty() {
        outln!("\nsteps (time since the workflow was created)");
    }
    for step in &details.steps {
        let after = (step.completed_at - w.created_at).num_milliseconds() as f64 / 1000.0;
        let result = match (&step.error, &step.output) {
            (Some(error), _) => format!("error: {}", shorten(error)),
            (None, Some(output)) => shorten(&output.to_string()),
            (None, None) => "-".to_string(),
        };
        let attempts = match step.attempts {
            1 => String::new(),
            n => format!(" ({n} attempts)"),
        };
        outln!(
            "{:>4}  {after:>9.3}s  {:<13} {:<24} {result}{attempts}",
            step.step_id,
            step.kind,
            step.name
        );
    }

    if !details.children.is_empty() {
        outln!("\nchildren");
    }
    for child in &details.children {
        outln!("  {}  {:<16} {}", child.id, child.name, child.status);
    }
}

fn print_json(value: &impl Serialize) -> anyhow::Result<()> {
    outln!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}

fn say(json: bool, value: Value, text: String) -> anyhow::Result<()> {
    if json {
        return print_json(&value);
    }
    outln!("{text}");
    Ok(())
}

fn wrong_usage() -> ! {
    eprintln!("unknown command or arguments, see durablegres --help");
    std::process::exit(2);
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let json = args.iter().position(|arg| arg == "--json");
    if let Some(position) = json {
        args.remove(position);
    }
    let json = json.is_some();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();

    match args.as_slice() {
        ["-h" | "--help" | "help"] | [_, "-h" | "--help"] => {
            outln!("{HELP}");
            return Ok(());
        }
        ["-V" | "--version"] => {
            outln!("durablegres {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        [] => {
            eprintln!("{HELP}");
            std::process::exit(2);
        }
        ["list"]
        | ["list", "--waiting" | "--by-version"]
        | ["show" | "cancel" | "resume" | "export", _]
        | ["signal", _, _, _]
        | ["signal", _, _, _, _]
        | ["fork", _, "--from-step", _]
        | ["fork", _, "--from-step", _, "--app-version", _] => {}
        _ => wrong_usage(),
    }

    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost:5432/postgres".to_string());
    let pool = durablegres::connect(&url).await?;

    match args.as_slice() {
        ["signal", id, topic, payload, rest @ ..] => {
            let id: Uuid = id.parse()?;
            let payload = serde_json::from_str(payload).context("the payload is not JSON")?;
            let message_id = rest
                .first()
                .map_or_else(|| Uuid::new_v4().to_string(), |m| m.to_string());
            let sent = signal::send(&pool, id, topic, payload, &message_id).await?;
            let text = match sent {
                true => format!("sent {message_id}"),
                false => format!("duplicate {message_id}, ignored"),
            };
            say(
                json,
                json!({ "message_id": message_id, "sent": sent }),
                text,
            )?;
        }
        ["cancel", id] => {
            let id: Uuid = id.parse()?;
            let cancelled = queue::cancel(&pool, id).await?;
            let text = match cancelled {
                true => format!("cancelled {id}"),
                false => format!("{id} is not waiting or running, nothing to cancel"),
            };
            say(json, json!({ "id": id, "cancelled": cancelled }), text)?;
        }
        ["resume", id] => {
            let id: Uuid = id.parse()?;
            let resumed = queue::resume(&pool, id).await?;
            let text = match resumed {
                true => format!("resumed {id}"),
                false => format!("{id} is not CRASHED, nothing to resume"),
            };
            say(json, json!({ "id": id, "resumed": resumed }), text)?;
        }
        ["show", id] => {
            let details = details(&pool, id.parse()?).await?;
            match json {
                true => print_json(&details)?,
                false => print_details(&details),
            }
        }
        ["export", id] => print_json(&fixture::export(&pool, id.parse()?).await?)?,
        ["fork", id, _, step, rest @ ..] => {
            let app_version = rest.get(1).copied().unwrap_or(version::DEFAULT);
            let forked = queue::fork(&pool, id.parse()?, step.parse()?, app_version).await?;
            say(json, json!({ "id": forked }), forked.to_string())?;
        }
        ["list", "--by-version"] => {
            let rows: Vec<VersionCount> = sqlx::query_as(
                "SELECT app_version, status, count(*) AS count FROM workflows
                 GROUP BY app_version, status
                 ORDER BY app_version, status",
            )
            .fetch_all(&pool)
            .await?;
            if json {
                return print_json(&rows);
            }
            for row in rows {
                outln!("{:<20} {:<16} {}", row.app_version, row.status, row.count);
            }
        }
        ["list", rest @ ..] => {
            let rows: Vec<Listed> = sqlx::query_as(
                "SELECT id, name, status, wait_reason, not_before
                 FROM workflows
                 WHERE NOT $1 OR (status = 'ENQUEUED' AND wait_reason IS NOT NULL)
                 ORDER BY created_at DESC
                 LIMIT 50",
            )
            .bind(!rest.is_empty())
            .fetch_all(&pool)
            .await?;
            if json {
                return print_json(&rows);
            }
            for row in rows {
                outln!(
                    "{}  {:<16} {:<10} {:<20} {}",
                    row.id,
                    row.name,
                    row.status,
                    row.wait_reason.as_deref().unwrap_or("-"),
                    row.not_before
                        .map_or_else(|| "-".to_string(), |at| at.to_string())
                );
            }
        }
        _ => wrong_usage(),
    }
    Ok(())
}
