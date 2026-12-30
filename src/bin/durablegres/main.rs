use std::{
    io::{ErrorKind, IsTerminal, Write},
    time::Duration,
};

use anyhow::Context;
use durablegres::{fixture, queue, signal};
use serde::Serialize;
use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;

mod args;
mod data;
mod view;

use args::{Args, Request};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const REFRESH: Duration = Duration::from_millis(500);

fn say(text: &str) {
    if let Err(e) = writeln!(std::io::stdout(), "{text}") {
        std::process::exit(i32::from(e.kind() != ErrorKind::BrokenPipe));
    }
}

fn say_json(value: &impl Serialize) -> anyhow::Result<()> {
    say(&serde_json::to_string_pretty(value)?);
    Ok(())
}

fn answer(json: bool, value: Value, text: String) -> anyhow::Result<()> {
    if json {
        return say_json(&value);
    }
    say(&text);
    Ok(())
}

async fn connect() -> anyhow::Result<PgPool> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost:5432/postgres".to_string());
    durablegres::pool_options()
        .max_connections(2)
        .acquire_timeout(CONNECT_TIMEOUT)
        .connect(&url)
        .await
        .context("could not connect to Postgres, check DATABASE_URL and that it is running")
}

fn explain(error: anyhow::Error) -> anyhow::Error {
    let code = error
        .downcast_ref::<sqlx::Error>()
        .and_then(|e| e.as_database_error()?.code().map(|code| code.to_string()));
    match code.as_deref() {
        Some("42P01") => {
            error.context("this database has no durablegres tables, start your application first")
        }
        Some("42703") => error.context(
            "this database was set up by another durablegres version, update your application or this command",
        ),
        _ => error,
    }
}

async fn show(pool: &PgPool, id: Uuid, args: &Args) -> anyhow::Result<()> {
    if args.json {
        return say_json(&data::details(pool, id).await?);
    }
    let watch = args.has("--watch");
    let clear = watch && std::io::stdout().is_terminal();
    let mut shown = String::new();
    loop {
        let details = data::details(pool, id).await?;
        let text = view::show(&details).join("\n");
        if clear {
            let start = if shown.is_empty() { "\x1b[2J" } else { "" };
            let text = text.replace('\n', "\x1b[K\n");
            say(&format!("{start}\x1b[H{text}\x1b[K\x1b[J"));
        } else if text != shown {
            say(&text);
        }
        if !watch || details.workflow.finished() {
            return Ok(());
        }
        shown = text;
        tokio::time::sleep(REFRESH).await;
    }
}

async fn list(pool: &PgPool, args: &Args) -> anyhow::Result<()> {
    if args.has("--by-version") {
        let rows = data::by_version(pool).await?;
        if args.json {
            return say_json(&rows);
        }
        for row in rows {
            say(&format!(
                "{:<24} {:<16} {}",
                row.app_version, row.status, row.count
            ));
        }
        return Ok(());
    }
    let limit = args.option("--limit").unwrap_or("20");
    let limit = limit.parse().ok().filter(|limit| *limit > 0);
    let filter = data::Filter {
        status: args
            .option("--status")
            .or(args.has("--waiting").then_some("waiting")),
        name: args.option("--name"),
        queue: args.option("--queue"),
        limit: limit.context("--limit must be a positive number")?,
    };
    let (rows, total) = data::list(pool, filter).await?;
    if args.json {
        return say_json(&rows);
    }
    say(&view::list(&rows, total).join("\n"));
    Ok(())
}

async fn run(args: Args) -> anyhow::Result<()> {
    let json = args.json;
    anyhow::ensure!(
        !(json && args.has("--watch")),
        "--watch and --json cannot be used together"
    );
    let payload: Option<Value> = match args.command.name {
        "signal" => Some(serde_json::from_str(&args.values[2]).with_context(|| {
            let text = &args.values[2];
            format!(
                "{text} is not JSON; text needs double quotes inside single quotes: '\"{text}\"'"
            )
        })?),
        _ => None,
    };

    let pool = connect().await?;
    if args.command.name == "list" {
        return list(&pool, &args).await;
    }
    let reads = matches!(args.command.name, "show" | "export");
    let id = data::find(&pool, &args.values[0], reads).await?;

    match args.command.name {
        "show" => show(&pool, id, &args).await,
        "export" => say_json(&fixture::export(&pool, id).await?),
        "cancel" => {
            let cancelled = queue::cancel(&pool, id).await?;
            let text = match cancelled {
                true => format!("cancelled {id}"),
                false => format!("{id} is not waiting or running, nothing to cancel"),
            };
            answer(json, json!({ "id": id, "cancelled": cancelled }), text)
        }
        "resume" => {
            let resumed = queue::resume(&pool, id).await?;
            let text = match resumed {
                true => format!("resumed {id}"),
                false => format!("{id} is not CRASHED, nothing to resume"),
            };
            answer(json, json!({ "id": id, "resumed": resumed }), text)
        }
        "fork" => {
            let step = args.option("--from-step").unwrap_or_default();
            let step = step
                .parse()
                .with_context(|| format!("--from-step must be a number, not {step}"))?;
            let version = match args.option("--app-version") {
                Some(version) => version.to_string(),
                None => data::app_version(&pool, id).await?,
            };
            let forked = queue::fork(&pool, id, step, &version).await?;
            answer(json, json!({ "id": forked }), forked.to_string())
        }
        _ => {
            let topic = &args.values[1];
            let message_id = match args.values.get(3) {
                Some(message_id) => message_id.clone(),
                None => Uuid::new_v4().to_string(),
            };
            let payload = payload.unwrap_or_default();
            let sent = signal::send(&pool, id, topic, payload, &message_id).await?;
            let text = match sent {
                true => format!("sent {message_id}"),
                false => format!("duplicate {message_id}, ignored"),
            };
            answer(
                json,
                json!({ "message_id": message_id, "sent": sent }),
                text,
            )
        }
    }
}

#[tokio::main]
async fn main() {
    let args = match args::parse(std::env::args().skip(1).collect()) {
        Ok(Request::Run(args)) => args,
        Ok(Request::Help(None)) => return say(&args::general_help()),
        Ok(Request::Help(Some(command))) => return say(&args::command_help(command)),
        Ok(Request::Version) => return say(&format!("durablegres {}", env!("CARGO_PKG_VERSION"))),
        Err(problem) => {
            eprintln!("{problem}");
            std::process::exit(2);
        }
    };
    if let Err(e) = run(args).await {
        eprintln!("error: {:#}", explain(e));
        std::process::exit(1);
    }
}
