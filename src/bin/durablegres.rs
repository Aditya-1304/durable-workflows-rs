use durablegres::{fixture, queue, signal, version};
use uuid::Uuid;

const USAGE: &str = "usage:
  durablegres signal <workflow-id> <topic> '<json>' [message-id]
  durablegres list [--waiting | --by-version]
  durablegres cancel <workflow-id>
  durablegres resume <workflow-id>
  durablegres export <workflow-id>
  durablegres fork <workflow-id> --from-step <n> [--app-version <version>]";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost:5432/postgres".to_string());
    let pool = durablegres::connect(&url).await?;
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();

    match args.as_slice() {
        ["signal", id, topic, json, rest @ ..] if rest.len() <= 1 => {
            let id: Uuid = id.parse()?;
            let payload = serde_json::from_str(json)?;
            let message_id = rest
                .first()
                .map_or_else(|| Uuid::new_v4().to_string(), |m| m.to_string());
            if signal::send(&pool, id, topic, payload, &message_id).await? {
                println!("sent {message_id}");
            } else {
                println!("duplicate {message_id}, ignored");
            }
        }
        ["cancel", id] => {
            let id: Uuid = id.parse()?;
            if queue::cancel(&pool, id).await? {
                println!("cancelled {id}");
            } else {
                println!("{id} is not waiting or running, nothing to cancel");
            }
        }
        ["resume", id] => {
            let id: Uuid = id.parse()?;
            if queue::resume(&pool, id).await? {
                println!("resumed {id}");
            } else {
                println!("{id} is not CRASHED, nothing to resume");
            }
        }
        ["export", id] => {
            let fixture = fixture::export(&pool, id.parse()?).await?;
            println!("{}", serde_json::to_string_pretty(&fixture)?);
        }
        ["fork", id, "--from-step", step, rest @ ..]
            if matches!(rest, [] | ["--app-version", _]) =>
        {
            let app_version = rest.get(1).copied().unwrap_or(version::DEFAULT);
            let forked = queue::fork(&pool, id.parse()?, step.parse()?, app_version).await?;
            println!("{forked}");
        }
        ["list", "--by-version"] => {
            let rows: Vec<(String, String, i64)> = sqlx::query_as(
                "SELECT app_version, status, count(*) FROM workflows
                     GROUP BY app_version, status
                     ORDER BY app_version, status",
            )
            .fetch_all(&pool)
            .await?;
            for (version, status, count) in rows {
                println!("{version:<20} {status:<16} {count}");
            }
        }
        ["list", rest @ ..] if matches!(rest, [] | ["--waiting"]) => {
            let rows: Vec<(Uuid, String, String, Option<String>, Option<String>)> = sqlx::query_as(
                "SELECT id, name, status, wait_reason, not_before::text
                     FROM workflows
                     WHERE NOT $1 OR (status = 'ENQUEUED' AND wait_reason IS NOT NULL)
                     ORDER BY created_at DESC
                     LIMIT 50",
            )
            .bind(!rest.is_empty())
            .fetch_all(&pool)
            .await?;
            for (id, name, status, reason, wake) in rows {
                println!(
                    "{id}  {name:<16} {status:<10} {:<20} {}",
                    reason.as_deref().unwrap_or("-"),
                    wake.as_deref().unwrap_or("-")
                );
            }
        }
        _ => eprintln!("{USAGE}"),
    }
    Ok(())
}
