use std::process::{Output, Stdio};

use durablegres::{executor, registry::Registry, retry::StepOptions};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::process::Command;
use uuid::Uuid;

async fn cli(args: &[&str]) -> anyhow::Result<Output> {
    Ok(Command::new(env!("CARGO_BIN_EXE_durablegres"))
        .args(args)
        .output()
        .await?)
}

async fn json_from(args: &[&str]) -> anyhow::Result<Value> {
    let out = cli(args).await?;
    anyhow::ensure!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(serde_json::from_slice(&out.stdout)?)
}

async fn setup(workflow: &str) -> anyhow::Result<(PgPool, Uuid)> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost:5432/postgres".into());
    let pool = durablegres::connect(&url).await?;
    let mut registry = Registry::new();
    registry.register("shown", |ctx, _: Value| {
        Box::pin(async move {
            ctx.start_child("helper", &json!(null)).await?;
            ctx.step("long", || async { Ok("x".repeat(500)) }).await?;
            let mut calls = 0;
            ctx.step_with_options("flaky", StepOptions::retries(3), || {
                calls += 1;
                let ok = calls == 2;
                async move {
                    anyhow::ensure!(ok, "first call fails");
                    Ok(())
                }
            })
            .await?;
            ctx.step("broken", || async {
                Err::<(), _>(anyhow::anyhow!("card declined"))
            })
            .await
        })
    });
    registry.register("plain", |ctx, _: Value| {
        Box::pin(async move {
            ctx.step("fine", || async { Ok(1) }).await?;
            ctx.step("broken", || async { Err::<(), _>(anyhow::anyhow!("no")) })
                .await
        })
    });
    let id = executor::start_workflow(&pool, &registry, workflow, json!({ "n": 1 })).await?;
    Ok((pool, id))
}

#[tokio::test]
async fn show_prints_a_workflow_with_its_steps_and_children() -> anyhow::Result<()> {
    let (_pool, id) = setup("shown").await?;
    let id = id.to_string();

    let details = json_from(&["--json", "show", &id]).await?;
    assert_eq!(details["id"], id.as_str());
    assert_eq!(details["status"], "ERROR");
    assert_eq!(details["input"], json!({ "n": 1 }));
    assert_eq!(details["steps"].as_array().unwrap().len(), 4);
    assert_eq!(details["steps"][1]["output"], "x".repeat(500));
    assert_eq!(details["steps"][2]["attempts"], 2);
    let child = &details["children"][0];
    assert_eq!(child["name"], "helper");

    let text = String::from_utf8(cli(&["show", &id]).await?.stdout)?;
    for part in [
        "ERROR",
        "(2 attempts)",
        "card declined",
        "start child helper",
        "helper",
    ] {
        assert!(text.contains(part), "no {part} in\n{text}");
    }
    assert!(!text.contains(&"x".repeat(100)), "{text}");

    let mut unread = Command::new(env!("CARGO_BIN_EXE_durablegres"))
        .args(["show", &id])
        .stdout(Stdio::piped())
        .spawn()?;
    drop(unread.stdout.take());
    assert!(unread.wait().await?.success());

    let child = child["id"].as_str().unwrap();
    let shown = json_from(&["show", child, "--json"]).await?;
    assert_eq!(shown["parent_id"], id.as_str());
    let cancelled = json_from(&["cancel", child, "--json"]).await?;
    assert_eq!(cancelled, json!({ "id": child, "cancelled": true }));
    let listed = json_from(&["list", "--json"]).await?;
    assert!(listed.as_array().is_some_and(|rows| !rows.is_empty()));
    Ok(())
}

#[tokio::test]
async fn short_ids_and_filters_find_workflows() -> anyhow::Result<()> {
    let (pool, id) = setup("plain").await?;
    let queue = format!("test-cli-{}", Uuid::new_v4());
    sqlx::query("UPDATE workflows SET queue_name = $2, app_version = 'theirs' WHERE id = $1")
        .bind(id)
        .bind(&queue)
        .execute(&pool)
        .await?;
    let id = id.to_string();

    let shown = json_from(&["show", &id[28..], "--json"]).await?;
    assert_eq!(shown["id"], id.as_str());
    json_from(&["show", "last", "--json"]).await?;

    for (status, count) in [("error", 1), ("running", 0), ("waiting", 0)] {
        let args = ["list", "--queue", &queue, "--status", status, "--json"];
        let rows = json_from(&args).await?;
        assert_eq!(rows.as_array().unwrap().len(), count, "{status}");
    }

    let text = String::from_utf8(cli(&["show", &id]).await?.stdout)?;
    assert!(text.contains("--from-step 1"), "{text}");
    let forked = json_from(&["fork", &id[28..], "--from-step", "1", "--json"]).await?;
    let forked = forked["id"].as_str().unwrap().to_string();
    let copy = json_from(&["show", &forked, "--json"]).await?;
    assert_eq!(copy["app_version"], "theirs");
    cli(&["cancel", &forked]).await?;
    Ok(())
}

#[tokio::test]
async fn the_cli_does_not_create_tables() -> anyhow::Result<()> {
    let (pool, _) = setup("plain").await?;
    let database = format!("cli_{}", Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {database}")))
        .execute(&pool)
        .await?;
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pg@localhost:5432/postgres".into());
    let (server, _) = url.rsplit_once('/').unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_durablegres"))
        .arg("list")
        .env("DATABASE_URL", format!("{server}/{database}"))
        .output()
        .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {database} WITH (FORCE)"
    )))
    .execute(&pool)
    .await?;
    assert_eq!(out.status.code(), Some(1));
    let message = String::from_utf8(out.stderr)?;
    assert!(message.contains("no durablegres tables"), "{message}");
    Ok(())
}

#[tokio::test]
async fn wrong_usage_fails_and_help_needs_no_database() -> anyhow::Result<()> {
    for args in [&["shwo"][..], &["show"], &["list", "--wating"], &[]] {
        assert_eq!(cli(args).await?.status.code(), Some(2), "{args:?}");
    }
    for (args, hint) in [
        (&["shwo", "last"][..], "did you mean show?"),
        (&["list", "--wating"], "did you mean --waiting?"),
        (&["fork", "last"], "needs --from-step"),
        (&["list", "--status", "eror"], "did you mean error?"),
        (&["show", "abc"], "not a workflow id"),
        (&["cancel", "last"], "last only works with"),
        (&["signal", "last", "approval", "yes"], "is not JSON"),
    ] {
        let message = String::from_utf8(cli(args).await?.stderr)?;
        assert!(message.contains(hint), "{args:?}: {message}");
    }
    let missing = cli(&["show", &Uuid::new_v4().to_string()]).await?;
    assert_eq!(missing.status.code(), Some(1));

    for args in [&["--help"][..], &["show", "--help"], &["--version"]] {
        let out = Command::new(env!("CARGO_BIN_EXE_durablegres"))
            .args(args)
            .env("DATABASE_URL", "postgres://nobody@127.0.0.1:1/none")
            .output()
            .await?;
        assert!(out.status.success() && !out.stdout.is_empty(), "{args:?}");
    }
    Ok(())
}
