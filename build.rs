use std::{path::Path, process::Command};

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn main() {
    println!("cargo:rerun-if-changed=migrations");

    if let Some(log) = git(&["rev-parse", "--git-path", "logs/HEAD"])
        && Path::new(&log).exists()
    {
        println!("cargo:rerun-if-changed={log}");
    }

    let mut version = std::env::var("CARGO_PKG_VERSION").unwrap();
    if let Some(hash) = git(&["rev-parse", "--short", "HEAD"]) {
        version = format!("{version}+{hash}");
    }
    println!("cargo:rustc-env=DURABLE_APP_VERSION={version}");
}
