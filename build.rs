use std::{path::Path, process::Command};

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn is_own_repository() -> bool {
    let package = std::env::var("CARGO_MANIFEST_DIR").unwrap();
    git(&["rev-parse", "--show-toplevel"]).is_some_and(|root| {
        match (
            Path::new(&root).canonicalize(),
            Path::new(&package).canonicalize(),
        ) {
            (Ok(root), Ok(package)) => root == package,
            _ => false,
        }
    })
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=migrations");

    let own_repository = is_own_repository();
    if own_repository
        && let Some(log) = git(&["rev-parse", "--git-path", "logs/HEAD"])
        && Path::new(&log).exists()
    {
        println!("cargo:rerun-if-changed={log}");
    }

    let mut version = std::env::var("CARGO_PKG_VERSION").unwrap();
    if own_repository && let Some(hash) = git(&["rev-parse", "--short", "HEAD"]) {
        version = format!("{version}+{hash}");
    }
    println!("cargo:rustc-env=DURABLE_APP_VERSION={version}");
}
