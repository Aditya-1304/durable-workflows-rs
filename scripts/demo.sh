#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

container="${PG_CONTAINER:-pg}"
db="durablegres_demo_$$"
cargo build -q --bin durablegres --example demo

docker exec "$container" createdb -U postgres "$db"
trap 'docker exec "$container" dropdb -U postgres --force "$db"' EXIT

export DATABASE_URL="postgres://postgres:pg@localhost:5432/$db"
export PATH="$PWD/target/debug:$PWD/target/debug/examples:$PATH"
durablegres list
vhs docs/demo.tape
