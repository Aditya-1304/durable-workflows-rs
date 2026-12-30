#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

repo="$PWD"
container="${PG_CONTAINER:-pg}"
db="durablegres_recording_$$"
work="$(mktemp -d)"
tapes=("${@:-kill-9}")
cargo build -q --bin durablegres --example shop

cleanup() {
  for pid in $(pgrep -x shop); do
    [[ "$(readlink "/proc/$pid/cwd")" == "$work" ]] && kill "$pid"
  done
  docker exec "$container" dropdb -U postgres --force --if-exists "$db"
  rm -rf "$work"
}
trap cleanup EXIT

export DATABASE_URL="postgres://postgres:pg@localhost:5432/$db"
export PATH="$repo/target/debug:$repo/target/debug/examples:$PATH"
export BAT_THEME=ansi BAT_PAGER=
sed -n '/^async fn order/,/^}/p' examples/shop.rs >"$work/order.rs"
cd "$work"
for tape in "${tapes[@]}"; do
  docker exec "$container" createdb -U postgres "$db"
  vhs "$repo/docs/$tape.tape"
  docker exec "$container" dropdb -U postgres --force "$db"
  mv "$tape.gif" "$tape.mp4" "$repo/docs/"
done
