#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

container="${PG_CONTAINER:-pg}"
db="durable_version_$$"
pids=()

docker start "$container" >/dev/null
until docker exec "$container" pg_isready -U postgres -q; do sleep 0.5; done
docker exec "$container" createdb -U postgres "$db"

cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  docker exec "$container" dropdb -U postgres --force "$db"
}
trap cleanup EXIT

export DATABASE_URL="postgres://postgres:pg@localhost:5432/$db"
unset CRASH_AFTER

sql() { docker exec "$container" psql -U postgres -d "$db" -tAqc "$1"; }
expect() {
  local got
  got="$(sql "$2")"
  if [[ "$got" != "$3" ]]; then
    echo "FAIL: $1: expected '$3', got '$got'" >&2
    exit 1
  fi
  echo "ok: $1"
}
wait_for() {
  for _ in $(seq 300); do
    [[ "$(sql "$1")" == "$2" ]] && return 0
    sleep 0.2
  done
  echo "FAIL: timed out waiting for: $1" >&2
  exit 1
}

cargo build -q --bin durablegres --example checkout
target="${CARGO_TARGET_DIR:-target}/debug"
checkout="$target/examples/checkout"

start_worker() {
  DEPLOY="$1" APP_VERSION="$2" "$checkout" work >/dev/null &
  worker=$!
  pids+=("$worker")
}
stop_worker() {
  kill "$1"
  wait "$1" 2>/dev/null || true
}

journals() {
  echo "SELECT count(*) FROM (
    SELECT w.id FROM workflows w JOIN steps s ON s.workflow_id = w.id
    WHERE w.created_at $1 '$cutoff'
    GROUP BY w.id HAVING string_agg(s.name, ',' ORDER BY s.step_id) = '$2') j"
}

echo "=== 1. patching: deploy v2 while 20 v1 workflows sleep"
APP_VERSION=live "$checkout" enqueue 20 >/dev/null
start_worker v1 live
wait_for "SELECT count(*) FROM workflows WHERE wait_reason = 'sleep'" 20
stop_worker "$worker"
cutoff="$(sql "SELECT now()")"
APP_VERSION=live "$checkout" enqueue 5 >/dev/null
start_worker v2 live
wait_for "SELECT count(*) FROM workflows WHERE status = 'SUCCESS'" 25
expect "20 old runs kept the old path" "$(journals '<' 'reserve,durable::sleep,charge')" 20
expect "5 new runs took the new path" "$(journals '>' 'reserve,durable::patch:fraud-check,fraud_check,durable::sleep,charge')" 5
expect "no non-determinism" "SELECT count(*) FROM workflows WHERE status = 'NONDETERMINISTIC'" 0

if [[ -n "${EXPORT_DIR:-}" ]]; then
  for pair in "v1 <" "v2 >"; do
    read -r label op <<<"$pair"
    id="$(sql "SELECT id FROM workflows WHERE created_at $op '$cutoff' LIMIT 1")"
    "$target/durablegres" export "$id" >"$EXPORT_DIR/checkout_$label.json"
  done
fi
old="$(sql "SELECT id FROM workflows WHERE created_at < '$cutoff' LIMIT 1")"
stop_worker "$worker"

echo "=== 2. pinning: a v2 worker leaves v1 workflows alone"
APP_VERSION=v1 "$checkout" enqueue 3 >/dev/null
APP_VERSION=v2 "$checkout" enqueue 1 >/dev/null
start_worker v2 v2
wait_for "SELECT count(*) FROM workflows WHERE app_version = 'v2' AND status = 'SUCCESS'" 1
expect "v1 workflows untouched" "SELECT count(*) FROM workflows WHERE app_version = 'v1' AND status = 'ENQUEUED' AND epoch = 0" 3

echo "=== 3. fork a finished run from step 1 onto v2"
fork="$("$target/durablegres" fork "$old" --from-step 1 --app-version v2 | tail -n 1)"
wait_for "SELECT status FROM workflows WHERE id = '$fork'" SUCCESS
expect "fork reused reserve, then ran the new code" \
  "SELECT string_agg(name, ',' ORDER BY step_id) FROM steps WHERE workflow_id = '$fork'" \
  "reserve,durable::patch:fraud-check,fraud_check,durable::sleep,charge"

echo "=== 4. a v1 worker drains the v1 workflows"
start_worker v1 v1
wait_for "SELECT count(*) FROM workflows WHERE app_version = 'v1' AND status = 'SUCCESS'" 3
echo "ok: v1 drained"

echo "=== ALL PASSED"
