#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

container="${PG_CONTAINER:-pg}"
db="durable_day6_$$"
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
reset() { sql "TRUNCATE steps, notifications, workflow_events, workflows, travel_bookings CASCADE"; }

cargo build -q -p fake-travel
cargo build -q --example trip
target="${CARGO_TARGET_DIR:-target}/debug"
trip="$target/examples/trip"

"$target/fake-travel" &
pids+=($!)
until curl -sf http://127.0.0.1:4001/stats >/dev/null; do sleep 0.2; done
"$trip" recover

order="SELECT string_agg(service, ',' ORDER BY cancelled_at) FROM travel_bookings WHERE cancels_applied = 1"
final="SELECT status || ' ' || split_part(error, ':', 1) FROM workflows"
twice="SELECT count(*) FROM travel_bookings WHERE cancels_applied > 1"

echo "=== 1. car fails"
"$trip" start cars
expect "workflow ends compensated" "$final" "ERROR compensated"
expect "hotel cancelled, then flight" "$order" "hotels,flights"

echo "=== 2. crash while undoing"
reset
CRASH_AFTER=compensate:book_hotel "$trip" start cars && exit 1
"$trip" recover
expect "workflow ends compensated" "$final" "ERROR compensated"
expect "hotel cancelled, then flight" "$order" "hotels,flights"
expect "no cancel applied twice" "$twice" "0"
expect "hotel cancel was retried" "SELECT cancel_requests FROM travel_bookings WHERE service = 'hotels'" "2"

echo "=== 3. fan-out, worker killed partway"
reset
"$trip" fanout
"$trip" work &
worker=$!
until [[ "$(sql "SELECT count(*) FROM travel_bookings")" -ge 10 ]]; do sleep 0.1; done
kill -9 "$worker"
wait "$worker" 2>/dev/null || true
echo "killed with $(sql "SELECT count(*) FROM travel_bookings") of 50 booked"
"$trip" work &
pids+=($!)
for _ in $(seq 300); do
  [[ "$(sql "SELECT status FROM workflows WHERE name = 'fanout'")" == "SUCCESS" ]] && break
  sleep 0.2
done
expect "parent collected 50 results" "SELECT status || ' ' || output::text FROM workflows WHERE name = 'fanout'" "SUCCESS 50"
expect "50 children succeeded" "SELECT count(*) FROM workflows WHERE name = 'leg' AND status = 'SUCCESS'" "50"
expect "50 bookings, none duplicated" "SELECT count(*) FROM travel_bookings" "50"

echo "=== ALL PASSED"
