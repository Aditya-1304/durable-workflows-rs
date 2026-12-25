#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

mode="${1:-}"
if [[ -n "$mode" && "$mode" != "--quick" ]]; then
  echo "usage: $0 [--quick]" >&2
  exit 2
fi

container="${PG_CONTAINER:-pg}"
db="durable_test_$$"

docker start "$container" >/dev/null
until docker exec "$container" pg_isready -U postgres -q; do sleep 0.5; done
docker exec "$container" createdb -U postgres "$db"
trap 'docker exec "$container" dropdb -U postgres --force "$db"' EXIT

export DATABASE_URL="postgres://postgres:pg@localhost:5432/$db"
unset CRASH_AFTER CRASH_QUEUE

echo "=== all tests"
cargo test --workspace

if [[ "$mode" != "--quick" ]]; then
  echo "=== long proofs: 2 minute sleep and 10,000 sleepers"
  cargo test --release --test timers_signals -- --ignored --test-threads=1 --nocapture
fi

echo "=== ALL PASSED"
