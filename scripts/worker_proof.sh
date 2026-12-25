#!/usr/bin/env bash
set -uo pipefail
cd "$(dirname "$0")/.."

WORKFLOWS=${WORKFLOWS:-1000}
WORKERS=${WORKERS:-4}
KILL_EVERY=${KILL_EVERY:-2}
DB=durable_proof
export DATABASE_URL="postgres://postgres:pg@localhost:5432/$DB"
export RUST_LOG=info
LOGS=target/worker_proof
BIN=target/debug/examples/worker
PIDS=()
RESULTS=()
FAILED=0

sql() { docker exec pg psql -U postgres -d "$DB" -tAc "$1"; }
say() { printf '\n== %s ==\n' "$*"; }
die() { echo "ERROR: $*" >&2; exit 1; }

check() {
  if [ "$2" = "$3" ]; then
    RESULTS+=("PASS  $1 ($3)")
  else
    RESULTS+=("FAIL  $1 (expected $2, got $3)")
    FAILED=1
  fi
}

stop_workers() {
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] || continue
    kill -CONT "$pid" 2>/dev/null
    kill -9 "$pid" 2>/dev/null
    wait "$pid" 2>/dev/null
  done
  PIDS=()
}
trap stop_workers EXIT
trap 'exit 130' INT TERM

fresh_database() {
  docker exec pg psql -U postgres -qc "DROP DATABASE IF EXISTS $DB WITH (FORCE)" >/dev/null 2>&1
  docker exec pg psql -U postgres -qc "CREATE DATABASE $DB" >/dev/null || die "cannot create $DB"
}

say "setup"
docker start pg >/dev/null 2>&1 ||
  docker run -d --name pg -e POSTGRES_PASSWORD=pg -p 5432:5432 postgres:17 >/dev/null ||
  die "cannot start Postgres"
for _ in $(seq 60); do
  docker exec pg pg_isready -h 127.0.0.1 -U postgres -q && break
  sleep 1
done
mkdir -p "$LOGS"
rm -f "$LOGS"/*.log
fresh_database
cargo build --all-targets 2>"$LOGS/build.log" || die "build failed, see $LOGS/build.log"

say "cargo test"
if cargo test >"$LOGS/test.log" 2>&1; then tests=ok; else tests=failed; fi
grep -E '^test ' "$LOGS/test.log"
check "cargo test" ok "$tests"

say "chaos: $WORKFLOWS workflows, $WORKERS workers, kill -9 every ${KILL_EVERY}s"
fresh_database
"$BIN" enqueue "$WORKFLOWS" || die "enqueue failed"
for i in $(seq 0 $((WORKERS - 1))); do
  "$BIN" work >>"$LOGS/chaos-$i.log" 2>&1 &
  PIDS[i]=$!
done

kills=0
started=$SECONDS
while :; do
  sleep "$KILL_EVERY"
  left=$(sql "SELECT count(*) FROM workflows WHERE status IN ('ENQUEUED','RUNNING')")
  printf '\r%4ss  unfinished: %-5s kills: %-4s' $((SECONDS - started)) "$left" "$kills"
  [ "$left" = "0" ] && break
  [ $((SECONDS - started)) -ge 600 ] && break
  i=$((RANDOM % WORKERS))
  kill -9 "${PIDS[i]}" 2>/dev/null
  wait "${PIDS[i]}" 2>/dev/null
  kills=$((kills + 1))
  "$BIN" work >>"$LOGS/chaos-$i.log" 2>&1 &
  PIDS[i]=$!
done
echo
stop_workers

check "chaos: workflows ending SUCCESS" "$WORKFLOWS" "$(sql "SELECT count(*) FROM workflows WHERE status='SUCCESS'")"
check "chaos: checkpointed steps" "$((WORKFLOWS * 3))" "$(sql "SELECT count(*) FROM steps")"
check "chaos: duplicated steps" 0 "$(sql "SELECT count(*) FROM (SELECT 1 FROM steps GROUP BY workflow_id, step_id HAVING count(*) > 1) d")"
reclaimed=$(sql "SELECT count(*) FROM workflows WHERE epoch > 1")
check "chaos: kills interrupted real work" yes "$([ "$reclaimed" -gt 0 ] && echo yes || echo no)"
RESULTS+=("INFO  $kills kills, $reclaimed workflows taken over, $((SECONDS - started))s")

say "zombie: freeze worker A, let B take over, wake A"
fresh_database
export STEP_MS=5000
"$BIN" enqueue 1 || die "enqueue failed"

"$BIN" work >"$LOGS/zombie-a.log" 2>&1 &
A=$!
PIDS=("$A")
for _ in $(seq 50); do
  [ "$(sql "SELECT count(*) FROM workflows WHERE status='RUNNING'")" = "1" ] && break
  sleep 0.2
done
sleep 1
kill -STOP "$A"
echo "A frozen at epoch $(sql "SELECT epoch FROM workflows")"

"$BIN" work >"$LOGS/zombie-b.log" 2>&1 &
PIDS+=("$!")
echo "B started, waiting for the lease to expire (about a minute)"
for _ in $(seq 120); do
  [ "$(sql "SELECT status FROM workflows")" = "SUCCESS" ] && break
  sleep 1
done
echo "B finished: status $(sql "SELECT status FROM workflows"), epoch $(sql "SELECT epoch FROM workflows")"

snapshot() {
  sql "SELECT md5(string_agg(row, '|' ORDER BY row)) FROM (
         SELECT w::text AS row FROM workflows w
         UNION ALL SELECT s::text FROM steps s) t"
}
before=$(snapshot)
kill -CONT "$A"
echo "A woken up"
for _ in $(seq 30); do
  grep -q 'fenced:' "$LOGS/zombie-a.log" && break
  sleep 0.5
done
sleep 1
grep 'fenced:' "$LOGS/zombie-a.log"

check "zombie: workflow status" SUCCESS "$(sql "SELECT status FROM workflows")"
check "zombie: epoch after takeover" 2 "$(sql "SELECT epoch FROM workflows")"
check "zombie: checkpointed steps" 3 "$(sql "SELECT count(*) FROM steps")"
check "zombie: A was told it is fenced" yes "$(grep -q 'fenced:' "$LOGS/zombie-a.log" && echo yes || echo no)"
check "zombie: rows unchanged after A woke" "$before" "$(snapshot)"
stop_workers

say "results"
printf '%s\n' "${RESULTS[@]}"
echo "logs: $LOGS/"
if [ "$FAILED" = 0 ]; then echo "ALL PASSED"; else echo "SOMETHING FAILED"; fi
exit "$FAILED"
