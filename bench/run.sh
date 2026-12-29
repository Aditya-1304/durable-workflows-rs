#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

container="${PG_CONTAINER:-pg}"
db="durable_bench_$$"
runs="${RUNS:-5}"
engines="${ENGINES:-durable}"
rates="${RATES:-50 100 200 400 800}"
step_counts="${STEP_COUNTS:-1 3 10}"
out="bench/results/$(date -u +%Y%m%dT%H%M%SZ)"

docker start "$container" >/dev/null
until docker exec "$container" pg_isready -U postgres -q; do sleep 0.5; done
trap 'docker exec "$container" dropdb -U postgres --force --if-exists "$db"' EXIT

cargo build -q --release -p durablegres-bench
mkdir -p "$out"

{
  echo "commit: $(git rev-parse --short HEAD)$(git diff --quiet HEAD || echo ' with local changes')"
  echo "poll_ms: ${POLL_MS:-engine default}"
  echo "dbos: $(cargo tree -p durablegres-bench --depth 1 --prefix none | sed -n 's/^dbos //p')"
  echo "os: $(uname -sr)"
  echo "cpu: $(lscpu | sed -n 's/^Model name: *//p') ($(nproc) threads)"
  echo "memory: $(free -h | awk '/^Mem:/ {print $2}')"
  docker exec "$container" psql -U postgres -tAc "SELECT version()"
  docker exec "$container" psql -U postgres -tAc \
    "SELECT name || ' = ' || current_setting(name) FROM unnest(ARRAY['fsync','synchronous_commit','shared_buffers','max_connections']) AS name"
} >"$out/machine.txt"

header="engine,steps,rate,concurrency,pool,throughput,p50_ms,p99_ms,max_ms,step_p50_ms,step_p99_ms,step_max_ms"
echo "$header" >"$out/runs.csv"

for steps in $step_counts; do
  for rate in $rates; do
    for _ in $(seq "$runs"); do
      for engine in $engines; do
        docker exec "$container" createdb -U postgres "$db"
        if line="$(DATABASE_URL="postgres://postgres:pg@localhost:5432/$db" ENGINE="$engine" \
          STEPS="$steps" RATE="$rate" "${CARGO_TARGET_DIR:-target}/release/durablegres-bench")"; then
          echo "$line" | tee -a "$out/runs.csv"
        else
          echo "failed: engine=$engine steps=$steps rate=$rate" | tee -a "$out/failures.txt" >&2
        fi
        docker exec "$container" dropdb -U postgres --force "$db"
      done
    done
  done
done

{
  echo "Median of up to $runs runs by p99."
  echo
  echo "| ${header//,/ | } |"
  echo "|$(sed 's/[^,]*/---/g; s/,/|/g' <<<"$header")|"
  tail -n +2 "$out/runs.csv" | sort -t, -k2,2n -k3,3n -k1,1 -k8,8n | awk -F, '
    function flush() { if (n) { line = rows[int((n + 1) / 2)]; gsub(",", " | ", line); print "| " line " |"; n = 0 } }
    $1 FS $2 FS $3 != key { flush(); key = $1 FS $2 FS $3 }
    { rows[++n] = $0 }
    END { flush() }'
} >"$out/summary.md"

echo "results in $out"
