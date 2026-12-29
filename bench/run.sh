#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

usage="usage: bench/run.sh [sweep | all | knee | latency | payload | start | queue | steps | memory]..."
suites=("${@:-sweep}")
for suite in "${suites[@]}"; do
  case "$suite" in
    sweep | all | knee | latency | payload | start | queue | steps | memory) ;;
    *) echo "$usage" >&2 && exit 2 ;;
  esac
done

container="${PG_CONTAINER:-pg}"
memory_container="durablegres_bench_memory"
port=5432
db="durablegres_bench_$$"
out="bench/results/$(date -u +%Y%m%dT%H%M%SZ)"
bin="${CARGO_TARGET_DIR:-target}/release/durablegres-bench"

docker start "$container" >/dev/null
until docker exec "$container" pg_isready -U postgres -q; do sleep 0.5; done
cleanup() {
  docker rm -f "$memory_container" >/dev/null 2>&1 || true
  docker exec "${PG_CONTAINER:-pg}" dropdb -U postgres --force --if-exists "$db" 2>/dev/null
}
trap cleanup EXIT

cargo build -q --release -p durablegres-bench
mkdir -p "$out"

hold=()
if command -v powerprofilesctl >/dev/null && powerprofilesctl list | grep -q performance; then
  hold=(powerprofilesctl launch -p performance)
fi

read_or() { cat "$1" 2>/dev/null || echo "$2"; }
throttles() { read_or /sys/devices/system/cpu/cpu0/thermal_throttle/package_throttle_count 0; }
temperature() {
  local zone
  for zone in /sys/class/thermal/thermal_zone*; do
    if [[ "$(read_or "$zone/type" none)" == x86_pkg_temp ]]; then
      echo $(($(cat "$zone/temp") / 1000))
      return
    fi
  done
  echo 0
}
cool_down() {
  for _ in $(seq 45); do
    [[ "$(temperature)" -le 62 ]] && return
    sleep 2
  done
}

{
  echo "commit: $(git rev-parse --short HEAD)$(git diff --quiet HEAD || echo ' with local changes')"
  echo "suites: ${suites[*]}"
  echo "dbos: $(cargo tree -p durablegres-bench --depth 1 --prefix none | sed -n 's/^dbos //p')"
  echo "os: $(uname -sr)"
  echo "cpu: $(lscpu | sed -n 's/^Model name: *//p') ($(nproc) threads)"
  echo "no_turbo: $(read_or /sys/devices/system/cpu/intel_pstate/no_turbo unknown)"
  echo "memory: $(free -h | awk '/^Mem:/ {print $2}')"
  docker exec "$container" psql -U postgres -tAc "SELECT version()"
  docker exec "$container" psql -U postgres -tAc \
    "SELECT name || ' = ' || current_setting(name) FROM unnest(ARRAY['fsync','synchronous_commit','shared_buffers','max_connections']) AS name"
} >"$out/machine.txt"

echo "suite,engine,steps,rate,concurrency,pool,throughput,p50_ms,p99_ms,max_ms,step_p50_ms,step_p99_ms,step_max_ms" >"$out/runs.csv"

measure() {
  local suite="$1" line before
  shift
  for _ in 1 2 3; do
    cool_down
    docker exec "$container" createdb -U postgres "$db"
    before="$(throttles)"
    line="$(env DATABASE_URL="postgres://postgres:pg@localhost:$port/$db" "$@" \
      "${hold[@]}" "$bin" 2>>"$out/log.txt")" || line=""
    docker exec "$container" dropdb -U postgres --force "$db"
    if [[ -z "$line" ]]; then
      echo "failed: $suite $*" | tee -a "$out/failures.txt" >&2
      return
    fi
    (($(throttles) - before <= 1000)) && break
    echo "throttled, repeating: $suite $line" | tee -a "$out/log.txt" >&2
  done
  echo "$suite,$line" | tee -a "$out/runs.csv"
}

sweep() {
  local steps rate engine
  for steps in ${STEP_COUNTS:-1 3 10}; do
    for rate in ${RATES:-50 100 200 400 800}; do
      for _ in $(seq "${RUNS:-5}"); do
        for engine in ${ENGINES:-durable}; do
          measure "sweep" ENGINE="$engine" STEPS="$steps" RATE="$rate"
        done
      done
    done
  done
}

knee() {
  local rate
  for _ in $(seq "$runs"); do
    for rate in ${DURABLE_RATES:-500 1000 1500 2000 2500 2750 3000 3500}; do
      measure knee ENGINE=durable-direct STEPS=10 RATE="$rate" POOL=64 SETTLE=5 DURATION=10
    done
    for rate in ${DBOS_RATES:-200 400 600 700 900 1000 1100 1300}; do
      measure knee ENGINE=dbos-direct STEPS=10 RATE="$rate" POOL=64 SETTLE=5 DURATION=10
    done
  done
}

latency() {
  local engine
  for _ in $(seq "$runs"); do
    for engine in durable-direct dbos-direct durable dbos-1ms dbos; do
      measure latency ENGINE="$engine" STEPS=1 RATE=50 DURATION=20
      measure latency ENGINE="$engine" STEPS=1 RATE=800 DURATION=45
    done
  done
}

payload() {
  local engine
  for _ in $(seq "$runs"); do
    for engine in durable-direct dbos-direct durable dbos-1ms; do
      measure payload ENGINE="$engine" STEPS=3 RATE=200 DURATION=15 PAYLOAD=10240
    done
  done
}

start() {
  local load
  for _ in $(seq "$runs"); do
    for load in durable-direct:1000:15 dbos-direct:1000:15 durable-direct:4000:15 dbos-direct:4000:15 \
      durable-direct:20000:10 dbos-direct:5000:10 dbos-direct:6000:10; do
      IFS=: read -r engine rate duration <<<"$load"
      measure start ENGINE="$engine" STEPS=0 RATE="$rate" DURATION="$duration" \
        POOL=48 ENQUEUE_POOL=16 CONCURRENCY=1000
    done
  done
}

queue() {
  local common=(STEPS=0 DURATION=10 ENQUEUE_POOL=32 CONCURRENCY=1000)
  for _ in $(seq "$runs"); do
    measure queue_1_worker ENGINE=durable RATE=16000 POOL=32 WORKERS=1 "${common[@]}"
    measure queue_1_worker ENGINE=dbos RATE=6000 POOL=32 WORKERS=1 "${common[@]}"
    measure queue_4_workers ENGINE=durable RATE=16000 POOL=12 WORKERS=4 "${common[@]}"
    measure queue_4_workers ENGINE=dbos RATE=8000 POOL=12 WORKERS=4 "${common[@]}"
  done
}

steps() {
  local load
  for _ in $(seq "$runs"); do
    for load in durable:4000 dbos:1600 durable-direct:4000 dbos-direct:1600; do
      measure steps ENGINE="${load%:*}" STEPS=10 RATE="${load#*:}" POOL=64 DURATION=15
    done
  done
}

memory() {
  local engine disk="$container"
  docker run -d --name "$memory_container" --tmpfs /var/lib/postgresql/data:size=3g \
    -e POSTGRES_PASSWORD=pg -p 127.0.0.1:5433:5432 \
    "$(docker inspect "$disk" --format '{{.Config.Image}}')" >/dev/null
  sleep 8
  container="$memory_container"
  port=5433
  for _ in $(seq "$runs"); do
    for engine in durable-direct dbos-direct durable dbos-1ms; do
      measure memory ENGINE="$engine" STEPS=1 RATE=800 DURATION=20
    done
  done
  container="$disk"
  port=5432
  docker rm -f "$memory_container" >/dev/null
}

runs="${RUNS:-3}"
for suite in "${suites[@]}"; do
  if [[ "$suite" == all ]]; then
    for each in latency payload start queue steps memory knee; do "$each"; done
  else
    "$suite"
  fi
done

python3 bench/report.py "$out"
echo "results in $out"
