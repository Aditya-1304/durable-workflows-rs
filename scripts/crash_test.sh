#!/usr/bin/env bash
# Usage: scripts/crash_test.sh [runs]            (idempotency keys ON)
#        NO_KEYS=1 scripts/crash_test.sh [runs]  (keys OFF: expect duplicates)
set -u
RUNS=${1:-20}
BIN=./target/debug/examples/order
PAY=http://127.0.0.1:4000
psql_() { docker exec pg psql -U postgres -tAc "$1"; }

ok=0; bad=0
for i in $(seq "$RUNS"); do
  curl -s -XPOST $PAY/admin/reset >/dev/null
  # park leftovers from earlier runs so `recover` only touches this run
  psql_ "UPDATE workflows SET status='ERROR' WHERE status='RUNNING'" >/dev/null

  CRASH_AFTER=charge_card $BIN start >/dev/null 2>&1      # dies after the charge
  $BIN recover >/dev/null 2>&1                            # recovery: no CRASH_AFTER!

  n=$(curl -s $PAY/stats | python3 -c "import sys,json;print(json.load(sys.stdin)['total_charges'])")
  if [ "$n" = "1" ]; then ok=$((ok+1)); else bad=$((bad+1)); fi
  echo "run $i: charges=$n"
done
echo "== $ok runs with exactly 1 charge, $bad runs with a duplicate/missing charge =="
