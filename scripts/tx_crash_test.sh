
#!/usr/bin/env bash
# Usage: scripts/tx_crash_test.sh [runs]           (tx_step: expect 1 ledger row)
#        PLAIN=1 scripts/tx_crash_test.sh [runs]   (plain step: expect 2 ledger rows)
set -u
RUNS=${1:-20}
BIN=./target/debug/examples/wallet
psql_() { docker exec pg psql -U postgres -tAc "$1"; }

ok=0; bad=0
for i in $(seq "$RUNS"); do
  psql_ "CREATE TABLE IF NOT EXISTS ledger (id BIGSERIAL PRIMARY KEY, order_id TEXT NOT NULL, amount_cents BIGINT NOT NULL)" >/dev/null
  psql_ "TRUNCATE ledger" >/dev/null
  psql_ "UPDATE workflows SET status='ERROR' WHERE status='RUNNING'" >/dev/null

  CRASH_AFTER=debit_wallet $BIN start >/dev/null 2>&1   # dies after the INSERT
  after_crash=$(psql_ "SELECT count(*) FROM ledger")
  $BIN recover >/dev/null 2>&1                          # recovery: no CRASH_AFTER!

  n=$(psql_ "SELECT count(*) FROM ledger")
  if [ "$n" = "1" ]; then ok=$((ok+1)); else bad=$((bad+1)); fi
  echo "run $i: rows right after crash=$after_crash, rows after recovery=$n"
done
echo "== $ok runs with exactly 1 ledger row, $bad runs with a duplicate/missing row =="