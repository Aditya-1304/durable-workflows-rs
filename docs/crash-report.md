# Crash report

The engine was crashed at every [failpoint](invariants.md#failpoints) and under random worker kills, and every run was checked against the [invariants](invariants.md).

## Summary

| Layer | Runs | Passed |
|-------|------|--------|
| Failpoint matrix | 165 | 165 |
| Random kills and pauses | 1,000 | 1,000 |

Tested on 29 December 2026, on the engine as benchmarked in [Benchmarks](benchmarks.md).

No engine bug was found in these scenarios. One bug was found in the fake payment service.

## Failpoint matrix

Eleven failpoints, five scenarios, crashing on the first, second and third hit. In 84 cases the crash fired. In the other 81 the workflow finished before reaching that hit, and the invariants held there too.

| Failpoint | Scenario | Crashes | Invariants passed | Bug found |
|-----------|----------|---------|-------------------|-----------|
| `checkpoint.after_commit_before_return` | approval | 3 | 3 | None |
| `checkpoint.after_commit_before_return` | direct | 3 | 3 | None |
| `checkpoint.after_commit_before_return` | fanout | 3 | 3 | None |
| `checkpoint.after_commit_before_return` | order | 3 | 3 | None |
| `checkpoint.after_commit_before_return` | trip | 3 | 3 | None |
| `child.after_insert_before_record` | fanout | 3 | 3 | None |
| `claim.after_commit` | approval | 3 | 3 | None |
| `claim.after_commit` | fanout | 3 | 3 | None |
| `claim.after_commit` | order | 1 | 1 | None |
| `claim.after_commit` | trip | 1 | 1 | None |
| `complete.before_status` | approval | 1 | 1 | None |
| `complete.before_status` | direct | 1 | 1 | None |
| `complete.before_status` | fanout | 3 | 3 | None |
| `complete.before_status` | order | 1 | 1 | None |
| `complete.before_status` | trip | 1 | 1 | None |
| `heartbeat.before` | approval | 3 | 3 | None |
| `heartbeat.before` | direct | 3 | 3 | None |
| `heartbeat.before` | fanout | 2 | 2 | None |
| `heartbeat.before` | order | 3 | 3 | None |
| `heartbeat.before` | trip | 3 | 3 | None |
| `recv.after_consume_before_commit` | approval | 1 | 1 | None |
| `recv.after_consume_before_commit` | fanout | 3 | 3 | None |
| `saga.after_compensation_run` | trip | 3 | 3 | None |
| `sleep.after_record_before_suspend` | approval | 1 | 1 | None |
| `start.after_commit` | direct | 1 | 1 | None |
| `step.after_run_before_checkpoint` | approval | 2 | 2 | None |
| `step.after_run_before_checkpoint` | direct | 3 | 3 | None |
| `step.after_run_before_checkpoint` | fanout | 3 | 3 | None |
| `step.after_run_before_checkpoint` | order | 3 | 3 | None |
| `step.after_run_before_checkpoint` | trip | 3 | 3 | None |
| `step.before_run` | approval | 2 | 2 | None |
| `step.before_run` | direct | 3 | 3 | None |
| `step.before_run` | fanout | 3 | 3 | None |
| `step.before_run` | order | 3 | 3 | None |
| `step.before_run` | trip | 3 | 3 | None |

## Random kills and pauses

Each run starts three workers on one scenario. At random moments a worker is killed with `SIGKILL`, or paused with `SIGSTOP` for longer than its lease and then resumed.

| Run | Passed | Kills | Pauses | Lease reaps |
|-----|--------|-------|--------|-------------|
| 28 December, before the fix below | 977 / 1,000 | 1,991 | 682 | 441 |
| 28 December, after the fix | 1,000 / 1,000 | 2,055 | 631 | 436 |
| 29 December, current engine | 1,000 / 1,000 | 1,529 | 503 | 342 |

## Bug: idempotency key stuck in progress

| | |
|-|-|
| **Symptom** | 23 `order` runs ended in `ERROR`: `charge_card` got `409 Conflict` on all five attempts. |
| **Trigger** | A worker was killed while its charge request was in flight. |
| **Root cause** | The payment service dropped the request handler when the client disconnected, after it had recorded the key and before it saved the response. |
| **Fix** | The service now runs each charge in its own task, which finishes even if the client disconnects. |
| **Reproduction** | Hang up on a charge after 100 ms and retry a second later: `409` before the fix, `200` after. |

The fix covers clients that disconnect. A payment service that crashes mid-charge can still leave a key in progress; a real one needs to recover such keys.

## Limits

- I6 checks the writes that succeeded. Rejection of stale writes is tested directly in `tests/fencing.rs`.
- `set_event`, patching and failing transactional steps are not covered.
- Postgres itself was never crashed.

## Reproduce

```sh
cargo test --features failpoints --test crash_points -- --nocapture
cargo test --features failpoints --test crash_points random -- --ignored --nocapture
```

Both are random in timing, so counts differ between runs.
