# Guarantees

These rely on Postgres keeping committed data.

| Guarantee | Condition | Verified by |
|-----------|-----------|-------------|
| A checkpointed step does not run again. | The journal entry committed. | `tests/crash_points.rs` |
| A step runs at least once. | Some worker with the workflow's version keeps running, and the workflow does not reach the crash limit. | `tests/crash_points.rs` |
| An external call takes effect once. | The receiver honors the idempotency key. | `scripts/crash_test.sh`, `tests/crash_points.rs` |
| A `tx_step` applies exactly once. | All its writes use the connection it is given. | `scripts/tx_crash_test.sh`, `tests/crash_points.rs` |
| A worker that lost its lease cannot write to the journal. | | `tests/fencing.rs` |
| Two workers do not claim the same workflow at once. | | `tests/queue.rs` |
| A signal is consumed once. | The sender reuses the `message_id` when retrying. | `tests/timers_signals.rs` |
| Sleeps survive restarts. | | `tests/timers_signals.rs` |
| Compensation finishes after a crash. | Undo actions are idempotent. | `scripts/saga_proof.sh`, `tests/crash_points.rs` |
| A workflow that keeps crashing its worker is stopped. | It crashes more than `max_recoveries` times in a row without a new journal entry. | `tests/recovery_limit.rs` |
| Changed code is detected on replay. | A step's name or kind differs. | `tests/replay.rs` |

## Not guaranteed

- **Exactly-once execution.** A crash after a step's work and before its checkpoint runs the step again.
- **Bounded attempts.** `max_attempts` counts from zero again after a crash.
- **Changed inputs or outputs.** Replay compares names and kinds, not values.
- **Compensation on cancel.** `cancel` stops the workflow without running compensations.
- **Immediate cancel.** A step that is already running finishes.
- **Fork safety.** Forked steps run with new idempotency keys, and compensations for copied steps use the fork's keys.
