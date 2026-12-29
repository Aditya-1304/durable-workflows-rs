# Invariants

What must hold after any crash, once workers have restarted and every workflow has settled.

The checker never asks the engine what should have happened. Each scenario declares its final statuses, journals and external effects, and the checker compares them with Postgres and the fake services.

## Invariants

| Id | Invariant | Check |
|----|-----------|-------|
| I1 | Every workflow reaches its expected final status. | No workflow is left `ENQUEUED`, `RUNNING`, `CRASHED` or `NONDETERMINISTIC`. |
| I2 | Each journal has the expected entries, in order, once. | Step ids start at 0 with no gaps, and names and kinds match. |
| I3 | Each effect happens once. | One charge or booking per idempotency key, and one ledger row. |
| I4 | A saga is fully done or fully undone. | Every booking made is live, or cancelled once. |
| I5 | No message is lost or consumed twice. | Each sent message matches the output of one `recv` entry. |
| I6 | No write carries a stale epoch. | Test-only triggers compare the writer's epoch on journal inserts, suspends and final statuses. |

## Failpoints

Compiled in only with `--features failpoints` and set through `FAILPOINTS`. For example, `step.before_run=2*off->1*return` aborts on the third hit.

| Failpoint | State after a crash here |
|-----------|--------------------------|
| `claim.after_commit` | Workflow owned, nothing run |
| `start.after_commit` | Started directly and owned, nothing run |
| `heartbeat.before` | Lease no longer renewed |
| `step.before_run` | No entry, no effect |
| `step.after_run_before_checkpoint` | Effect done, no entry |
| `checkpoint.after_commit_before_return` | Entry saved, result not yet seen |
| `sleep.after_record_before_suspend` | Wake time saved, workflow still `RUNNING` |
| `recv.after_consume_before_commit` | Rolled back, message unread |
| `child.after_insert_before_record` | Rolled back, no child |
| `saga.after_compensation_run` | Undo done, no entry |
| `complete.before_status` | Journal complete, workflow not final |
