# Invariants

These must hold after a crash at any failpoint, once the workers have restarted and every workflow has settled.

## Oracle

The checker never asks the engine what should have happened. Each scenario declares by hand its final statuses, its journal (step names and kinds in order) and its external effects. The checker compares those with the Postgres tables and the fake services' `/stats`.

## The invariants

| Id | Invariant | How it is checked |
|----|-----------|-------------------|
| I1 | Every workflow is terminal, with the status the scenario expects. | No row is `ENQUEUED` or `RUNNING`, and no row is `NONDETERMINISTIC`. |
| I2 | Each journal has the expected names and kinds, in order, each once. | Read `steps` ordered by `step_id` and compare with the scenario's list. Ids start at 0 with no gaps. |
| I3 | Each idempotency key has exactly one charge or booking. | Read the fake services' `/stats`. |
| I4 | Every saga is fully done or fully undone. | Either every booking is live, or every booking that was made is cancelled once. |
| I5 | No message is consumed twice and none is lost. | Each consumed notification points at one `recv` entry whose output is its payload, and no two point at the same entry. Every message the scenario expects to be read is consumed. |
| I6 | No write carries a stale epoch. | A test-only audit table records the epoch of every write next to the workflow's epoch at that moment. |

## What is not an invariant

- A step function runs exactly once. It runs at least once: a crash after the work and before the checkpoint runs it again. I3 holds only because the fake services honour the idempotency key.
- A step is attempted at most `max_attempts` times. The count restarts after a crash.
- A workflow finishes within a fixed time. A crashed worker's workflows wait for their lease to expire.

## Failpoints

Built only with `--features failpoints`, and set through `FAILPOINTS`, for example `step.before_run=2*off->1*return` to abort on the third hit.

| Failpoint | State left behind by a crash here |
|-----------|-----------------------------------|
| `claim.after_commit` | Workflow is `RUNNING` and owned, nothing has run. |
| `heartbeat.before` | Lease stops being renewed. |
| `step.before_run` | No journal entry, no side effect. |
| `step.after_run_before_checkpoint` | Side effect done, no journal entry. |
| `checkpoint.after_commit_before_return` | Journal entry saved, code has not seen the result. |
| `sleep.after_record_before_suspend` | Wake time saved, workflow still `RUNNING`. |
| `recv.after_consume_before_commit` | Transaction rolls back, message stays unread. |
| `child.after_insert_before_record` | Transaction rolls back, no child and no entry. |
| `saga.after_compensation_run` | Undo done, no journal entry. |
| `complete.before_status` | All steps saved, workflow not yet terminal. |
