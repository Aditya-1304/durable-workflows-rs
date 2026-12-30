# Design

durablegres is a library. Your application is the worker, and workers coordinate only through Postgres.

## Journal and replay

A workflow is an async function. Every operation on `WorkflowCtx` takes the next step number and records its result in the `steps` table, keyed by `(workflow_id, step_id)`.

To resume a workflow, a worker loads its journal and runs the function from the top. An operation that has a journal entry returns the saved result. The first one without an entry executes.

| Operation | Journal entry |
|-----------|---------------|
| `step` | Output or error, and the attempt count |
| `now`, `random_u64`, `uuid` | The value from the first run |
| `sleep` | Wake time |
| `recv` | Deadline, then the message or timeout |
| `start_child` | Child workflow id |
| Compensation | One entry per undo |
| `patched` | Marker that the new path was taken |

Replay compares the name and kind of each entry with what the code asks for. On a mismatch, the workflow stops as `NONDETERMINISTIC`.

## Queues and ownership

Workers claim `ENQUEUED` workflows with `FOR UPDATE SKIP LOCKED`. A claim sets an owner and a lease, and increments the workflow's `epoch`.

Heartbeats extend the lease. When a lease expires, a reaper returns the workflow to the queue. Every checkpoint and final status requires the current epoch, so a worker that lost its lease cannot write.

`Worker::start` skips the queue: it records the workflow as already owned by the calling worker and runs it at once. If the worker is full, stopping or does not have the workflow registered, the workflow is queued instead. A workflow started this way has a lease like any other, so another worker takes over if the process dies.

| Setting | Default |
|---------|---------|
| Concurrency | 10 workflows |
| Poll interval | 100 ms, backing off to 2 s while the queue is empty |
| Connections | 10 per pool, plus one per worker for notifications |
| Lease | 30 s |
| Heartbeat | 10 s |
| Reaper interval | 15 s |
| Recoveries without progress | 20 |

Set the pool size with `durablegres::connect_with(url, durablegres::pool_options().max_connections(n))`. `pool_options` checks a connection before use only if it has been idle for a second, which saves a round trip per query. Steps wait for a free connection, so busy workers benefit from a larger pool, within Postgres's `max_connections`.

## Crash limit

A workflow that crashes its worker would otherwise be picked up again forever. Each time a lease expires, the reaper compares the journal with the previous crash. If it has grown, the count restarts at one; if not, it goes up. After more than `WorkerConfig::max_recoveries` crashes in a row without progress, the workflow stops as `CRASHED`, and a waiting parent sees its child fail.

`queue::resume` or `durablegres resume <workflow-id>` puts it back in the queue with a fresh count and its journal intact. A parent that already saw the failure does not see the later result.

- A panic is caught, and the workflow's lease ends at once, so it is counted without waiting for a timeout. Clean shutdowns, suspensions and database errors that release the workflow do not.
- Workflows sharing the crashed process are counted too, so a long step next to one that crashes can also reach the limit.
- The limit is saved on the workflow when a worker claims or starts it, so workers can use different limits.
- `executor::recover` counts each recovery the same way, with the default limit. A workflow it stopped runs again at the next `recover` after a resume.

## Batched writes

Under load, a worker groups writes from different workflows into one transaction. This covers direct starts, step results and final statuses, up to 32 rows each. Nothing waits for a batch to fill: a writer takes whatever is queued, so at low load a batch holds one row.

A step still returns only after its result is committed. Each row is checked against its own workflow's epoch, so a lost lease rejects that row and not the rest. A row that was not saved is retried on its own to get its exact error.

When a whole batch fails, it is split in half and tried again until the row at fault is alone:

- **Result Postgres cannot store,** such as text with a NUL character: the step fails with an error in its journal, and the other rows are saved.
- **Lost connection or restart:** results stay in memory and are retried for up to 30 seconds, so finished steps do not run again. The epoch check still rejects them if another worker has taken over.

If the process dies, each running workflow can lose at most its current step, with or without batching. `WorkerConfig::write_batch` sets the batch size, and 1 turns batching off.

`transaction` steps, workflows with a parent and all other operations use their own transactions.

## Wake-ups

New work sends a `NOTIFY` that wakes idle workers. Notifications are batched per process, because Postgres serializes commits that carry one. They are only a hint: workers also poll, so a lost notification delays work but never loses it. Sleeps that end are found by polling.

`LISTEN` needs a session connection, so workers fall back to polling behind a transaction-mode pooler.

## Waiting

A suspended workflow goes back to the queue with a wake time and holds no memory. A sleep suspends if more than five seconds remain. A `recv` suspends whenever no message is waiting, and a signal on its topic makes it claimable at once.

## Versioning

Each workflow records an `app_version`, and only workers with the same version claim it. The default is the fixed string `default`, so new code also runs old workflows: guard changes with `ctx.patched`. To keep old workflows on old code, set a new `app_version` for each incompatible release.

## Tables

| Table | Contents |
|-------|----------|
| `workflows` | Input, status, result, queue and ownership |
| `steps` | The journal |
| `notifications` | Signals sent to workflows |
| `workflow_events` | Values published by workflows |

Partial indexes on queued and running workflows keep claims and lease checks fast as finished workflows accumulate.

The schema is in [`migrations`](../migrations).
