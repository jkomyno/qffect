# ADR-0028: Pause and resume queues

- Date: 2026-06-14
- Status: Accepted, amended by [ADR-0031](./ADR-0031-name-addressed-operator-surface.md) (operator controls can address queues by name, snapshots expose `pausedAt`, and repeated pause preserves the original timestamp)

## Context

Today a queue's only "off switch" is worker lifetime. Nothing is claimed until
a `processJobs` stream is consumed, so stopping a worker — interrupting the
fiber that drains `runWorker` — stops it from claiming, and its teardown drain
releases in-flight leases back to `queued` (ADR-0021, ADR-0022). That lever is
process-local, whole-worker, and ephemeral: it pauses every queue a worker polls
at once, it does nothing for the other workers in a PostgreSQL deployment, and a
restarted or peer worker resumes claiming immediately because no durable fact
records the intent.

Operators need to quarantine a single queue across the whole fleet — drain a
misbehaving downstream, hold a queue during a migration, stop a poison workload
— while producers keep enqueuing and the rest of the system runs. qffect
persists no queue-level state for this to hang on: queues exist only as registry
`QueueDefinition`s consulted at claim time, storage keys everything off job
records, and there is no queue row anywhere in either adapter.

## Decision

A queue may be **paused** and later **resumed**. Paused state is a durable,
fleet-shared fact stored behind the `QffectStorage` port and enforced inside
`claimBatch`: while a queue is paused, claiming admits no records from it across
every worker in every process. This is qffect's first persisted queue-level
control state.

Pause governs **admission, not execution**. While a queue is paused:

- `enqueue` / `enqueueAll` keep accepting records, which accumulate in `queued`;
- running records keep their leases, heartbeat, and settle (complete, fail,
  retry) normally — qffect has no running-job cancellation, and pause introduces
  none;
- a retried record re-enters `queued` on its computed `runAt` but is not claimed
  until resume;
- the queue's expired-lease records are not reclaimed until resume — recovery is
  a form of claiming, and a paused queue does no work, including crash recovery;
- terminal-retention pruning is unaffected: terminal records are never claimed,
  so their cleanup is orthogonal to admission.

Granularity is **per queue**, the unit `claimBatch` already arbitrates: pause is
the queue-level analogue of capacity. It is not per job name — a finer concept
that does not align with the claim unit — and not per worker, which is the
existing worker-lifetime lever.

Pausing is **idempotent**: pausing a paused queue and resuming an active one
both succeed as no-ops.

**Control surface.** The runtime `Qffect` service gains two methods that take
the typed queue handle, like every other entrypoint:

```ts
export interface QffectService {
  // ...existing members...
  readonly pauseQueue: (queue: QueueDefinition) => Effect.Effect<void, QffectStorageError | UnknownQueueError>
  readonly resumeQueue: (queue: QueueDefinition) => Effect.Effect<void, QffectStorageError | UnknownQueueError>
}
```

Both validate the queue against the registry — an unregistered queue is
`UnknownQueueError`, exactly as `processJobs` resolves its queues — then read
`now` from `DateTime.now` (never `Date.now`) and call one storage operation.

The `QffectStorage` port gains one authoritative, idempotent mutator plus the
state it exposes through inspection:

```ts
export interface SetQueuePausedStorageRequest {
  readonly queueName: string
  readonly paused: boolean
  /** When the pause took effect; persisted as `pausedAt`. Ignored when `paused` is false. */
  readonly now: DateTime.Utc
}

export interface QffectStorageService {
  // ...existing members...
  readonly setQueuePaused: (request: SetQueuePausedStorageRequest) => Effect.Effect<void, QffectStorageError>
}
```

One method, one authority, written as an `Effect.fn` like the rest of the port.
A single boolean keeps pause and resume on the same write path, so the control
state has exactly one mutator in each adapter and cannot drift.

**Claim enforcement.** `claimBatch` is the single point of enforcement. The
worker passes the full queue list it polls, as today; the adapter excludes any
record whose queue is currently paused before applying capacity and order.
Enforcement lives in the claim — not in the worker filtering its own queue list
— so a queue paused by any process takes effect on the very next claim of every
worker, with no per-worker cache to invalidate. Order, capacity, priority, and
starvation aging (ADR-0023, ADR-0027) are unchanged for the queues that remain
active.

**PostgreSQL.** A new control table, added as the next ledger version under the
ADR-0013 regime:

```sql
create table if not exists qffect_queues (
  queue_name text primary key,
  paused_at timestamp with time zone not null
)
```

Presence of a row means paused; absence means active. This needs no backfill —
every existing queue is active, which is exactly "no row" — and the table is
tiny: at most one row per currently-paused queue, usually zero.

- `setQueuePaused` with `paused: true` is
  `insert into qffect_queues (queue_name, paused_at) values ($1, $2) on conflict (queue_name) do nothing`;
  with `paused: false` it is `delete from qffect_queues where queue_name = $1`.
  Both are idempotent by construction.
- `claimBatch` excludes paused queues with an anti-join —
  `and not exists (select 1 from qffect_queues q where q.queue_name = qffect_jobs.queue_name)`
  — applied to both the queued and expired-lease candidate populations. Against
  a near-empty table the planner resolves this as a cheap hash anti-join; the
  claim indexes (ADR-0023, ADR-0027) are unchanged.
- The new version adds `qffect_queues` to `requiredRelations` so the startup
  probe (ADR-0013) catches a dropped control table, and every statement stays
  replay-safe like the existing steps.

**In-memory.** Per the repository's data-structure doctrine, the adapter gets
the analogue of the control table: a `Map<string, DateTime.Utc>` of paused queue
name to `pausedAt`, the in-memory form of a primary-key table. `setQueuePaused`
writes it; `claimBatch` skips any queue present in it before consuming that
queue's capacity or walking its claim index. The map is the single write path —
only `setQueuePaused` mutates it, only claim and inspection read it — so it
cannot drift from intent, mirroring the durable adapter's one-row-per-queue
invariant.

**Inspection.** `QueueSnapshot` gains a queue-level
`pausedQueues: readonly string[]` listing the paused queues within the inspected
selection. A queue-level field, not a flag folded onto each job group, is
required so a paused queue that has fully drained — no queued or running
records, hence no group — still reports as paused. Both adapters populate it
from the same control state they enforce in `claimBatch`: PostgreSQL selects the
paused names among the inspected queues, the memory adapter filters its map.
Paused state is observable through `inspectQueues` and `streamQueueSnapshots`;
the worker event vocabulary stays unchanged — a worker whose queues are all
paused simply claims nothing and emits `worker.idle`, like any worker with no
due work. No new worker event and no new metric are introduced, matching
ADR-0023's restraint.

## Alternatives considered

**Process-local worker pause.** Rejected as the feature, retained as the
existing mechanism. Interrupting a worker stops _that process_ claiming _all_
its queues; it cannot quarantine one queue across a fleet, and it forgets the
intent on restart. Durable and shared is the only shape that matches a
multi-worker PostgreSQL deployment.

**Per-job-name pause.** Rejected. The claim unit is the queue; capacity,
priority, and order are all queue-scoped. A per-job pause would need a parallel
admission concept that does not exist, to express something a dedicated queue
already expresses. Queue granularity matches the machinery.

**Enforce in the worker, not the claim.** Rejected. If each worker read the
paused set and dropped paused queues from its own claim request, the authority
would split across every process and lag by a poll interval per worker, and a
worker that never re-read could claim from a paused queue indefinitely.
Enforcing inside `claimBatch` keeps one authority and makes "paused" a property
of storage, like capacity.

**Cancel or release in-flight jobs on pause.** Rejected for this decision.
qffect has no running-job cancellation anywhere; adding it under "pause" would
conflate stopping admission with interrupting execution and surprise handlers
mid-run. Pause stops new work; in-flight work finishes. If forced cancellation
is ever wanted it is a separate decision with its own failure semantics.

**Pause as a `paused` job state.** Rejected. Pausing is a queue attribute, not a
record attribute: it must apply to records that do not exist yet (future
enqueues) and must not rewrite every queued record's state on toggle. A control
table read at claim time expresses it without touching the job rows, and resume
is O(1) instead of a bulk rewrite that would also fight the `StoredJobState`
transition rules (ADR-0008's terminal-state invariants).

**An auto-resume timer or a `queue.paused` worker event.** Rejected as
unnecessary surface. Pause is durable, queryable state with no scheduled expiry;
a queue stays paused until something resumes it, and operators read the state
through inspection rather than off the worker stream, which stays a stream of
execution events.

## Consequences

A new `qffect_queues` table and migration version in PostgreSQL, a new
paused-queue map in the memory adapter, one new storage operation
(`setQueuePaused`) plus a `pausedQueues` field on `QueueSnapshot`, two runtime
methods (`pauseQueue` / `resumeQueue`), and one anti-join added to the claim
query. The claim hot path grows by an anti-join against a near-empty table;
enqueue, settlement, heartbeat, and retention paths are untouched.

A paused queue accumulates `queued` records without bound for as long as it
stays paused — that is the declared meaning, the same way strict priority order
can starve (ADR-0023). Its orphaned (expired-lease) records also wait for resume
rather than being recovered, since recovery is claiming; operators pausing a
queue with crashed in-flight work should expect those records to resume, not
recover, on unpause. Pause is shared state that survives restarts: there is no
auto-resume in this decision.

Tests must cover the contract in both adapters through one shared suite:

- a paused queue claims nothing while every active queue claims normally in the
  same `claimBatch`;
- enqueue, retry scheduling, heartbeat, completion, and failure of a paused
  queue's records all proceed, and running records settle;
- expired-lease records of a paused queue are not reclaimed until resume, then
  are;
- `pauseQueue` / `resumeQueue` are idempotent, and an unregistered queue fails
  with `UnknownQueueError`;
- terminal-retention pruning runs for a paused queue;
- `inspectQueues` reports a paused queue in `pausedQueues`, including a fully
  drained queue with no job groups;
- the memory adapter's paused map membership matches the issued pause/resume
  operations after every transition;
- in PostgreSQL, a paused queue is excluded from both the priority and aged
  claim phases.

## Links

- [ADR-0007: Define the high-level Effect API](./ADR-0007-define-high-level-effect-api.md)
- [ADR-0008: Design the minimal in-memory queue](./ADR-0008-design-minimal-in-memory-queue.md)
- [ADR-0010: Productionize storage with PostgreSQL](./ADR-0010-productionize-storage-with-postgresql.md)
- [ADR-0013: Schema migration ownership and validation](./ADR-0013-schema-migration-ownership-and-validation.md)
- [ADR-0022: Claim continuously per worker slot](./ADR-0022-claim-continuously-per-slot.md)
- [ADR-0023: Add job priorities](./ADR-0023-add-job-priorities.md)
