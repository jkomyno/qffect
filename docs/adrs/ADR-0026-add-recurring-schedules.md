# ADR-0026: Add recurring schedules

- Date: 2026-06-13
- Status: Proposed

## Context

ADR-0007 deferred recurring schedules over "schedule identity, time zones,
missed-run behavior, backfill, overlap, and scheduler ownership". COMPARISON.md
records the gap against both compared libraries.

The expression handling needs no new dependency: the pinned Effect version
ships a `Cron` module — `Cron.parse(expression, zone)` returns a typed
`Result` and rejects malformed expressions and unknown IANA zone names,
expressions may carry a seconds field, and `Cron.next` / `Cron.prev` compute
the adjacent occurrences around an instant honoring the parsed zone.

What qffect must add is everything around the expression: a durable identity,
exactly-once enqueueing across racing workers without leader election, and an
explicit policy for occurrences that pass while no worker is alive.

## Decision

Schedules are durable records that enqueue ordinary jobs. Everything
downstream of the enqueue — retry snapshot, idempotency, leases, events,
retention — is unchanged job machinery; this decision only adds the thing
that performs enqueues on a cron cadence.

### Declaration

A schedule is declared like a job and registered in the runtime registry:

```ts
export interface ScheduleDefinition<Name extends string = string, Input = unknown> {
  /** Durable schedule identity, unique within the registry and the storage backend. */
  readonly name: Name
  /** Cron expression, five or six fields, parsed by Effect's Cron module. */
  readonly cron: string
  /** Explicit IANA time zone the expression is evaluated in. Never defaulted from the host. */
  readonly timeZone: string
  readonly job: JobDefinition<string, Input>
  /** Static input snapshot for every occurrence, encoded through the job's codec at layer build. */
  readonly input: Input
}

export declare const defineSchedule: <const Name extends string, Input>(
  definition: ScheduleDefinition<Name, Input>,
) => ScheduleDefinition<Name, Input>

export interface QffectOptions {
  readonly jobs: readonly AnyJobDefinition[]
  readonly queues: readonly QueueDefinition[]
  readonly schedules?: readonly AnyScheduleDefinition[]
}
```

Layer build validates every schedule the way it validates jobs and queues
(`InvalidDefinitionError`): unique name, a registered target job, a parseable
cron expression, a valid zone, and an input that encodes through the job's
codec. The time zone is required and explicit — `'UTC'` must be spelled —
because a cron expression without a zone silently means "wherever this worker
runs", which is exactly the implicit dependency the registry exists to
forbid. The input is encoded once at validation and persisted; it is a static
snapshot, the same posture every other persisted boundary takes.

### Persistence

A new table under the same versioned migration regime (ADR-0013: a new ledger
version at ship time, checksummed, immutable, probed by required-relations
validation), and the in-memory analogue maintained at a single write path:

```ts
export interface StoredScheduleRecord {
  readonly scheduleName: string
  readonly cron: string
  readonly timeZone: string
  readonly jobName: string
  /** The schedule's input in its encoded (serializable) form. */
  readonly input: unknown
  /** The next occurrence to fire, in UTC. The CAS guard for ticking. */
  readonly nextRunAt: DateTime.Utc
  readonly updatedAt: DateTime.Utc
}
```

The storage port grows three operations, implemented by both adapters:

```ts
export interface QffectStorageService {
  /** Inserts or updates declared schedules; insertion seeds nextRunAt with the supplied value. */
  readonly upsertSchedules: (request: {
    readonly schedules: readonly StoredScheduleRecord[]
  }) => Effect.Effect<void, QffectStorageError>
  /** Returns schedules among `names` whose nextRunAt is due at `now`, bounded by `limit`. */
  readonly listDueSchedules: (request: {
    readonly names: readonly string[]
    readonly now: DateTime.Utc
    readonly limit: number
  }) => Effect.Effect<readonly StoredScheduleRecord[], QffectStorageError>
  /** Advances nextRunAt iff it still equals `observedNextRunAt` — the tick's claim. */
  readonly advanceSchedule: (request: {
    readonly scheduleName: string
    readonly observedNextRunAt: DateTime.Utc
    readonly nextRunAt: DateTime.Utc
  }) => Effect.Effect<ClaimTransitionResult, QffectStorageError>
}
```

### Reconciliation

A worker reconciles its declared schedules when it starts, before its first
tick: new names are inserted with `nextRunAt` seeded to the next occurrence
after now (creation never backfills the past), and existing rows are updated
when their declaration changed — a changed `cron` or `timeZone` recomputes
`nextRunAt` from now, a changed input only replaces the snapshot.

Ticking is registry-scoped, the unknown-job doctrine applied to schedules: a
worker ticks only schedule names its registry declares. Removing a schedule
from code therefore stops its ticking in deployments that no longer declare
it, while leaving the row for registries that still do — shared storage can
serve runtimes with wider registries, and a row no registry declares is
dormant data holding no capacity, not a live timer. Deleting dormant rows is
an operator action for now; a management API is deferred.

### Ticking

Ticking lives in the worker maintenance path beside retention pruning
(ADR-0018's second duty), gated by the poll interval rather than the
retention cadence: the effective tick resolution equals `QffectPollInterval`
(default one second), which matches cron's useful resolution — second-level
expressions need a sub-second poll interval, and that is documented rather
than engineered around. Any worker may perform a tick; correctness never
depends on which one wins.

One tick, per due schedule:

1. **Compute the occurrence.** The occurrence to fire is
   `Cron.prev(cron, now)` — the most recent occurrence at or before now. The
   schedule was due, so this is its due occurrence. When `nextRunAt` lags
   more than one occurrence behind (no worker was alive), the intermediate
   occurrences are skipped: one enqueue fires for the most recent missed
   occurrence and the schedule advances to the future.
2. **Enqueue the target job** through the ordinary enqueue path — the stored
   encoded input, the retry policy resolved in the ticking worker's
   environment (the tick is the enqueue, so ADR-0019's resolution moment is
   honored) — with a derived idempotency key:
   `qffect:schedule:<name>:<occurrence epoch millis>`. The reserved prefix
   keeps schedule keys out of the way of user keys in the target job's key
   space.
3. **Advance the schedule** with `advanceSchedule`, observed-value-conditional
   like every settlement write: `nextRunAt` moves from the observed value to
   `Cron.next(cron, now)`. A `stale` outcome means another worker advanced it
   first — a no-op, not an error.

Enqueue-before-advance is deliberate. A crash between the two re-ticks the
same occurrence later, and the deterministic key deduplicates the second
enqueue; the opposite order would lose an occurrence on the same crash.
Racing workers compose the same way: both may enqueue (one record survives,
the other call reports `'idempotent'`), both attempt the advance, one
applies. Exactly-once enqueueing per occurrence is the sum of at-least-once
ticking and a per-occurrence idempotency key — no leader, no lock held across
the enqueue.

The dedup guarantee inherits ADR-0018's bound: a key deduplicates while the
occurrence's record is retained. Re-ticks of one occurrence happen only
within the crash-recovery window, far inside the default retention ages; an
operator who prunes terminal records near-instantly weakens cross-worker tick
dedup accordingly, and the retention documentation must say so.

**Overlap is not the scheduler's concern.** A new occurrence enqueues
regardless of whether the previous occurrence's record is still non-terminal.
Skipping would require the tick to observe job state — a new coupling between
the scheduler and the run ledger — while queue concurrency already bounds
simultaneous execution and handlers that need mutual exclusion need it
against retries anyway. An overlap policy can be added later as data on the
schedule without changing this shape.

Every performed tick surfaces on the worker stream:

```ts
export type ScheduleTickedEvent = {
  readonly type: 'schedule.ticked'
  readonly scheduleName: string
  readonly jobName: string
  readonly queueName: string
  readonly jobId: JobId
  readonly occurrenceAt: DateTime.Utc
  readonly outcome: 'enqueued' | 'idempotent'
}
```

## Alternatives considered

**A leader-elected scheduler.** Rejected. Leader election is real
infrastructure (a lease of its own, failover, fencing) bought to serialize an
operation that the conditional advance plus the idempotency key already make
safe to race. The same reasoning applies to running `Schedule.cron` in one
in-process fiber: it ties firing to one process's lifetime, which is the
missed-occurrence problem, not its solution.

**Self-re-enqueueing jobs as the recurrence mechanism.** Rejected. Computing
the next occurrence from the previous run's settlement ties the cadence to
handler outcomes — a retried or terminally failed run stalls or kills the
schedule — and erases the schedule as an inspectable identity separate from
its runs.

**Backfilling missed occurrences.** Rejected for the first version. Replaying
N missed occurrences after downtime turns recovery into a thundering herd,
and for the dominant cron workload — periodic effects where only recency
matters — firing the most recent missed occurrence is the wanted semantics.
A bounded backfill count can later become data on the schedule; skipping
entirely was rejected because it silently loses the "this period's run
happened" signal for the period that just passed.

**Pre-materializing occurrences as delayed records.** Rejected. Enqueueing
future occurrences ahead of time turns the jobs table into a calendar: every
schedule edit must find and rewrite its materialized future, and an unbounded
horizon of pending records exists only to encode what `Cron.next` computes
for free.

**A runtime CRUD API as the primary surface.** Rejected for the first
version. Jobs and queues are declared in the registry and validated at layer
build; schedules follow the same declaration discipline, which keeps
"what recurs in this system" reviewable in code. A management API (pause,
trigger-now, delete) layers on later without changing the durable shape.
Queue-level pause/resume is a separate gap and explicitly out of scope here.

## Consequences

This is the largest surface of the open roadmap items, and it is now a
committed shape: a new table and migration version, three new storage port
operations on both adapters, a second duty in the maintenance path, one new
worker event, and a new public declaration surface (`defineSchedule`, the
`schedules` registry slot).

The scheduler's clock discipline mirrors the rest of the runtime: occurrences
are computed by Effect's `Cron` in the schedule's zone, persisted and compared
as UTC instants, and all "now" reads come from Effect's clock, so the whole
tick path is deterministic under `TestClock`. Daylight-saving semantics
(skipped and repeated local times) are owned by `Cron`'s zone math; qffect
persists only the resulting instants.

Tests must cover the exactly-once and catch-up contracts in both adapters:

- two workers ticking the same due schedule produce exactly one enqueued
  record per occurrence (idempotent dedup plus one applied advance);
- a crash between enqueue and advance re-ticks idempotently — the occurrence
  fires once;
- a schedule whose `nextRunAt` lags several occurrences fires exactly one
  catch-up enqueue for the most recent missed occurrence and advances to the
  future;
- reconciliation: a changed cron or zone recomputes `nextRunAt` from now, a
  changed input replaces only the snapshot, an unchanged declaration touches
  nothing, and a freshly inserted schedule never fires for the past;
- registry-scoped ticking: a worker ignores due schedules its registry does
  not declare;
- zone math: occurrences across a DST transition fire at the local times the
  expression declares, asserted with fixed instants under `TestClock`;
- `schedule.ticked` events report the occurrence and outcome for both the
  enqueued and the deduplicated case.

## Links

- [ADR-0007: Define the high-level Effect API](./ADR-0007-define-high-level-effect-api.md)
- [ADR-0013: Schema migration ownership and validation](./ADR-0013-schema-migration-ownership-and-validation.md)
- [ADR-0018: Bound terminal record retention](./ADR-0018-bound-terminal-record-retention.md)
- [ADR-0019: Use data-shaped retry backoff strategies](./ADR-0019-use-data-shaped-retry-backoff-strategies.md)
