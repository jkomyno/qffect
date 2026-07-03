# ADR-0023: Add job priorities

- Date: 2026-06-13
- Status: Accepted

## Context

ADR-0007 deferred priorities because "queue priority affects claim order,
fairness, storage indexes, and operator expectations; it needs a separate
design pass." COMPARISON.md records the gap against both compared libraries.

Claiming today has no caller-controlled ordering between due records. The
PostgreSQL adapter selects candidates by `(run_at, enqueued_at, job_id)`
within each queue; the in-memory adapter scans records in insertion order. A
producer that enqueues a backlog of bulk work and then one urgent job has no
way to move the urgent job ahead of the backlog short of a dedicated queue —
which partitions durable capacity, not order.

## Decision

Priority is data on the record, resolved at enqueue time and persisted with
it: a signed 32-bit integer where **smaller claims earlier**, defaulting to
`0`. Claim order within a queue becomes
`(priority, run_at, enqueued_at, job_id)`, all ascending. Cross-queue order is
unchanged — `claimBatch` still visits queues in stable name order under each
queue's durable capacity — so priorities order records within one queue and
never arbitrate between queues; capacity does that.

Smaller-first keeps every claim-order column ascending — one index direction,
one `Order` — and gives the nice-style semantics that make both directions
expressible from the `0` default: negative priorities jump ahead of unmarked
work, positive priorities yield to it.

**Declaration sites.** The job contract carries the default and the enqueue
call may override it:

```ts
export interface JobDefinition<Name extends string = string, Input = unknown> {
  readonly name: Name
  readonly queue: QueueDefinition
  readonly input: Schema.Codec<Input, unknown, never, never>
  readonly retry?: RetryPolicy
  /** Claim order within the queue; smaller claims earlier. Defaults to 0. */
  readonly priority?: number
}

export interface EnqueueOptions {
  readonly delay?: Duration.Input
  readonly idempotency?: { readonly key: string }
  /** Overrides the contract's priority for this record. */
  readonly priority?: number
}
```

The effective priority — enqueue override, else contract value, else `0` — is
resolved when the record is written, the same resolution moment ADR-0019 uses
for the retry snapshot: redeploying with different definitions never reorders
records already stored. `StoredJobRecord` gains a required `priority` field,
and the run span gains a `qffect.job.priority` attribute; the worker event
vocabulary is unchanged.

Validation follows the existing posture — rejected, never clamped or rounded:
a non-integer or out-of-int32-range priority on a definition is an
`InvalidDefinitionError` at layer build, and on an enqueue override an
`InvalidEnqueueOptionsError`.

**Ordering is strict, and documented as strict.** A steady stream of
high-priority records starves lower priorities for as long as it lasts; that
is the declared meaning of the value, not a defect to engineer around.
Fairness between workloads is what distinct queues with their own concurrency
are for. Aging is deferred (see Alternatives).

> **Superseded in part by [ADR-0027](./ADR-0027-bound-priority-starvation.md).**
> Unbounded starvation was reconsidered as a liveness hole rather than a
> feature: ADR-0027 adds a max-wait override (default five minutes,
> `'unbounded'` to restore the behavior below) so ordering is strict _up to_
> the starvation threshold. The strict order this section defines is exactly
> the order ADR-0027 falls back to for every record that has not yet aged.

**PostgreSQL.** The next ledger version (numbers follow ledger order at ship
time, per ADR-0019's convention) ships, under the ADR-0013 regime:

- the column, as `priority integer not null default 0` added with
  `add column if not exists` — the default is historically exact, not invented
  data: every pre-priority record had equal standing, and `0` with the
  existing `(run_at, enqueued_at)` tiebreak reproduces that standing
  precisely, so no ADR-0019-style drain guard is needed;
- a replacement claim index on
  `(queue_name, state, priority, run_at, enqueued_at)`, dropping
  `qffect_jobs_claim_queue_due_idx` in the same version and updating the
  required-relations probe list.

Because migration artifacts are immutable, a later migration extends that
replacement index to the current physical shape:
`(queue_name, state, priority, run_at, enqueued_at, job_id)`. The final
`job_id` column matches the public tie-break instead of leaving PostgreSQL to
sort equal `(priority, run_at, enqueued_at)` groups during claim.

The lease index `(queue_name, state, lease_expires_at)` is unchanged. It
serves the active-lease capacity count, which has no order, and the
expired-lease candidate side, whose population exists only after crashes and
stays small by construction — sorting it at claim time is cheaper than
maintaining a priority-shaped index for it. Expired records still compete in
the same `(priority, run_at, ...)` candidate order; only the index shape
differs between the two claimable populations.

**In-memory.** Per the repository's data-structure doctrine, the adapter gets
the analogue of the new claim index instead of growing its scan: per queue, an
ordered sequence of priority buckets, each bucket a min `BinaryHeap` (the
existing `util/heap.ts`) over queued records driven by one explicit `Order` on
`(runAt, enqueuedAt, jobId)`. Claiming walks buckets in ascending priority and
pops due roots; because a bucket's root carries its earliest `runAt`, a bucket
whose root is not due holds nothing due, and the walk skips it whole.

The index is maintained at the single record write path: every transition
into `queued` (enqueue, retry, release) pushes, and only claiming pops —
records leave `queued` no other way, and pruning never touches it — so heap
membership cannot drift from the record map. Expired-lease reclaim reads a
per-queue running-record index maintained at the same single write path (the
in-memory analogue of the PostgreSQL lease index) and sorts its small
candidate set at claim time, mirroring the PostgreSQL decision for the same
small-population reason.

**Batch grouping interaction (ADR-0020).** Records still group by job name in
claim order; claim order is now priority-aware, so the records of one batch
call arrive priority-ordered, and mixed priorities of one job name still share
a call. That is correct by the layering: priority decides which records are
admitted first, the batch is only the execution shape of records already
claimed.

## Alternatives considered

**Larger-first.** Rejected. It reads naturally ("higher priority") but forces
either a descending index column among ascending ones or a negated value in
the `Order`, and it puts urgent work in the unbounded direction. Smaller-first
with negatives keeps one uniform ascending order and bounds nothing.

**A queue-level default priority.** Rejected. Priority only orders records
within one queue, so only relative values matter there: any ordering a queue
baseline could express is already expressible with job-level values, and
unlike `retry` there is no runtime-wide fallback that a middle precedence
level would harmonize with. A third level would add resolution rules without
adding expressible orderings.

**Aging to prevent starvation.** Rejected for this decision. Aging makes the
effective order a function of time, which either breaks the index (recompute
on read) or turns the queue into a write-amplification machine (periodically
rewrite stored priorities). Strict order is the durable, inspectable contract;
if aging is ever wanted, it is a separate ADR that must solve the index shape,
not a flag on this one. ([ADR-0027](./ADR-0027-bound-priority-starvation.md) is
that ADR: it bounds starvation with a max-wait override that keeps both
adapters' claim structures intact, rather than the continuous aging rejected
here.)

**Fractional or unbounded priorities.** Rejected. The column is `integer`;
int32 keeps both adapters exact, Schema-checkable, and free of float
comparison edge cases. Gaps for later insertion are unnecessary — order is
computed, not materialized.

**Dedicated queues as the priority mechanism.** Rejected as the answer,
acknowledged as the existing workaround. Queues partition durable capacity;
two queues cannot express "urgent first, otherwise share the same concurrency
budget", which is exactly what a priority on one queue expresses.

## Consequences

A schema migration and a replaced claim index in PostgreSQL, a new ordered
claimable index in the memory adapter, one new field on the record schema and
both declaration sites, and a claim-query reorder in both adapters.
COMPARISON.md's priorities row flips when this ships.

During a rolling deploy, pre-priority workers that still order by
`(run_at, enqueued_at, job_id)` keep working after the migration: the
replacement index serves their claim query through its
`(queue_name, state)` prefix plus a sort — old semantics, possibly slower,
until the fleet converges.

Enqueue and claim hot paths grow by one integer comparison; the memory
adapter's claim path improves from a full scan to an index walk for the
queued population.

Tests must cover the ordering contract in both adapters:

- records are claimed in `(priority, runAt, enqueuedAt, jobId)` order within a
  queue, asserted by one shared contract test against both adapters;
- the enqueue override beats the contract default; absent both, the persisted
  priority is `0`;
- non-integer and out-of-range priorities are rejected at the declaring
  boundary (definition vs. enqueue) with the documented error types;
- a retried or released record re-enters the claimable order with its
  persisted priority;
- the memory index's membership matches the queued population after every
  transition (enqueue, claim, retry, release, fail, prune);
- legacy rows migrated with default `0` interleave correctly with new
  prioritized rows;
- a batch call's items arrive in priority order and mixed-priority records of
  one job still share a call.

## Links

- [ADR-0007: Define the high-level Effect API](./ADR-0007-define-high-level-effect-api.md)
- [ADR-0010: Productionize storage with PostgreSQL](./ADR-0010-productionize-storage-with-postgresql.md)
- [ADR-0013: Schema migration ownership and validation](./ADR-0013-schema-migration-ownership-and-validation.md)
- [ADR-0019: Use data-shaped retry backoff strategies](./ADR-0019-use-data-shaped-retry-backoff-strategies.md)
- [ADR-0020: Add durable batch handlers](./ADR-0020-add-durable-batch-handlers.md)
- [ADR-0027: Bound priority starvation with a max-wait override](./ADR-0027-bound-priority-starvation.md)
