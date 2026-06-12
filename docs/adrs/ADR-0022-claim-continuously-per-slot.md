# ADR-0022: Claim continuously per worker slot

- Date: 2026-06-13
- Status: Accepted
- Amends: [ADR-0008](./ADR-0008-design-minimal-in-memory-queue.md), [ADR-0020](./ADR-0020-add-durable-batch-handlers.md), [ADR-0021](./ADR-0021-own-worker-settlement-fibers.md)

## Context

Worker claiming is poll-discrete. Each poll issues one `claimBatch` with
`maxCount` equal to the worker's local concurrency, forks one fiber per
execution unit, and then waits: the per-poll event stream ends only when every
unit has reported, and the next poll — the next claim — starts only after
that. The runtime marks the gap explicitly: "Claiming pauses until the claim
set finishes; continuous per-slot claiming is intentionally not implemented
yet."

The cost is utilization. A worker at `concurrency: 10` that draws one slow job
and nine fast ones runs nine empty slots until the slow job settles: the
advertised concurrency holds only at poll boundaries, and sustained throughput
collapses toward the slowest job of each claim set whenever job durations
vary. The durable capacity model is not at fault — the queue would happily
admit ten running records — the worker simply stops asking for work it has
room for.

ADR-0021 built the structure a fix needs. The worker owns the fibers that
carry settlement responsibility, claiming and forking are one uninterruptible
step, and teardown interrupts those fibers, awaits their exits, and
release-sweeps a recorded claim set. Refilling freed slots is the natural
extension of that ownership: the only things poll-discreteness still provides
are a barrier to hang the per-poll event groups on and a place for the idle
sleep — neither needs the barrier.

## Decision

The worker claims whenever it has free slots, not when the previous claim set
settles. The per-poll stream-of-streams becomes one long-lived callback
stream per worker, and the claim/fork/teardown discipline from ADR-0021
carries over worker-scoped: one fiber collection, one active claim set, one
closing drain for the worker's lifetime.

**Slots are the unit of accounting, counted in records.** The worker
concurrency is a budget of slots. An individual unit holds one slot, a batch
call of `n` records holds `n` (the weighted accounting ADR-0020 said
continuous claiming would need), and an `unknown-job` unit holds one until its
release lands. A slot frees when its record settles — completes, retries,
fails, releases, or reports lost — so records in flight never exceed the
worker concurrency, exactly as today, but the bound is now maintained
continuously instead of per poll.

**Claims are serialized and demand-sized.** At most one `claimBatch` is in
flight per worker. A claim is issued when at least one slot is free, with
`maxCount` equal to the number of slots free at that moment. Slots freed while
a claim is in flight are picked up by the next claim, so refills coalesce
under load into fewer, larger claims — without timers, and without holding
leases or idling capacity to wait for a fuller claim. The storage port is
unchanged: `claimBatch` already takes `maxCount`, and settlement was always
per record.

**Refill is gated on event delivery, keeping the worker pull-driven.**
Settlement writes stay uninterruptible and unconditional. The events a unit
emits afterward go to the stream's queue, which is bounded (sized by the
worker concurrency) with the `suspend` strategy, and a unit's slots count as
free only once its events have been accepted. A consumer that stops pulling
stops accepting events, suspended offers stop slots from freeing, and refill
halts within one buffer of undelivered events. The pull-driven contract
ADR-0008 and ADR-0021 promise is restated for continuous claiming:

> Nothing is claimed until the stream is consumed; at any instant at most
> `concurrency` records are claimed; a consumer that stops pulling stops the
> worker from claiming more; and closing the stream — interruption, a finite
> consumer, or a failure — interrupts the unit fibers, awaits their exits, and
> releases every still-owned claim before the close completes.

**Idle is a whole-worker condition.** An empty claim while units are still in
flight emits nothing: the worker is busy, not idle, and it claims again when a
unit settles or when the poll interval elapses, whichever comes first. An
empty claim with every slot free emits `worker.idle`, and the idle sleep keeps
its placement — after `worker.idle` is emitted, at the start of the next claim
attempt — so finite consumers under `TestClock` never wait on it. Maintenance
(`runDueMaintenance`) runs before each claim attempt, cadence-gated exactly as
it is gated per poll today.

**Batch grouping stays per claim.** Each claim's records partition into
execution units by ADR-0020's rules, applied to a demand-sized claim set.
Under load, the single-flight claim discipline fattens claims — and therefore
batch calls — automatically; a worker whose records settle one at a time gets
claims, and batches, of one. That is the intended trade: ADR-0020's doctrine
that qffect must not wait after claiming to fill a batch extends to not
idling free slots before claiming to fill one.

**Per-poll event groups disappear.** The worker stream becomes one continuous
event sequence that ends only on teardown or failure. The public event
vocabulary is unchanged; only the internal group boundary (one `Queue.end` per
poll) goes away, replaced by the worker-scoped close.

## Alternatives considered

**Shrink the barrier instead of removing it.** Claim fewer records per poll so
the slowest job delays a smaller set. Rejected: it tunes the collapse rather
than fixing it — any barrier synchronizes fast slots to the slowest job in
their set, and smaller polls buy that for more storage round trips.

**One claim loop per slot.** Fork `concurrency` independent loops, each
claiming `maxCount: 1`. Rejected: it multiplies claim calls by the worker
width — each a PostgreSQL transaction taking queue advisory locks — destroys
the natural coalescing of single-flight claims, and makes the claim set and
teardown bookkeeping per-slot state that must be reassembled to honor the
drain guarantee.

**A refill floor to protect batch sizes.** Wait until at least `k` slots are
free before claiming so batch handlers see fuller groups. Rejected: it idles
capacity to manufacture batch shape, the same trade ADR-0020 already rejected
for post-claim waiting. A deployment that wants fuller batches has the levers
that do not waste capacity: a larger `maxSize`, more enqueue pressure, or
fewer workers per queue.

**Decouple refill from consumption with an unbounded or dropping buffer.**
Rejected: unbounded buffering lets a worker claim and run work forever for a
consumer that stopped pulling — exactly what the pull-driven contract exists
to prevent — and a dropping or sliding buffer loses worker events, which are
the only observability surface the worker has.

## Consequences

Worker utilization tracks job completion instead of poll completion: a freed
slot is refilled as soon as storage has due work, regardless of what the rest
of the claim set is doing.

Storage sees more and smaller claim calls — in the worst case one per settled
record, comparable to the pre-ADR-0020 claim-per-record loop, and each a
PostgreSQL transaction acquiring queue advisory locks. Single-flight claiming
bounds the rate (claims cannot outnumber settlements plus poll-interval
wakes), and coalescing recovers larger claims exactly when the worker is busy
enough for it to matter.

Accepting this ADR amends ADR-0008 (claiming is no longer poll-discrete, and
`worker.idle` is sharpened to a whole-worker condition), ADR-0020 (batch
groups are sized by demand-sized claims, and slot accounting becomes the
weighted form it predicted), and ADR-0021 (fiber and claim-set ownership move
from poll scope to worker scope; the teardown guarantee itself is unchanged).

Tests must cover the strengthened scheduling contract directly:

- a slow job does not block free slots: under `TestClock`, a worker holding
  one long-running job keeps claiming and settling fast jobs on its remaining
  slots before the slow job finishes;
- records in flight never exceed the worker concurrency across refills,
  counted in records with a batch handler registered;
- a consumer that stops pulling halts refill: claims stop within the event
  buffer bound, and a finite `Stream.take` consumer claims a bounded amount of
  work;
- interruption mid-refill drains: every claimed record is settled or released
  before `Fiber.interrupt` returns, including records claimed by a refill that
  raced the interruption;
- an empty claim while units run emits no `worker.idle` and schedules a
  poll-interval retry; an empty claim with all slots free emits `worker.idle`
  once, and the idle sleep keeps its TestClock-safe placement;
- batch grouping holds per claim: refill claims group their own records by
  job name and never merge with records from earlier claims;
- the maintenance cadence is unaffected by claim frequency.

## Links

- [ADR-0008: Design the minimal in-memory queue](./ADR-0008-design-minimal-in-memory-queue.md)
- [ADR-0020: Add durable batch handlers](./ADR-0020-add-durable-batch-handlers.md)
- [ADR-0021: Own worker settlement fibers so interruption drains them](./ADR-0021-own-worker-settlement-fibers.md)
