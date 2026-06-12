# ADR-0021: Own worker settlement fibers so interruption drains them

- Date: 2026-06-12
- Status: Accepted, amended by [ADR-0022](./ADR-0022-claim-continuously-per-slot.md) (fiber and claim-set ownership move from poll scope to worker scope; the teardown guarantee itself is unchanged)
- Amends: [ADR-0008](./ADR-0008-design-minimal-in-memory-queue.md), [ADR-0020](./ADR-0020-add-durable-batch-handlers.md)

## Context

ADR-0008 promises guaranteed claim settlement: job execution is interruptible,
but the storage write that settles a claim — complete, retry, fail, or release
— is not, so an interrupted worker returns its claims to `queued` without
consuming attempts instead of leaking `running` records. The execution units
ADR-0020 introduced keep that discipline per unit: everything except the
decode/run race sits inside `Effect.uninterruptibleMask`, so once a unit is
running, its settlement write happens even when the worker fiber is
interrupted.

What the current structure does not guarantee is _when_ those writes finish
relative to the worker interruption. The worker runs its execution units
through `Stream.mapEffect(runExecutionUnit, { concurrency, unordered: true })`.
When the resolved worker concurrency is `1`, Effect dispatches to a sequential
implementation that runs each unit inline in the channel fiber, so interrupting
the worker transitively awaits the unit's masked settlement. When the resolved
worker concurrency is greater than `1` — including the common case where
`concurrency` is omitted and defaults to the sum of the polled queues' caps —
Effect dispatches to `Channel.mapEffectConcurrent`. That path starts each unit
with a root-level `runFork` and attaches it to the channel's forked scope only
through finalizers (`Fiber.runIn`).

Empirically — instrumented against `effect@4.0.0-beta.78` on 2026-06-12, while
testing ADR-0020's batch interruption — `Fiber.interrupt(workerFiber)` can
return _before_ those unit fibers have finished their settlement work. The
release writes still execute, uninterruptibly, but in fibers whose exit the
interruption did not await. The behavior is independent of batching; an
individual-handler worker at `concurrency: 2` reproduces it on the code as it
stood before ADR-0020.

That gap breaks the settlement promise in two ways.

**Interrupting and then proceeding races in-flight settlement.** The pattern
the promise exists for — a deployment interrupts the worker on SIGTERM, awaits
it, then closes its database pool — can now close the pool while release
writes are still in flight. A release that never lands leaves the record
`running` with a live lease and no heartbeats. The lease expires, and
expired-lease recovery does exactly what ADR-0010 says it must: reclaim with
`attempt + 1`, or fail the record with an `interrupted` failure when attempts
are exhausted. Worker shutdown — the one event the interruption doctrine says
must never consume an attempt — then consumes one, and can terminally fail a
job on its last attempt.

**A claimed record can briefly have no fiber responsible for it.** The poll
effect is interruptible: it calls `claimBatch`, plans execution units, and
hands them to the stream, which forks the unit fibers. Interruption landing
between `claimBatch` returning and a unit fiber starting strands every record
in that window — claimed, never run, never released — until lease expiry, with
the same attempt-consuming recovery as above. The window is narrow, but it is
the same bug class, and it is qffect's own: no upstream change to stream
teardown semantics can close it.

The root cause is shared by both cases: _settlement responsibility is a qffect
invariant — every record this worker claims must either be settled, released,
or observed as no longer owned by this worker — but the fibers that discharge
that responsibility are forked, tracked, and torn down by stream internals
qffect does not own. The transfer of responsibility from claim to fiber is also
not atomic with respect to interruption._ Uninterruptible settlement writes are
necessary but not sufficient. The worker must own the fibers carrying those
writes, so their exits become part of the worker's own exit.

## Decision

The worker owns every fiber that carries settlement responsibility, and worker
stream finalization awaits all of them. The
`Stream.mapEffect(..., { concurrency })` execution-unit scheduler is replaced:
each poll becomes a callback-backed event stream, and the poll itself forks,
tracks, and tears down the fibers that run its execution units.

**Claiming and forking are one uninterruptible step.** A poll claims its
records, plans execution units, records the claim set, and forks one fiber per
unit inside the same uninterruptible region. If the poll is interrupted before
it enters that step, it owns no records. Once `claimBatch` succeeds,
responsibility for every claimed record rests with the worker — with the unit
fibers while they run, and with the poll's own teardown for the case
interruption reaches a fiber before its settlement mask begins.

**Unit fibers are tracked by the worker, not by channel internals.** The poll
forks units into a worker-owned collection bound to the poll's scope. Teardown
interrupts and awaits that collection; qffect does not reconstruct in-flight
work from permits, latches, or emitted events. Events still flow to the stream
as each unit settles, preserving ADR-0008's "a job's events surface as soon as
that job settles" guarantee. The per-poll group completes when every unit has
reported.

**Teardown drains before it returns.** Closing the worker stream — whether by
interruption, a finite consumer like `Stream.take`, or a stream failure —
interrupts the unit fibers, _awaits their exits_, and then releases the poll's
recorded claim set before the stream's own finalization completes. Because
each started unit masks its settlement, awaiting exits is awaiting settlement
or claim-loss reporting. The closing release sweep covers the one window fiber
exits cannot — a unit fiber that interruption reaches after the fork but
before its settlement mask begins — and it is safe to run over the whole claim
set because every release is conditional on the claim's lease token: releasing
an already-settled record is a no-op. (A poll whose units have all reported
skips the sweep; the happy path adds no storage writes.) When
`Fiber.interrupt(workerFiber)` returns, every record still owned by that
worker has been completed, retried, failed, or released. The guarantee callers
get is the one ADR-0008 always intended:

> After an interrupted `runWorker` (or `processJobs` consumer) returns, no
> record claimed by that worker is still `running` under its lease.

**The worker stays pull-driven.** Nothing is claimed until the stream is
consumed, a finite consumer claims a bounded amount of work, and the idle
sleep keeps its placement (after `worker.idle` is emitted, at the start of the
following poll) so finite consumers under `TestClock` never wait on it. The
fix changes who forks and awaits unit fibers, not when polling happens.

**Concurrency accounting is unchanged.** All units of one poll may run
concurrently because the claim bound already caps in-flight records at the
worker concurrency (ADR-0020). Owning the forks makes this explicit instead of
delegating it to a channel option.

The dependency on `Stream.mapEffect`'s concurrent teardown semantics is
removed rather than worked around. Even if a future Effect release awaits those
fibers transitively, the claim-to-fork window would remain, and qffect's
settlement contract should not rest on internals it neither tests nor controls.
The observation is worth reporting upstream independently; this decision does
not wait on the outcome.

## Alternatives considered

**Keep `Stream.mapEffect` and add a drain latch.** Register a permit per unit
and `Stream.ensuring` an acquire-all before teardown completes. Rejected: the
channel still owns the fibers, so teardown can only infer in-flight work from
permit counts — derived state that must distinguish never-started records
(release them itself) from in-flight ones (wait on their permit) and that can
drift from the truth the fibers embody. Owning the forks lets teardown await
the fibers themselves and finish with one token-guarded release of the claim
set, with no started/not-started distinction to maintain.

**Report upstream and wait.** The empirical behavior may or may not be
intended `Channel.mapEffectConcurrent` semantics; either way, an upstream fix
cannot close the claim-to-fork window, and qffect's core durability promise
should not be a function of an undocumented teardown property of a beta
dependency. Reporting happens regardless; waiting does not.

**Document the weaker contract instead.** State that interruption returns
promptly and stragglers are cleaned up by lease expiry. Rejected: expired-lease
recovery consumes an attempt and terminally fails last-attempt jobs with an
`interrupted` failure. That converts routine shutdown into spurious retry and
failure outcomes — precisely what ADR-0008's release-without-consuming-an-
attempt exists to prevent. Lease recovery is the safety net for crashed
workers, not the settlement path for healthy ones.

**Run units sequentially everywhere.** `concurrency: 1` already has correct
teardown because the unit runs inline. Rejected: it abandons local worker
parallelism, the property the concurrency option exists to provide.

## Consequences

`processJobs`' inner loop is restructured around worker-owned forking. The
public API, the event vocabulary, the storage port, and handler contracts stay
unchanged. This ships as its own runtime change, separate from ADR-0020's
feature commit.

Worker shutdown becomes deterministic and slightly slower: interruption now
waits for an in-flight `claimBatch` to resolve and for in-flight settlement
writes. The wait is bounded — at most one claim, one storage write per record,
and the transient retry budget, which the policy layer already caps below
`leaseDuration - heartbeatInterval` (ADR-0012) — and it buys the guarantee
that makes "interrupt, await, close the pool" a correct shutdown sequence.

Tests must cover the strengthened contract directly:

- after `Fiber.interrupt` of a worker running individual handlers at
  `concurrency >= 2` returns, the interrupted records are immediately
  claimable on attempt 1, with no latch or `Deferred` observing
  `storage.release`;
- `Fiber.interrupt` of a worker running a batch handler at `concurrency >= 2`
  does not return while a release write is still in flight, and every
  interrupted record from that batch is immediately claimable on attempt 1 —
  replacing the release-latch workaround the ADR-0020 test suite needed under
  the old structure;
- interruption that lands after `claimBatch` has succeeded in storage but
  before any handler starts waits for the claim to resolve and releases every
  claimed record before the worker exits;
- a finite consumer (`Stream.take`) that closes the stream mid-poll drains
  in-flight units before `Stream.run*` returns, the same way interruption does;
- the pull-driven properties hold unchanged: nothing claims before
  consumption, and finite consumers under `TestClock` never wait on the idle
  sleep.

## Links

- [ADR-0008: Design the minimal in-memory queue](./ADR-0008-design-minimal-in-memory-queue.md)
- [ADR-0010: Productionize storage with PostgreSQL](./ADR-0010-productionize-storage-with-postgresql.md)
- [ADR-0012: Configure runtime policies through Effect Config](./ADR-0012-configure-runtime-policies-through-effect-config.md)
- [ADR-0020: Add durable batch handlers](./ADR-0020-add-durable-batch-handlers.md)
