# ADR-0025: Add per-job execution timeouts

- Date: 2026-06-13
- Status: Accepted

## Context

A hung handler on a healthy worker holds its claim forever. The worker
heartbeats every running record for as long as the handler runs, so the lease
never expires, the slot never frees, and the record consumes durable queue
capacity until the process dies. Lease expiry only rescues records whose
worker stopped heartbeating — and that recovery path consumes an attempt and
fails a last-attempt record with an `interrupted` failure (ADR-0010), so it is
the wrong tool for a live worker with a stuck handler. Nothing today lets
anyone declare how long an execution attempt may take.

COMPARISON.md records the gap; only one compared library has the feature.

## Decision

A timeout is handler execution policy, declared on the handler, enforced by
the worker, and **not persisted**. ADR-0020 drew the line this decision sits
on: queue concurrency is a durable capacity policy, batch size is a handler
execution policy — and how long one handler call may run is a property of the
handler implementation and its backends, so the value must travel with the
code that runs, not with the record. Two workers processing the same job
contract against different backends may legitimately enforce different
budgets, exactly as they may use different batch sizes.

```ts
export interface HandlerOptions {
  /**
   * Upper bound on one handler call. Expiry interrupts the handler and fails
   * the attempt with a JobTimeoutError, retrying under the record's policy
   * snapshot. No default: an absent timeout means unbounded execution.
   */
  readonly timeout?: Duration.Input
}

export declare const defineHandler: <const Name extends string, Input, Error = never, Requirements = never>(
  job: JobDefinition<Name, Input>,
  run: (args: JobRunArgs<Input>) => Effect.Effect<void, Error, Requirements>,
  options?: HandlerOptions,
) => JobHandler<Name, Input, Error, Requirements>

export interface BatchHandlerOptions {
  readonly maxSize: number
  /** Upper bound on one batch handler call; expiry settles every decoded record in the call. */
  readonly timeout?: Duration.Input
}
```

A declared timeout must be a positive finite duration, validated at worker
startup like `batch.maxSize` (an `InvalidDefinitionError`). There is **no**
`timeout < leaseDuration` invariant: heartbeats keep leases alive during long
runs by design, so the lease bounds worker death while the timeout bounds
execution — the two durations protect against different failures and neither
constrains the other.

**Enforcement is a third arm in the existing race.** The interruptible region
of an execution unit is today a `raceFirst` between the decode/run effect and
the heartbeat loop's claim-loss arm; it gains a clock arm that fires after the
configured timeout. When the timeout arm wins, Effect's race interrupts the
losing handler effect and awaits its exit, and only then does the unit settle
the record — through the ordinary expected-failure path — with a typed
`JobTimeoutError` carrying the job name and the exceeded budget.

Awaiting the loser is load-bearing, not incidental: qffect never settles a
record whose handler may still be applying side effects, because a settled
record is immediately claimable elsewhere and a still-running handler would
mean two owners. The consequence is stated plainly: interruption is
cooperative. A handler inside `Effect.uninterruptible` extends the effective
timeout until its mask ends, and a synchronously blocked event loop cannot be
preempted at all. That is the correct trade — see Alternatives for why the
fiber is never abandoned.

**A timeout is an expected failure.** It consumes the attempt and retries
under the record's persisted policy snapshot (ADR-0019), terminal on
exhaustion — distinguishing "took too long" (expected, retryable, visible as a
typed error) from worker death (release or lease recovery, `interrupted`
failure). It is not marked `PermanentFailure`: slowness is the canonical
transient condition, and exhaustion already terminates the deterministic case.
No new worker event is needed; the outcome surfaces as `job.retrying` or
`job.failed` with the failure payload, where consumers can match the error's
tag.

**Batch handlers time out per call.** One handler call is one side-effect
boundary (ADR-0020), and qffect cannot interrupt part of one call. On expiry,
every decoded record in the call settles independently with the same
`JobTimeoutError` — each under its own attempt counter and policy snapshot —
exactly like a handler-level expected failure does today. Decode-failed
records settled before the call are untouched.

**There is no default timeout.** Deriving one from retry timing or the lease
would invent semantics neither value declares, and long-running handlers under
a heartbeat are legitimate today; making them fail by default is a behavior
change with no declaration behind it.

## Alternatives considered

**Persist the timeout per record, like the retry snapshot.** Rejected. The
retry snapshot pins producer intent about scheduling, which must survive
deploys (ADR-0019). A timeout calibrates the handler implementation, which
deploys change: a snapshot would strand already-enqueued records against a
stale budget, so a release that legitimately slows a handler — a bigger model,
a new provider — would time out the backlog, consume its attempts, and
terminally fail last-attempt jobs for taking exactly as long as the current
code takes. That is the inverse of the drift ADR-0019's snapshot prevents.
Not persisting also means no schema migration and no legacy-row policy.

**Declare the timeout on the job contract.** Rejected. The producer declares
what the job means, not how long a particular worker's implementation needs;
contract-level values would force every worker fleet to share one budget, the
same reasoning that kept batch size off the queue in ADR-0020. An SLA on
delivery time is a real concept, but it is an observability concern over
enqueue-to-settle latency, not an execution bound.

**Settle on expiry and abandon the handler fiber.** Rejected. Detaching the
fiber makes the timeout fire punctually even against a masked handler, but it
settles a record whose side effects may still be running: the retry — possibly
on another worker — then executes concurrently with the zombie. Trading a held
slot for duplicate execution inverts the queue's most important invariant. The
slot a masked handler holds is the honest signal that work is still running.

**Treat a timeout as a defect.** Rejected. A defect means "re-running cannot
help, a bug decided this" and bypasses the retry budget. Slowness is
operational, frequently transient, and exactly what retry budgets exist for.

**Treat a timeout as an interruption and release the claim.** Rejected.
Releases do not consume attempts, so a deterministically hanging handler would
retry forever at full queue capacity — an infinite-loop poison pill. Consuming
the attempt is the point: the budget bounds how much capacity a hanging job
can burn before it fails terminally and becomes inspectable.

**Stop heartbeating after a budget and let the lease expire.** Rejected. It
reuses the crash-recovery path for a live worker: the record waits out the
remaining lease, recovery consumes an attempt anyway, the failure reads
`interrupted` instead of naming the timeout, and the still-running handler
keeps applying side effects while another worker reclaims the record — the
duplicate-execution problem again, plus a worse diagnosis.

## Consequences

A new typed error joins the public failure vocabulary (`JobTimeoutError`,
Schema-backed like the existing errors — it travels inside `JobFailure`, not
in the worker stream's error channel). `defineHandler` gains an optional
options argument, `BatchHandlerOptions` gains a field, and the worker's run
race gains an arm. No storage port change, no schema migration, no policy
reference, no new worker event.

Tests must cover the enforcement contract:

- under `TestClock`, a handler exceeding its timeout is interrupted and the
  record retries under its policy snapshot with a `JobTimeoutError` failure;
- attempt exhaustion through repeated timeouts fails the record terminally
  with the timeout error, not `interrupted`;
- a batch call timing out settles every decoded record independently, on
  differing attempt counters, and leaves decode-failed records' earlier
  settlements untouched;
- a handler that masks interruption delays settlement until the mask ends —
  the record is settled exactly once, after the handler's exit;
- handlers without a timeout are byte-for-byte unaffected, including
  long-running handlers outliving `leaseDuration` under heartbeats;
- a non-positive or non-finite timeout is rejected at worker startup;
- worker interruption during a timed run still releases without consuming an
  attempt (the timeout arm does not change ADR-0021's teardown semantics).

## Links

- [ADR-0010: Productionize storage with PostgreSQL](./ADR-0010-productionize-storage-with-postgresql.md)
- [ADR-0017: Mark permanent failures on error values](./ADR-0017-mark-permanent-failures-on-error-values.md)
- [ADR-0019: Use data-shaped retry backoff strategies](./ADR-0019-use-data-shaped-retry-backoff-strategies.md)
- [ADR-0020: Add durable batch handlers](./ADR-0020-add-durable-batch-handlers.md)
- [ADR-0021: Own worker settlement fibers so interruption drains them](./ADR-0021-own-worker-settlement-fibers.md)
