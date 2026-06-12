# ADR-0011: Storage adapter error classification and retry discipline

- Date: 2026-06-11
- Status: Accepted, amended by [ADR-0012](./ADR-0012-configure-runtime-policies-through-effect-config.md) (shared policy configuration) and [ADR-0017](./ADR-0017-mark-permanent-failures-on-error-values.md) (expected errors marked as permanent failures settle without consuming retries)
- Extends: [ADR-0010](./ADR-0010-productionize-storage-with-postgresql.md)

## Context

ADR-0010 requires that adapter methods map infrastructure failures to
`QffectStorageError` before they cross the port boundary. That rule is
about what type crosses the boundary, not about whether the operation
should be retried before propagating the error.

Two degenerate approaches both turn out wrong in production:

**No retry at all.** A single transient connection blip or a PostgreSQL
deadlock (which the engine generates intentionally to resolve lock cycles)
fails the operation immediately. For heartbeat, one transient error
permanently disables lease renewal for the life of the job — the lease
eventually expires, another worker reclaims the job, and the original
worker's settlement write (complete, fail, retry) lands as a no-op stale
write. The job runs twice.

**Unbounded retry on all errors.** A permanent error — a unique constraint
violation, an unexpected schema shape, a decode failure — retries forever,
consuming a connection and preventing the operation from signalling the
failure. For heartbeat specifically, an infinite retry loop means the
heartbeat never returns an error, so the runtime can never tell a broken
storage layer from a healthy one; the job fiber continues executing against
an adapter that can no longer persist its outcome.

The root issue is that not all `QffectStorageError`s represent the same
condition. Some are transient (the engine or network will resolve them on
the next attempt); others are permanent (retrying cannot change the
outcome).

## Decision

Storage adapters classify infrastructure errors as retryable or permanent
before applying any retry. Transient errors are retried a small, bounded
number of times with a short fixed delay. Permanent errors propagate
immediately after the first failure.

**Retryable errors** are those where a later attempt on the same inputs has
a reasonable chance of succeeding because the cause is external and
self-resolving: deadlocks, transient connection failures, and similar
engine-level interruptions that leave data consistent.

**Permanent errors** are those where the inputs, schema, or data state make
the operation impossible regardless of retries: unique constraint
violations, decode failures, unexpected schema shapes, and similar
deterministic failures.

The PostgreSQL adapter implements this classification in `isRetryableStorageCause`
(`postgres/errors.ts`). It inspects the cause directly and, for Effect Cause
wrappers, extracts the innermost `SqlError`. The retry policy (`transientRetryPolicy`)
applies to `claim`, `heartbeat`, and the settlement transitions — `complete`,
`retry`, `fail`, and `release`: up to 3 retries with jittered exponential
backoff (1 s base, factor 2 — roughly 1 s, 2 s, 4 s; ~7 s worst case
before jitter), gated on `isRetryableStorageCause`.

The shape follows the prevailing discipline for retrying transient
infrastructure errors: a small bounded attempt count, exponential growth,
and jitter to avoid synchronized retry storms across workers. Deadlocks and
serialization failures resolve well under the first delay; the later,
longer delays exist for transient connection failures, which need a
seconds-scale window to be worth retrying at all. The total budget is
bounded by the heartbeat envelope: it must stay well below
`leaseDuration - heartbeatInterval` (20 s at the defaults), so a heartbeat
that is still retrying can never outlive the lease it is trying to renew.

Settlement writes must be covered for the same reason heartbeat is: a
transient error on a settlement means the job's outcome never lands, the
lease expires, and another worker re-runs work that already finished. All
settlement transitions are guarded by the claim predicate (job id, worker
id, lease token, unexpired lease), so re-running them is safe: if a prior
attempt actually committed before the connection dropped, the retried
update matches zero rows and reports `stale` — which the runtime already
treats as a lost claim, never as a second execution.

`enqueue` is deliberately excluded. An insert is not stale-guarded: the
adapter cannot distinguish "never applied" from "applied but
unacknowledged", so a blind retry after a connection drop can convert a
committed insert into a spurious unique-violation error. The enqueue error
surfaces to the caller, who holds both the retry decision and the
idempotency key that makes a caller-side retry safe.

The retry policy belongs to the adapter, not the runtime. The runtime calls
`storage.heartbeat(...)` directly and observes either a `ClaimTransitionResult`
or a `QffectStorageError`. It has no knowledge of what makes an error
retryable — that is an infrastructure detail. Future adapters for other
backends will apply the same classification discipline using their own
infrastructure error types; the predicate and retry count may differ, but
the structure must not change.

When retries are exhausted or the error is permanent, the `QffectStorageError`
propagates. For heartbeat, this exits `keepClaimAlive`, which terminates
the `raceFirst` race with the job fiber via the error channel. The runtime
treats this as a genuine storage failure and surfaces it as a worker stream
error — the correct signal that the storage layer is broken rather than
temporarily slow.

## Consequences

Transient storage blips during claim, heartbeat, and settlement are
absorbed within the adapter without surfacing to the runtime. The retry
bound (currently 3 retries, ~7 s worst-case before jitter) is
intentionally bounded well below the lease envelope so that it does not
mask a degraded storage layer: a storage outage longer than roughly seven
seconds still surfaces as a worker stream error before any lease expires.

A retried settlement whose first attempt committed but was not
acknowledged reports `stale` instead of `applied`. The runtime emits a
claim-lost event in that case, so the worker event stream may undercount
completions during storage turbulence; the persisted job state is still
correct and the job never runs twice because of the retry.

Permanent errors propagate on the first failure, which means adapters must
not swallow or reclassify errors to avoid retrying them. Any new error type
in a PostgreSQL upgrade that could be either transient or permanent must be
explicitly classified in `isRetryableStorageCause`; the default is
permanent (no retry).

Future adapters must implement the same discipline. The form — a predicate
over the raw infrastructure error and a small bounded retry budget — is the
expected shape. Adapters that cannot distinguish transient from permanent at
their error layer must document why and what approximation they use instead.

The retry count and delay are not configurable at the storage port level.
[ADR-0012](./ADR-0012-configure-runtime-policies-through-effect-config.md)
amends this decision so shared retry budget and timing values come from the
runtime policy surface instead of private adapter constants. The retryability
predicate stays adapter-owned.
