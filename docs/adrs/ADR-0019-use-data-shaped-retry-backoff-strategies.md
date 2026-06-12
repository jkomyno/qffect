# ADR-0019: Use data-shaped retry backoff strategies

- Date: 2026-06-12
- Status: Accepted
- Amends: [ADR-0007](./ADR-0007-define-high-level-effect-api.md), [ADR-0008](./ADR-0008-design-minimal-in-memory-queue.md), [ADR-0010](./ADR-0010-productionize-storage-with-postgresql.md), [ADR-0012](./ADR-0012-configure-runtime-policies-through-effect-config.md)
- Extends: [ADR-0013](./ADR-0013-schema-migration-ownership-and-validation.md)

## Context

qffect currently models user job retry as `{ attempts, delay? }`: the runtime
counts attempts and applies one fixed delay before the next attempt becomes
due. That was enough for the first in-memory runtime, but it is now the most
visible retry gap in `COMPARISON.md`: both comparison libraries support retry
backoff, while qffect only supports attempts plus fixed delay.

The limitation also conflicts with qffect's own pitch. The README motivates
qffect with RAG ingestion jobs that must retry flaky upstreams, but a fixed
delay causes every worker that sees the same upstream outage to retry in lock
step. At the infrastructure layer qffect already treats that as wrong:
`QffectStorageTransientRetryPolicy` uses a bounded jittered exponential
backoff for transient storage failures, while user jobs calling HTTP APIs,
embedding providers, or document stores cannot express the same discipline.

The root cause is the public retry contract, not one code path. `RetryPolicy`
has no place to describe a strategy, cap, multiplier, or jitter. Because
qffect is still pre-1.0, this is the right time to make the contract express
the queue behavior qffect intends to provide instead of preserving a shape
known to be too small.

There is one design trap: Effect already has `Schedule`, and `Effect.retry`
can run arbitrary schedules. ADR-0008 deliberately deferred full `Schedule`
interpretation for durable job retries. Accepting `Schedule` directly in job
definitions would reopen that deferral and make retry behavior code-shaped:
the schedule can close over functions, services, random state, or Effect
implementation details that a storage adapter cannot persist, inspect, render,
or migrate.

qffect needs richer retry timing without turning durable queue policy into an
opaque program.

## Decision

Replace the user job retry timing contract with a closed, serializable set of
data-shaped backoff strategies. The public shape should be equivalent to:

```ts
type RetryPolicy = {
  readonly attempts: number
  readonly backoff?: RetryBackoff
}

type RetryBackoff =
  | {
      readonly strategy: 'fixed'
      readonly delay: Duration.Input
      readonly jitter?: boolean
    }
  | {
      readonly strategy: 'exponential'
      readonly baseDelay: Duration.Input
      readonly factor?: number
      readonly maxDelay?: Duration.Input
      readonly jitter?: boolean
    }
```

The exact TypeScript spelling may change during implementation, but the
contract must preserve these properties:

- the strategy is a tagged data value, not an arbitrary function or
  `Schedule`;
- `attempts` still counts every run, including the first run;
- fixed backoff waits the same duration before each retry;
- exponential backoff computes the delay from the attempt that just failed,
  using `baseDelay * factor ** (attempt - 1)`, capped by `maxDelay` when
  present;
- `factor` defaults to `2`, and `jitter` defaults to `false`;
- `jitter: true` applies qffect-owned bounded proportional jitter to the
  computed delay before `nextRunAt` is persisted;
- absent backoff means retry immediately, preserving the old "no delay"
  default;
- fixed delays must be finite and non-negative, exponential base delays must
  be finite and positive, and all numeric parameters must be validated when
  definitions or runtime policy layers are built.

Do not accept arbitrary Effect `Schedule` values in `defineQueue`,
`defineJob`, runtime policy configuration, storage records, or enqueue
options. qffect may use Effect `Schedule` internally where it is useful, but
the durable job retry boundary remains qffect-owned data.

Resolve retry policy in the same precedence order ADR-0012 established:

1. job retry policy;
2. queue retry policy;
3. global default job retry policy from the runtime policy layer;
4. built-in default of one attempt with immediate retry timing.

When a job is enqueued, the runtime stores a resolved retry policy snapshot
with the job record. The snapshot is qffect-owned, Schema-validated,
JSON-serializable data. It must not persist raw Effect `Duration` internals or
any Effect `Schedule` value. The current `maxAttempts` value may remain
denormalized for query and transition convenience, but workers compute future
retry due times from the persisted snapshot, not from whatever job or queue
definition happens to be linked when the later attempt fails.

Snapshotting moves the moment of policy resolution, deliberately. The whole
precedence chain — including step 3's global default from the runtime policy
layer — is consumed at enqueue time, in the producing process's environment;
workers only interpret the persisted snapshot. In a split producer/worker
deployment, `QFFECT_DEFAULT_JOB_RETRY_*` configuration therefore belongs on
the producers, and changing it affects jobs enqueued afterwards, never the
retries of records already stored. This also repairs an incoherence the old
contract had: `maxAttempts` was already pinned at enqueue while the delay was
re-resolved at failure time from whatever definitions the worker linked, so a
deploy could change a job's retry timing mid-flight but not its attempt
budget. After this ADR, both halves of the policy are decided once, together.

The runtime computes the concrete `nextRunAt` with Effect's clock and random
services when settling a failed expected attempt. Once computed, the timestamp
is written through the storage port and emitted on `job.retrying`, so the
actual jittered retry time is durable and inspectable. Storage adapters do not
run retry math themselves; they persist qffect-owned records and enforce claim
and settlement invariants.

Retry classification is unchanged:

- expected failures retry when attempts remain;
- expected failures marked with `PermanentFailureTypeId` fail terminally;
- defects fail immediately;
- interruptions release the claim without consuming an attempt.

The PostgreSQL adapter must add a versioned migration for the retry policy
snapshot and validate it through the ADR-0013 migration ledger. Version
numbers follow ledger order at ship time:
[ADR-0018](./ADR-0018-bound-terminal-record-retention.md) claims version 2
for retention, so this ADR is expected to ship after it as version 3 — if the
order flips, ADR-0018's version-2 wording must be amended rather than left
contradicted. The migration
must not silently invent missing historical policy data for non-terminal rows.
Because older records only persisted `max_attempts` and the current due time,
the implementation must either require non-terminal rows to be drained before
the migration, or mark and handle legacy rows with an explicit compatibility
path that preserves the old fixed-delay behavior as far as the old data allows.

The global runtime policy surface from ADR-0012 must grow to express the same
closed backoff variants for the default job retry policy. Environment
configuration may use multiple `QFFECT_DEFAULT_JOB_RETRY_*` fields or a
single Schema-decoded value, but it must resolve to the same data shape as job
and queue definitions and must not introduce a Schedule-shaped escape hatch.
So that the whole family shares the `QFFECT_DEFAULT_JOB_RETRY_` prefix,
ADR-0012's `defaultJobAttempts` policy key and its
`QFFECT_DEFAULT_JOB_ATTEMPTS` variable are renamed to
`defaultJobRetryAttempts` and `QFFECT_DEFAULT_JOB_RETRY_ATTEMPTS`; this rename
lands ahead of the rest of this ADR.

## Alternatives considered

**Expose arbitrary Effect `Schedule`.** Rejected. It is expressive, but it is
not a durable queue contract. Schedules can contain behavior the adapter
cannot serialize, compare, render, or safely resume after a deploy. Accepting
them would also make the persisted job record depend on Effect implementation
details, which conflicts with qffect's explicit Schema-backed boundaries.

**Keep `{ attempts, delay? }` and add only `jitter`.** Rejected. Jitter without
growth avoids synchronized retries, but it still hammers flaky upstreams at a
constant rate during longer outages. It also leaves qffect visibly behind the
retry behavior users expect from a durable queue.

**Let handlers call `Effect.retry` themselves.** Rejected as the queue-level
answer. Application code may still retry small internal operations, but a
handler-local retry is invisible to qffect storage, worker events, attempt
counts, `TestClock`-driven queue tests, and operator inspection. The queue
must own the retry schedule for attempts it records.

**Store only the next due timestamp.** Rejected. The timestamp is necessary,
but not sufficient. Without the resolved policy snapshot, a later failure can
change behavior when code is redeployed with different definitions, and an
operator cannot inspect why the next retry was scheduled the way it was.

## Consequences

qffect's public retry contract becomes broader and breaking. This is
intentional before a stable release: the existing shape cannot represent a
correct durable backoff policy.

Job retry timing becomes consistent with the storage adapter retry discipline:
bounded attempts, exponential growth where configured, and jitter for
contention or upstream outages. The two policies remain separate because they
operate at different layers: storage retry protects qffect infrastructure
operations, while job retry records application work attempts.

Durable storage records grow. The memory adapter must store the same resolved
policy snapshot as PostgreSQL, and the PostgreSQL adapter needs a new
checksummed migration, exported SQL artifact, validation coverage, and tests.

Definition validation grows from checking `attempts` and one delay to checking
strategy-specific invariants: finite durations, non-negative delays,
positive exponential base delays, positive multipliers where applicable, caps
that are not below the base delay, and jitter fields that decode to a known
qffect variant.

Worker retry tests must cover deterministic fixed and exponential delays with
`TestClock`, and jittered policies with controlled Effect randomness. Tests
must assert the persisted `nextRunAt` and emitted `job.retrying` value rather
than sleeping.

`COMPARISON.md`, README examples, and package docs must update together when
this ships: the retry-backoff row should move out of warning state only after
both memory and PostgreSQL adapters persist and interpret the resolved policy
snapshot. Because `jitter` defaults to `false` while the motivating scenario —
many workers retrying the same flaky upstream — is exactly where jitter
matters, the README's exponential backoff examples should show
`jitter: true`, mirroring the storage retry policy's own jittered default.

## Links

- [ADR-0007: Define the high-level Effect API](./ADR-0007-define-high-level-effect-api.md)
- [ADR-0008: Design the minimal in-memory queue](./ADR-0008-design-minimal-in-memory-queue.md)
- [ADR-0011: Storage adapter error classification and retry discipline](./ADR-0011-storage-adapter-error-classification-and-retry.md)
- [ADR-0012: Configure runtime policies through Effect Config](./ADR-0012-configure-runtime-policies-through-effect-config.md)
- [`COMPARISON.md`](../../COMPARISON.md), row "Retry backoff"
