# ADR-0009: Configure the queue runtime through injectable services

- Date: 2026-06-10
- Status: Accepted, amended by [ADR-0012](./ADR-0012-configure-runtime-policies-through-effect-config.md) (shared policy configuration)
- Amends: [ADR-0007](./ADR-0007-define-high-level-effect-api.md), [ADR-0008](./ADR-0008-design-minimal-in-memory-queue.md)

## Context

ADR-0007 and ADR-0008 shaped the high-level API before the first runtime was
reviewed against Effect v4 idioms. That review found several constructs that
fight the library instead of using it:

- `QffectIdGenerator` was a service whose shape was an overloaded callable —
  `generate()` returned an Effect while `generate(now)` returned a string —
  with `uniku/ulid` byte helpers copied onto the function object and a
  generic `JobId<Generator>` type derived from the generator's return type.
  Effect v4 services are plain values; dual-arity callables and
  `Object.assign` augmentation have no precedent in the Effect codebase.
- `Qffect.layer` accepted an optional `idGenerator: Layer` **inside its
  options object**, instead of letting layer composition wire the
  dependency.
- `WorkerOptions.pollInterval` existed but the worker never read it; the poll
  loop busy-spun. The interval is worker configuration, not a per-call
  argument.
- `RetryPolicy.schedule` (an Effect `Schedule`) was declared but never
  interpreted, and `RetryPolicy.delay` was ignored: retries were always
  re-enqueued with a zero delay.

## Decision

Cross-cutting configuration moves into injectable Effect services; explicit
options objects keep only what is genuinely per-call (queue selection, worker
concurrency, enqueue delay, idempotency key).

- `QffectIdGenerator` is a `Context.Service` whose shape is
  `MakeJobId = () => Effect.Effect<JobId>`, with `JobId = string`. The
  default layer reads the Effect clock and builds a ULID via `uniku/ulid`.
  `Qffect.layer` wires that default in with `Layer.provideMerge`, and
  `enqueue` tracks the generator in its requirements, so callers can replace
  it globally (`Layer.succeed(QffectIdGenerator, fn)`) or per call site
  (`Effect.provideService`). qffect no longer re-exports ULID byte helpers;
  callers that need them import `uniku/ulid` directly. The generic
  `JobId<Generator>` type is gone — it was never threaded through the
  runtime, so it offered only the appearance of type safety.
- `QffectPollInterval` is a `Context.Reference<Duration.Duration>` (default
  one second). The worker sleeps that long only after a poll that found no
  due jobs, and the sleep runs after the `worker.idle` event has been
  emitted, so finite consumers (such as `Stream.take` under `TestClock`)
  never wait on it.
- `RetryPolicy` is `{ attempts, delay? }`. The `delay` is honored when
  computing a retried job's `runAt`. `Schedule`-based retry stays deferred,
  as ADR-0008 already intended: interpreting a stateful in-process
  `Schedule` for durable, cross-process retries needs persisted backoff
  state and a separate design pass. Declaring the field without
  interpreting it was worse than not having it.
- `Qffect.layer({ jobs, queues })` returns
  `Layer<Qffect | QffectIdGenerator, InvalidDefinitionError, QffectStorage>`.
  Definitions are validated when the layer is built — duplicate names,
  non-positive concurrency or attempts, and jobs referencing unregistered
  queues fail fast with a typed error instead of being silently clamped or
  ignored at runtime. The registry passed at layer construction is the
  source of truth at enqueue time: the job definition argument to `enqueue`
  contributes its name and compile-time input typing, while the registered
  definition provides the codec, queue, and retry policy.
- `EnqueueInputError` carries per-field `issues` produced by validating the
  input with `{ errors: 'all' }` and formatting every schema issue, instead
  of a single pre-rendered message.

## Consequences

Overriding the ID generator or poll interval now uses the same mechanisms as
every other Effect v4 service (`Layer.succeed` / `Effect.provideService`)
instead of a qffect-specific options field, and the overrides compose per
fiber. Tests exercise retry delays and idle polling deterministically under
`TestClock`.

`JobId` is a plain `string` at the public boundary. Storage adapters that
want compact binary columns encode IDs themselves with the generator library
they configured.

`QffectPollInterval` is read from the calling fiber's context, so overrides
must be provided around the _consumer_ of `Qffect` (or merged into the
application layer), not wired into `Qffect.layer` itself. The ID generator's
default ships with `Qffect.layer`; replacing it means providing a
`Layer.succeed(QffectIdGenerator, ...)` to the application (or a call site)
so it wins over the merged default.
