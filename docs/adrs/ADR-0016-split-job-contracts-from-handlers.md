# ADR-0016: Split job contracts from handlers so handlers can require services

- Date: 2026-06-12
- Status: Accepted, amended by [ADR-0020](./ADR-0020-add-durable-batch-handlers.md) (batch handlers bind the same job contracts to grouped execution) and [ADR-0030](./ADR-0030-expose-handler-execution-identity.md) (handler contexts expose an opaque execution identity for external fencing)
- Amends: [ADR-0007](./ADR-0007-define-high-level-effect-api.md), [ADR-0008](./ADR-0008-design-minimal-in-memory-queue.md)

## Context

ADR-0007 fused two roles into one `JobDefinition`: the durable _contract_
(name, queue, input codec, retry policy) that enqueueing needs, and the
_handler_ (`run`) that only workers need. The fused shape forces
`run: (args: JobRunArgs<Input>) => Effect.Effect<void, Error>` — requirements
pinned to `never` — because the runtime registry erases job types and
`decodeAndRunJob` executes `run` with nothing to satisfy an environment. The
type even documents the workaround it imposes: "close over dependencies (or
wire them through layers that build the job definition) instead."

That workaround has now produced real damage in the examples package. The PDF
download job cannot take Effect's `HttpClient` from the environment, so it is
built by a `makePdfDownloadJob(httpClient: Layer.Layer<HttpClient.HttpClient>)`
factory, and its `run` pipes through `Effect.provide(httpClient)`. Three costs
follow:

1. Dependency injection happens _before_ the definition exists. Every caller —
   demo, hermetic test, live test — must know the factory and wire its own
   transport, instead of overriding a service on the app layer the way every
   other Effect dependency in this codebase is overridden.
2. `Effect.provide(layer)` inside `run` rebuilds the layer on every job
   execution. Cheap for a fetch wrapper; wrong for anything with a connection
   pool, an auth handshake, or a scoped finalizer.
3. The pattern does not compose. Two jobs sharing a service each rebuild it;
   a job whose dependency itself has dependencies pushes the whole graph into
   the factory's parameter.

The structural blocker is that `Qffect` is a single monomorphic
`Context.Service` tag. The union of all registered handlers' requirements is
only known at the application's `Qffect.layer({ jobs, queues })` call site, and
a fixed service type has no slot for a per-application type parameter. As long
as `run` lives on the definition registered at layer construction, its
requirements have nowhere to surface.

The fusion also mismodels the domain. Durable queues are producer/consumer
systems: an enqueue-only process needs the contract — name, queue, input codec
— and nothing else, while only worker processes need handler code and handler
dependencies. Today an enqueue-only deployment must link every handler and,
under any design that surfaces handler requirements on `Qffect.layer`, would
also have to _provide_ every handler dependency it never uses.

### Prior art surveyed

Two established shapes were examined as background; both separate producing
from consuming, and both pay for it in places this design must not.

The first is a class-per-job API: a job subclasses an abstract class, the
handler is an `execute` method, and dependencies arrive by constructor
injection through a single process-wide factory hook. Four properties follow.
Injection is all-or-nothing — one factory constructs every job class, so one
faulty wiring affects all jobs and a broken construction surfaces only when
the worker first pops that job, not at startup. Construction is two-phase —
the instance is hydrated with payload and context after the constructor runs,
so dependency wiring and job state initialize at different times under
different rules. The typed enqueue path is a static method on the handler
class itself, so a type-safe producer links the handler (and the types of its
dependencies) anyway; only an untyped name-string path avoids it. And a
worker that pops a job with no registered class fails that job at pop time —
per record, at runtime, after claiming it.

The second is a processor-per-queue API: the producer addresses a queue by
name string with no shared code, and the worker attaches one processor
function per queue that dispatches on the job's name internally. The
decoupling is maximal but unchecked: the payload type parameters on producer
and worker are assertions kept in sync by hand, nothing validates that the
processor's internal dispatch covers every job name on the queue, and a name
the dispatch misses falls through — typically completing the job without
having done anything. Dependencies are closures around the processor, which
the library's own out-of-process execution mode severs entirely.

The split adopted here keeps what both get right — producers free of handler
code — while replacing their weak points with checked equivalents:
per-handler dependency requirements verified by the compiler instead of a
process-wide factory or closures, an enqueue path that is simultaneously
typed and handler-free because the contract is data, and handler coverage
proven per worker at startup instead of discovered per job at runtime.

## Decision

Split the fused definition into a contract and a handler, and accept handlers
at the worker entrypoints, where a generic method can carry their requirements
out through the event stream's type.

### Contract

`defineJob` keeps its name, loses `run`, and loses the `Error` type parameter
(errors are a property of handling, not of the contract). Retry policy stays on
the contract: attempts and delays are durable scheduling data that the runtime
must know when recording a failure, independent of which process handles the
job.

```ts
export interface JobDefinition<Name extends string = string, Input = unknown> {
  readonly name: Name
  readonly queue: QueueDefinition
  readonly input: Schema.Codec<Input, unknown, never, never>
  readonly retry?: RetryPolicy
}

export declare const defineJob: <const Name extends string, Input>(
  definition: JobDefinition<Name, Input>,
) => JobDefinition<Name, Input>
```

`qffect.enqueue(SendEmail, input, options)` keeps its shape and is typed
against the contract alone. `Qffect.layer({ jobs, queues })` keeps its
signature and its requirements (`QffectStorage` only); it still validates name
uniqueness and queue membership at construction.

### Handler

A handler binds a contract to a `run` whose error _and_ requirements are
inferred. `JobRunArgs` and `JobContext` are unchanged.

```ts
export interface JobHandler<Name extends string = string, Input = unknown, Error = never, Requirements = never> {
  readonly job: JobDefinition<Name, Input>
  readonly run: (args: JobRunArgs<Input>) => Effect.Effect<void, Error, Requirements>
}

export declare const defineHandler: <const Name extends string, Input, Error = never, Requirements = never>(
  job: JobDefinition<Name, Input>,
  run: (args: JobRunArgs<Input>) => Effect.Effect<void, Error, Requirements>,
) => JobHandler<Name, Input, Error, Requirements>
```

### Worker entrypoints

`processJobs` and `runWorker` take the handler list. Methods on a monomorphic
service can be generic where the service tag cannot, so the requirements union
flows out as the stream's `R`:

```ts
/**
 * Type-erased handler, mirroring `AnyJobDefinition`: `Input` cannot be erased
 * through `JobHandler`'s own parameters because it sits in covariant (codec)
 * and contravariant (`run` argument) positions at once, so the erased shape is
 * a separate interface, exactly as ADR-0007's runtime registry already does
 * for definitions.
 */
export interface AnyJobHandler {
  readonly job: AnyJobDefinition
  readonly run: (args: JobRunArgs<never>) => Effect.Effect<void, unknown, unknown>
}

export declare namespace JobHandler {
  export type Requirements<H extends AnyJobHandler> = H extends {
    readonly run: (args: never) => Effect.Effect<void, unknown, infer R>
  }
    ? R
    : never
}

export interface QffectService {
  readonly processJobs: <const Handlers extends ReadonlyArray<AnyJobHandler>>(
    options: WorkerOptions & { readonly handlers: Handlers },
  ) => Stream.Stream<WorkerEvent, QffectWorkerError, JobHandler.Requirements<Handlers[number]>>
  readonly runWorker: <const Handlers extends ReadonlyArray<AnyJobHandler>>(
    options: WorkerOptions & { readonly handlers: Handlers },
  ) => Effect.Effect<void, QffectWorkerError, JobHandler.Requirements<Handlers[number]>>
}
```

No context is captured anywhere: the handler's effect simply runs in the fiber
that consumes the worker stream, and Effect's environment threading does the
rest. This preserves the call-time service resolution that ADR-0009 and
ADR-0012 rely on — the same reason `Qffect.layer` _merges_ the policy layer
instead of providing it — and it means `Context.Reference` overrides applied
around a worker keep their precedence inside handlers.

Inside the runtime, the type-erased boundary moves from `AnyJobDefinition.run`
to an erased handler map; the existing `input as never` re-crossing cast stays
the single sanctioned cast at that boundary.

### Validation moves to the worker

Layer-time validation can no longer prove a runnable system, because handlers
are not known at layer construction. The worker entrypoints validate, before
the first poll, that:

- every handler's `job` is a registered contract (same instance by name, with
  a matching queue), and
- every job registered on a selected queue has exactly one handler in the
  provided list.

The second rule is load-bearing, not cosmetic: claiming is queue-scoped, so a
worker polling a queue will claim _any_ due job on it. A claimed job without a
handler could only be dropped, failed spuriously, or released in a loop — all
worse than refusing to start. Coverage failure is a typed
`InvalidDefinitionError` (or a dedicated `MissingHandlerError`) on the stream
before any claim is made. If `WorkerOptions.queues` is omitted, the selected
queues default to the distinct queues of the provided handlers' jobs.

Startup validation deliberately covers only what the worker can know at
startup. Two distinct mismatches exist and get two distinct mechanisms:

- _Misconfiguration_ — a contract registered in this runtime's `Qffect.layer`
  has no handler in the worker's list. Knowable before the first poll;
  refusing to start is strictly better than any per-record reaction, because
  the operator learns immediately and no claim is wasted.
- _Deployment skew_ — shared storage holds a record whose `jobName` this
  runtime's registry does not contain at all (a newer producer enqueued it
  during a rolling deploy). Not knowable at startup; only discoverable per
  claimed record. The runtime already handles this correctly today:
  `runClaimedJob` releases the claim back to `queued` with a poll-interval
  delay and emits `job.lost` with reason `unknown-job`, instead of failing
  data this worker is not authoritative enough to interpret. That path is
  unchanged by this ADR and composes with the new rule: a skewed worker
  passes startup validation (its own registry is fully covered) and releases
  the newer jobs for a wider worker to claim.

### What this enables

The examples package deletes `makePdfDownloadJob`. The job is a plain
contract; the handler's `run` takes `HttpClient` from the environment; the
demo provides `NodeHttpClient.layerUndici` and the hermetic test provides its
in-process fixture client — both as ordinary layers on the effect that runs
the worker, with one definition shared by all of them.

## Alternatives considered

**Requirements on `JobDefinition`, surfaced through `Qffect.layer`.** Add `R`
to the fused definition, make `QffectOptions` generic over the jobs tuple, emit
`Layer<Qffect, E, QffectStorage | JobRequirements>`, capture the environment
once in `Qffect.make` via `Effect.context<JobRequirements>()`, and run jobs
with `Effect.provideContext`. This is a smaller change and has ecosystem
precedent (Effect's HTTP API builder threads handler requirements into its
layers this way). Rejected for two reasons. It taxes producers: an
enqueue-only process must provide every handler dependency to construct the
layer at all. And layer-time context capture freezes service resolution at
construction — the exact failure mode the policy-layer merge comment in
`Qffect.layer` exists to avoid — so fiber-level overrides around a worker
would silently not reach handlers.

**Per-handler `dependencies` layer.** Let `defineJob` accept
`dependencies: Layer<R>` and have the runtime build it once per job in the
runtime scope, mirroring `Effect.Service`'s `dependencies` option. This fixes
the per-run rebuild but not the structure: injection still happens at
definition time, so tests still need a factory to swap a fixture in, and the
dependency graph still funnels through definition-site parameters instead of
the environment. Rejected as a symptom-layer fix.

**Status quo (factory closures).** Documented by the current `run` doc
comment. Rejected: it is the workaround whose costs motivated this ADR.

## Consequences

- Breaking public API change, acceptable pre-1.0 under ADR-0002's posture of
  deliberate breaking bumps: `defineJob` loses `run`; `defineHandler` is new;
  `processJobs`/`runWorker` gain a required `handlers` option; the
  `JobDefinition` `Error` type parameter moves to `JobHandler`. A changeset
  and migration notes must accompany the implementation.
- `Qffect.layer` validation now proves contract consistency, not
  runnability; worker startup validation is a new failure point that needs its
  own tests (missing handler, handler for an unregistered job, handler whose
  job names a different queue).
- Expected-failure classification is untouched: retries are still gated on
  the handler's typed error channel versus defects and interruptions
  (`recordFailure` semantics from ADR-0011 carry over with `Error` now living
  on the handler).
- Enqueue-only processes stop linking handler code and never see handler
  dependencies; worker processes see every handler dependency in the type of
  the stream they run, where the application provides them as ordinary layers.
- The worker event stream's `R` is no longer `never`, so call sites that
  stored it in `R`-invariant positions will need their annotations widened —
  mechanical, surfaced by the compiler.
- The examples factory pattern (`makePdfDownloadJob`) is retired, and the
  fixture-vs-live HTTP wiring becomes layer substitution on the worker effect.

## Links

- [ADR-0007: Define the high-level Effect API](./ADR-0007-define-high-level-effect-api.md)
- [ADR-0009: Configure the queue runtime through injectable services](./ADR-0009-configure-runtime-via-context-references.md)
- [ADR-0011: Storage adapter error classification and retry discipline](./ADR-0011-storage-adapter-error-classification-and-retry.md)
- [ADR-0012: Configure runtime policies through Effect Config](./ADR-0012-configure-runtime-policies-through-effect-config.md)
