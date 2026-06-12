# ADR-0016: Split job contracts from handlers so handlers can require services

- Date: 2026-06-12
- Status: Proposed
- Amends: [ADR-0007](./ADR-0007-define-high-level-effect-api.md)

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
