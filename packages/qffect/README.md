# qffect

[![CI](https://github.com/jkomyno/qffect/actions/workflows/ci.yaml/badge.svg?branch=main)](https://github.com/jkomyno/qffect/actions/workflows/ci.yaml)
[![npm version](https://img.shields.io/npm/v/qffect)](https://www.npmjs.com/package/qffect)
[![license](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/jkomyno/qffect/blob/main/LICENSE)

> Effect-first durable queue for TypeScript. Jobs and queues are data, payloads cross a `Schema` boundary, workers are `Stream`s of typed events, and storage hides behind a port you can swap without touching a job definition.

> [!IMPORTANT]
> qffect is currently based on Effect v4 and Drizzle ORM v1. Neither is stable yet: Effect v4 ships as a beta, Drizzle v1 as release candidates. Since both dependencies can still break between releases, you should install them through the commands in [Install](#install) rather than the registry's `latest` tags, and expect qffect to bump its version floors in lockstep with upstream. The current floors are `effect@4.0.0-beta.83` and `drizzle-orm@1.0.0-rc.4`; anything newer within the same major is accepted. qffect will not reach 1.0 before Effect v4 and Drizzle v1 do.

## Why qffect

- [Retries](#retries) are decided at enqueue, not at failure time: the job, queue, and global precedence chain resolves into a Schema-validated, JSON-serializable policy snapshot persisted with the record, and backoff is a closed set of tagged data shapes (never functions), so redeploying with different definitions never changes stored jobs' retry behavior, and any record's policy can be inspected after the fact.
- Failure taxonomy survives execution: expected typed errors retry, defects never do, interruptions release the claim without consuming an attempt, and [permanent failures](#permanent-failures) settle immediately, so a bug is never retried into a repeated side effect and a business rejection is never misrecorded as a crash.
- [Storage adapters](#storage-adapters) fence ownership: settlements are token-fenced and handler starts are lease-gated, so a stale worker cannot settle a record another worker owns, and the duplicate-execution window is bounded by the lease.
- [Worker events](#worker-events) carry backpressure to storage: a consumer that stops pulling worker events stops the worker from claiming within one bounded buffer, so worker memory is sized by concurrency, not backlog.
- Both [storage adapters](#storage-adapters) pass one shared behavior suite: one contract set covers claim order, enqueue idempotency, batch-enqueue semantics, pause, release, lease recovery, terminal retention, progress, and token-fenced settlement, so what tests observe on memory transfers to PostgreSQL.
- [Worker storage failures](#worker-storage-failures) state the operational contract: heartbeat storage failure is worker-fatal by design with a supervision recipe, and lease correctness assumes bounded clock skew.

## Features

- Jobs and queues are plain data: `defineQueue` and `defineJob` declare names, concurrency, retry policies, and a `Schema` codec for the payload. Inputs are validated on enqueue, persisted in encoded form, and decoded again before each run.
- Contracts and handlers are split: `defineJob` declares the durable contract that enqueueing needs, `defineHandler` binds the code that workers run. Enqueue-only processes never link handler code, and a handler's required services surface in the worker stream's type, where the application provides them as ordinary layers.
- Batch handlers: `defineBatchHandler` binds the same job contract to a `run` that receives a whole group of claimed records, for [side effects that are naturally batch-shaped](#batch-handlers) — one embedding request, one bulk insert. Durability stays per record: each job keeps its own lease, retry policy, attempt counter, idempotency key, and events.
- Failures keep their types. A job's typed error channel drives retries; a defect fails the job immediately; an interruption releases the claim without consuming an attempt; an expected error marked as a [permanent failure](#permanent-failures) opts out of its remaining retries.
- [Execution timeouts](#execution-timeouts): a handler that exceeds its declared `timeout` is interrupted and the attempt fails with a typed `JobTimeoutError` that retries under the record's snapshot, bounding how long one run holds its slot. Declared on the handler, never persisted, no default.
- Handler contexts expose an opaque execution id for the current claimed run, so application code can fence external writes without reaching into qffect's storage lease fields.
- Workers are `Stream`s of lifecycle events, and storage-backed queue snapshots expose cross-worker queue progress without having to consume worker events.
- Storage sits behind a port: process-local memory for tests and demos, PostgreSQL with leases, heartbeats, `FOR UPDATE SKIP LOCKED` claims, and versioned migrations for durability.
- Idempotent enqueue: a key scoped per job name dedupes work while the original record is retained, and re-enqueueing reports the existing job instead of creating a twin.
- [Batch enqueue](#batch-enqueue): `enqueueAll` writes a whole batch for one contract in one atomic transaction, behaving exactly as enqueueing the entries one at a time — same validation, same per-name dedup — with one positional result per entry.
- [Job priorities](#priorities): a signed integer per record where smaller claims earlier (default `0`), declared on the contract or overridden per enqueue, resolved and persisted at enqueue time; a starvation threshold (default five minutes) bounds how long priority can hold a record back.
- Bounded terminal retention: completed and failed records are pruned by age and by a count backstop on a worker maintenance cadence, so the queue table does not grow forever. Defaults are production-safe; disabling retention is an explicit operator choice.
- Runtime policies (poll interval, lease duration, heartbeat cadence, retry budgets, retention bounds) resolve through Effect Config from `QFFECT_*` environment variables, overridable with plain layers.
- A worker's memory is bounded by its concurrency, not by the backlog: claims are sized to the worker's free slots, so it never holds more than `concurrency` records — and one decoded payload per running job — at a time. With a durable adapter, the backlog lives in storage.
- ESM-only, three entrypoints, and a core whose only runtime dependency is `uniku`. `effect` is a peer, so your application owns the one copy of Effect.

## Install

```sh
# pnpm
pnpm add qffect effect@beta

# bun
bun add qffect
```

`effect` is a required peer dependency: your application owns the single copy of Effect, and qffect builds on top of it. The Effect v4 beta lives on the `beta` dist-tag, and a bare `pnpm add effect` would hand you Effect v3. The two commands differ for a reason. bun auto-installs the peer and hoists it where your code can import it, so `bun add qffect` alone is enough. pnpm also auto-installs the peer, but keeps it private to qffect; your own `import { Effect } from 'effect'` resolves only if `effect` sits in your dependencies, hence the explicit `effect@beta`.

The PostgreSQL adapter lives behind optional peer dependencies, which no package manager auto-installs. Add them only if you use `qffect/postgres`:

```sh
pnpm add @effect/sql-pg@beta drizzle-orm@1.0.0-rc.4
```

The version selectors matter here too. `latest` points at `@effect/sql-pg`'s Effect v3 line and at Drizzle releases that predate the `drizzle-orm/effect-postgres` entrypoint the adapter is built on; `beta` tracks the Effect SQL line qffect supports, and the Drizzle install pins the current floor explicitly. These two packages are everything `qffect/postgres` needs: the `pg` driver comes with `@effect/sql-pg` as a regular dependency, so nothing else has to be installed. Importing `qffect/postgres` without them fails at module resolution, not at runtime; `qffect` and `qffect/memory` never load them.

qffect's `peerDependencies` are the authoritative compatibility contract: each range floors at the version qffect is built against and accepts anything newer within the same major. If a dist-tag above ever resolves to a version outside that window, your package manager will tell you, naming the range it expected.

## Quick start

Define queues and job contracts as data, bind handlers to the contracts, then wire a layer:

```ts
import { Effect, Layer, Schema } from 'effect'
import { Qffect, defineHandler, defineJob, defineQueue } from 'qffect'
import { QffectStorageMemory } from 'qffect/memory'

const EmailQueue = defineQueue({
  name: 'email',
  concurrency: 5,
  retry: {
    attempts: 5,
    // Jittered exponential backoff: parallel workers hitting the same flaky
    // upstream fan out instead of retrying in lock step.
    backoff: { strategy: 'exponential', baseDelay: '10 seconds', maxDelay: '5 minutes', jitter: true },
  },
})

// The durable contract: everything enqueueing needs, with no handler code.
const SendEmail = defineJob({
  name: 'email.send',
  queue: EmailQueue,
  input: Schema.Struct({ to: Schema.String }),
})

// The worker-side handler. Its typed error channel drives retries, and any
// services it requires surface in the worker stream's type.
const SendEmailHandler = defineHandler(SendEmail, ({ input, ctx }) =>
  Effect.log(`sending to ${input.to} (attempt ${ctx.attempt})`),
)

const AppLayer = Qffect.layer({
  jobs: [SendEmail],
  queues: [EmailQueue],
}).pipe(Layer.provide(QffectStorageMemory))
```

Enqueue and process through the `Qffect` service:

```ts
const program = Effect.gen(function* () {
  const qffect = yield* Qffect

  yield* qffect.enqueue(
    SendEmail,
    { to: 'user@example.com' },
    {
      delay: '5 minutes',
      idempotency: { key: 'welcome:user_123' },
    },
  )

  // Long-running managed worker.
  yield* qffect.runWorker({ handlers: [SendEmailHandler], concurrency: 2 })
})

Effect.runPromise(program.pipe(Effect.provide(AppLayer)))
```

Swapping `QffectStorageMemory` for the PostgreSQL adapter changes nothing else: job contracts, handlers, enqueue call sites, and workers stay as they are.

### Handlers take dependencies from the environment

A handler's `run` is an ordinary Effect: it can require services, and the requirements union of all handlers flows out through `processJobs`/`runWorker` as the worker effect's environment. Provide them as layers around the worker — tests substitute fixtures the same way, with no factories threaded through job definitions:

```ts
import { Context, Effect } from 'effect'
import { defineHandler } from 'qffect'

class Mailer extends Context.Service<Mailer, { readonly send: (to: string) => Effect.Effect<void> }>()('app/Mailer') {}

const SendEmailHandler = defineHandler(SendEmail, ({ input }) =>
  Effect.gen(function* () {
    const mailer = yield* Mailer
    yield* mailer.send(input.to)
  }),
)

// runWorker now requires `Mailer`; the application provides it as a layer:
// program.pipe(Effect.provide(MailerLive))
```

Services resolve from the consuming fiber at call time, so `Context.Reference` overrides applied around a worker keep their precedence inside handlers.

### Execution identity for external fences

Every handler context includes `ctx.executionId`, an opaque identifier for this
claimed execution of the job record. It is stable for one handler call and
changes when the same record is claimed again under a fresh lease, such as after
a retry or expired-lease recovery. Use it with `ctx.jobId` when an external
store needs a fencing value for writes started by a qffect handler.

```ts
const IndexDocumentHandler = defineHandler(IndexDocument, ({ input, ctx }) =>
  SearchIndex.upsert(input.documentId, {
    content: input.content,
    qffectJobId: ctx.jobId,
    qffectExecutionId: ctx.executionId,
  }),
)
```

Do not parse the string or depend on its format. qffect enforces the same
ownership rule for its own storage transitions; external systems must still
store and compare whatever fencing value their own consistency model requires.

### Batch handlers

Some side effects are naturally batch-shaped: an embedding provider that accepts many inputs per request, a bulk database insert, a notification API with a batch endpoint. Encoding such a batch as one job payload would collapse many logical jobs into one retry, one idempotency key, and one failure record — one bad item poisons the group. Instead, enqueue individual jobs and batch in the worker with `defineBatchHandler`:

```ts
import { Effect, Result, Schema } from 'effect'
import { defineBatchHandler, defineJob, defineQueue } from 'qffect'

const EmbeddingQueue = defineQueue({ name: 'embeddings', concurrency: 20 })

// Each chunk is one durable job with its own retry budget, idempotency key,
// and failure record. Producers enqueue chunks one at a time.
const EmbedChunk = defineJob({
  name: 'embeddings.chunk',
  queue: EmbeddingQueue,
  input: Schema.Struct({ documentId: Schema.String, text: Schema.String }),
})

// The worker groups up to 16 claimed chunks into one provider request and
// reports an outcome per chunk, so each record settles independently.
const EmbedChunkHandler = defineBatchHandler(EmbedChunk, { maxSize: 16 }, ({ items }) =>
  Effect.gen(function* () {
    const provider = yield* EmbeddingProvider
    const outcomes = yield* provider.embed(items.map((item) => item.input.text))
    return items.map((item, index) => ({
      jobId: item.ctx.jobId,
      result: outcomes[index]?.ok
        ? Result.void
        : Result.fail(new EmbeddingFailed({ documentId: item.input.documentId })),
    }))
  }),
)
```

The contract:

- A batch handler binds one job contract, exactly like `defineHandler`; a worker registers either an individual or a batch handler per job, never both. A batch never mixes job names, so `items` all decoded through the one codec of that job.
- `maxSize` caps how many records one call receives. Batching is size-triggered per claim: whatever one claim returns is chunked into calls of at most `maxSize`, and a final smaller group runs immediately — the worker never holds leases or idles free slots waiting for a fuller batch. Under load, claims (and therefore calls) fatten on their own, because a busy worker refills many freed slots with one claim.
- `run` returns one `Result` per item, naming each record by its `jobId`. A `Result` success completes the record; a `Result` failure settles it like an individual job error — retried on its own attempt counter, terminal when marked as a [permanent failure](#permanent-failures) or out of attempts.
- If the handler effect fails with an expected error, every record in the call receives that failure (and still settles independently). If it defects, every record fails terminally. A malformed return — a missing, duplicate, or unknown `jobId`, or a non-`Result` entry — is treated as a defect for the whole call.
- Concurrency is counted in records, not handler calls: a batch of 20 jobs consumes 20 queue slots and 20 worker slots. `maxSize` is an execution shape, not a way around durable capacity.
- Heartbeats cover every record in a running call. If any of them reports a stale claim, the whole call is treated as lost: the handler is interrupted, still-owned records are released, and every record surfaces as `job.lost` — a worker that lost part of a batch must not keep applying side effects for the rest.

Batch handlers emit the same per-record lifecycle events as individual handlers, and storage-backed snapshots expose their records through the same queue/job groups as individual handlers.

### Producers and workers

Enqueueing is typed against the contract alone, so an enqueue-only process registers contracts in `Qffect.layer` and never links handler code or handler dependencies. Worker processes pass their handlers to `processJobs`/`runWorker`, which validate before the first poll that every handler binds a registered contract and that every job on a polled queue has exactly one handler — claiming is queue-scoped, so a worker that could claim a job it cannot run refuses to start instead. When `queues` is omitted, the worker polls the distinct queues of its handlers' jobs.

## Entrypoints

| Entrypoint        | Exports                                                                                                                                                                                           |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `qffect`          | `Qffect`, `defineJob`, `defineHandler`, `defineBatchHandler`, `defineQueue`, the `QffectStorage` port, `QffectIdGenerator`, `QffectRuntimePolicies`, the policy references, errors, and types     |
| `qffect/memory`   | `QffectStorageMemory`, a `Layer<QffectStorage>` backed by process-local memory                                                                                                                    |
| `qffect/postgres` | `QffectStoragePostgres`, a PostgreSQL adapter backed by `@effect/sql-pg` and Drizzle ORM, with its migration program, schema validation, SQL artifacts, and qffect-owned admin inspection effects |

## Worker events

`processJobs` returns the worker as a `Stream` of lifecycle events; `runWorker` drains that same stream until interrupted. Every job the worker runs surfaces as `job.claimed`, then `job.started`, then exactly one settlement event. `job.claimed` and `job.started` are emitted before the handler runs, so long-running jobs are visible while they are still active:

| Event           | Meaning                                                                                                                                                                    |
| --------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `job.completed` | The run succeeded.                                                                                                                                                         |
| `job.retrying`  | The run failed with attempts left; `nextRunAt` says when it becomes due again.                                                                                             |
| `job.failed`    | Terminal failure, carrying a serializable `JobFailure` (`expected` \| `defect` \| `interrupted`).                                                                          |
| `job.lost`      | This worker no longer owns the claim: `stale-claim` (the claim went stale mid-run — or its batch did, see [batch handlers](#batch-handlers)) or `unknown-job` (see below). |
| `worker.idle`   | The whole worker is idle: every slot is free and a claim found nothing on the selected queues — nothing due, or no free queue capacity.                                    |
| `worker.pruned` | A terminal-retention maintenance pass ran; `deletedCompleted` and `deletedFailed` count the deleted records.                                                               |

The worker claims whenever it has free slots: a slot frees as soon as its record settles, and the next claim refills however many slots are free at that moment, so utilization tracks job completion instead of waiting out the slowest job of a claim set. Records in flight never exceed the worker's concurrency, a job's events surface as soon as that job settles, and a consumer that stops pulling events stops the worker from claiming more work. `unknown-job` means the worker claimed a job name outside its registry and released the claim, so a better-matched worker can pick it up; such a claim surfaces as a single `job.lost` event with no `job.claimed` or `job.started` before it.

A handler never starts on a claim whose lease has already expired; the worker releases the unit and surfaces it as `job.lost` (`stale-claim`) instead. Combined with token-fenced settlement, the window in which two workers can run the same record is bounded by the lease duration, never by queue depth or event backpressure.

Interrupting a worker never strands claims: the running job is interruptible, but the storage write that settles it is not, and interrupted claims are released back to `queued` without consuming an attempt.

## Queue inspection and progress

`inspectQueues` reads a storage-backed snapshot, grouped by queue and job name. It reports queued counts split into `due` and `delayed`, running counts split into `activeRunning` and `expiredRunning`, terminal counts, `backlog`, `nextRunAt`, `oldestQueuedAt`, and the running records' latest progress payloads. The snapshot also carries `pausedQueues`, the paused queues within the inspected selection with the timestamp at which each pause took effect (see below). Because it reads storage, the counts are cross-worker; `runWorker` may keep draining events while a separate fiber samples snapshots:

```ts
const snapshot = yield * qffect.inspectQueues()

const snapshots = qffect.streamQueueSnapshots({
  interval: '5 seconds',
  queueNames: ['email'],
})
```

The snapshot stream interval must be a valid, finite duration greater than zero.
Invalid intervals fail the stream with `InvalidInspectionOptionsError` before
the first storage read.

Handlers can persist their latest progress through `ctx.updateProgress`. The update is conditional on the current claim token and is intentionally non-failing for the handler: a storage failure is logged by qffect instead of turning monitoring loss into job failure.

```ts
const SendEmailHandler = defineHandler(SendEmail, ({ ctx }) =>
  Effect.gen(function* () {
    yield* ctx.updateProgress({ message: 'rendered template', percent: 25 })
    // send the email...
    yield* ctx.updateProgress({ message: 'sent', percent: 100 })
  }),
)
```

## Operating a queue

`pauseQueue` quarantines a single queue across the whole fleet; `resumeQueue` lifts it. Paused state is durable and shared — it survives restarts and applies to every worker in every process — so it is the lever for draining a misbehaving downstream, holding a queue through a migration, or stopping a poison workload while the rest of the system keeps running.

Operator tools do not need the application's queue definitions or a running
worker registry. The main `qffect` entrypoint exports name-addressed functions
that read only the storage service:

```ts
import { Effect, Redacted } from 'effect'
import { inspectQueues, pauseQueue, resumeQueue } from 'qffect'
import { QffectStoragePostgres } from 'qffect/postgres'

const Storage = QffectStoragePostgres.layerUrl(Redacted.make('postgres://qffect:qffect@localhost:5432/app'))

await Effect.runPromise(pauseQueue('email').pipe(Effect.provide(Storage)))
const snapshot = await Effect.runPromise(inspectQueues({ queueNames: ['email'] }).pipe(Effect.provide(Storage)))
await Effect.runPromise(resumeQueue('email').pipe(Effect.provide(Storage)))
```

By-name calls validate that the queue is known to storage: a queue is known when
it has job records or an existing paused row. Unknown names fail with
`UnknownQueueNameError`. Pass `{ allowUnknown: true }` when you deliberately
want to pre-pause a queue that has no storage trace yet, such as before the
deploy that starts producing it; blank names are still rejected.

`pausedQueues` is sorted by queue name and reports `{ queueName, pausedAt }`.
Re-pausing an already-paused queue preserves the original `pausedAt`; resuming
and pausing again records a fresh timestamp.

Application code that already has the queue definitions can keep using the
registry-scoped service methods:

```ts
yield * qffect.pauseQueue(EmailQueue)
// ...later...
yield * qffect.resumeQueue(EmailQueue)
```

Pause governs admission, not execution. While a queue is paused:

- `enqueue` / `enqueueAll` keep accepting records, which accumulate in `queued`;
- records already running keep their leases, heartbeat, and settle (complete, fail, retry) normally — there is no running-job cancellation;
- a retried record re-enters `queued` on its computed due time but is not claimed until resume;
- the queue's expired-lease records are not recovered until resume, since recovery is a form of claiming;
- terminal-retention pruning is unaffected — terminal records are never claimed.

The service methods validate the queue against the registry (an unregistered
queue fails with `UnknownQueueError`, and a same-name queue object that is not
the registered contract fails with `InvalidDefinitionError`) and are
idempotent: pausing a paused queue and resuming an active one both succeed as
no-ops. There is no auto-resume — a queue stays paused until something resumes
it — and the state is observable through `inspectQueues` /
`streamQueueSnapshots`, including a fully drained queue that has no job groups.
Enforcement lives in the claim itself, so a queue paused by any process takes
effect on the very next claim of every worker, with no worker-side cache to
invalidate.

PostgreSQL deployments also get adapter-specific operator effects under
`qffect/postgres`: `inspectJobs`, `inspectSchemaStatus`, `inspectThroughput`,
`replayTerminalJob`, and `deleteTerminalJob`. Keep those under the PostgreSQL
subpath; the main entrypoint only exposes adapter-agnostic queue controls and
snapshots.

## Retries

`RetryPolicy` is `{ attempts, backoff? }`. `attempts` counts every run including the first; `backoff` decides how long a failed attempt waits before its retry becomes due, and omitting it retries immediately. A job's `retry` overrides its queue's `retry` (whole, never merged field by field), which overrides the global default.

Backoff is a closed set of data-shaped strategies — tagged values a storage adapter can persist, inspect, and migrate, never a function or an Effect `Schedule`:

- `{ strategy: 'fixed', delay, jitter? }` waits the same `delay` before each retry.
- `{ strategy: 'exponential', baseDelay, factor?, maxDelay?, jitter? }` waits `baseDelay * factor ** (attempt - 1)` after the failed `attempt`, capped by `maxDelay` when present. `factor` defaults to `2`.

`jitter: true` scales each computed delay by a random factor in `[0.8, 1.2)`, drawn from Effect's `Random` service. It defaults to `false`, but it exists for exactly the scenario that motivates backoff in the first place — many workers retrying the same flaky upstream — so prefer enabling it on exponential policies, as the examples here do. The jittered due time is persisted and emitted on `job.retrying`, so the actual retry instant stays durable and inspectable.

When a job is enqueued, the whole precedence chain resolves into a serializable policy snapshot stored with the record. Workers schedule every later retry from that snapshot, so redeploying with different definitions (or different `QFFECT_DEFAULT_JOB_RETRY_*` values) never changes the retry behavior of jobs already stored. In a split producer/worker deployment this also means the global default retry configuration belongs on the producers.

Retries follow Effect's doctrine: **only expected (typed) failures are retried**. A defect (a thrown bug, `Effect.die`, a rejected `Effect.promise`) fails the job immediately regardless of remaining attempts. Job failures never fail the worker stream; they are recorded in storage and surfaced as `job.retrying` or `job.failed` events.

### Permanent failures

Some expected errors describe outcomes that retrying can never change — an invalid recipient, a 404, a rejected card. Mark them with `PermanentFailureTypeId` and the worker fails the job immediately, without consuming the remaining attempts and without misrecording a business outcome as a defect:

```ts
import { Schema } from 'effect'
import { PermanentFailureTypeId } from 'qffect'

class InvalidRecipient extends Schema.TaggedErrorClass<InvalidRecipient>()('InvalidRecipient', {
  address: Schema.String,
}) {
  readonly [PermanentFailureTypeId] = true
}

class UpstreamError extends Schema.TaggedErrorClass<UpstreamError>()('UpstreamError', {
  status: Schema.Number,
}) {
  // Permanence can also be decided per occurrence: 4xx settles the job, 5xx retries.
  get [PermanentFailureTypeId](): boolean {
    return this.status >= 400 && this.status < 500
  }
}
```

The error stays in the typed error channel and is recorded as an `expected` failure; `isPermanentFailure(failure.error)` distinguishes it on a `job.failed` event. When concurrent expected failures disagree, a permanent one wins: it alone settles the job, so it is the error that gets recorded.

## Execution timeouts

A hung handler on a healthy worker would otherwise hold its claim forever: heartbeats keep the lease alive for as long as the handler runs, so the slot never frees. Declare a `timeout` to bound one handler call. It is handler execution policy — a property of the code and its backends, not of the record — so it lives on the handler and is **never persisted**:

```ts
import { Effect } from 'effect'
import { defineHandler } from 'qffect'

// Exceeding 30 seconds interrupts the run and fails the attempt with a
// JobTimeoutError that retries under the record's policy snapshot.
const GenerateReportHandler = defineHandler(GenerateReport, ({ input }) => generateReport(input), {
  timeout: '30 seconds',
})
```

On expiry the worker interrupts the handler, **awaits its exit**, and only then settles the record — through the ordinary expected-failure path — with a typed `JobTimeoutError` carrying the job name and the exceeded budget. A timeout is an expected failure: it consumes the attempt and retries under the [persisted snapshot](#retries), terminal only on exhaustion, distinct from worker death (which releases or recovers the claim as an `interrupted` failure). The error travels inside the `JobFailure`, matchable by `_tag` after the JSON round-trip; it never fails the worker stream.

- **Interruption is cooperative.** qffect never settles a record whose handler may still be applying side effects, because a settled record is immediately claimable elsewhere — two owners would be the worst outcome. So a handler inside `Effect.uninterruptible` extends the effective budget until its mask ends, and a synchronously blocked event loop cannot be preempted at all. The slot a masked handler holds is the honest signal that its work is still running.
- **No default, and no `timeout` vs lease constraint.** An absent timeout means unbounded execution — long-running handlers under a heartbeat are legitimate. Heartbeats bound worker death while the timeout bounds execution; the two protect against different failures and neither constrains the other. A declared timeout must be a positive finite duration, validated at worker startup (`InvalidDefinitionError`).
- **Batch handlers time out per call.** One handler call is one side-effect boundary, so on expiry every decoded record in the call settles independently with the same `JobTimeoutError` — each under its own attempt counter and policy snapshot. Records that failed to decode before the call are untouched.

```ts
const EmbedChunkHandler = defineBatchHandler(EmbedChunk, { maxSize: 16, timeout: '1 minute' }, ({ items }) =>
  embedAll(items),
)
```

## Idempotency

Pass `{ idempotency: { key } }` to `enqueue` to dedupe work. Keys are scoped per job name, so two different jobs can share the same key without colliding. The result tells you what happened:

```ts
const enqueueOnce = Effect.gen(function* () {
  const qffect = yield* Qffect
  const result = yield* qffect.enqueue(
    SendEmail,
    { to: 'user@example.com' },
    { idempotency: { key: 'welcome:user_123' } },
  )
  // result.outcome 'enqueued':   a new record was stored under a fresh jobId
  // result.outcome 'idempotent': the key was known; result.jobId names the existing job
  return result
})
```

A key deduplicates **while the original job record is retained**: terminal records are subject to the [retention policy](#terminal-record-retention) below, and once the record is pruned the key may be used again. A duplicate enqueued before pruning reports `idempotent`; one enqueued after starts a fresh job.

## Recurring jobs

qffect has no built-in scheduler, and that is a drawn boundary, not a missing feature. Recurrence decides _when_ to enqueue; qffect owns everything _downstream_ of an enqueue — validation, idempotency, retry snapshots, leases, events, retention. So the timer stays in the layer that already answers "what runs on a cadence" — a systemd timer, a Kubernetes `CronJob`, a scheduled GitHub Action, or an Effect `Schedule.cron` in a dedicated fiber — and it calls `enqueue` on each tick.

The one genuinely queue-aware concern is firing exactly once per occurrence even when triggers overlap, and [idempotency](#idempotency) already supplies it: stamp the occurrence into the key, and a double-fire collapses to a no-op, exactly as a built-in scheduler would.

```ts
import { Effect } from 'effect'
import { Qffect } from 'qffect'

// Your platform timer calls this once per occurrence, passing its own
// occurrence stamp (e.g. an ISO date for a nightly job). Occurrence-keyed
// idempotency makes a double-fire from overlapping triggers a no-op.
const fireOccurrence = (occurrence: string) =>
  Effect.gen(function* () {
    const qffect = yield* Qffect
    yield* qffect.enqueue(NightlyReindex, input, {
      idempotency: { key: `nightly-reindex:${occurrence}` },
    })
  })
```

This keeps "what recurs in this system" in the platform layer that already runs timers, and keeps qffect's durable core focused on the queue semantics that are hard to get right — claims, leases, retries, idempotency, retention.

## Batch enqueue

`enqueueAll` enqueues many entries for one job contract in a single round trip and a single transaction. Its semantics are one sentence: **it behaves exactly as enqueueing the entries one at a time in order, except that the writes are atomic.** Each entry carries an `input` and the same optional `options` a single `enqueue` accepts.

```ts
const enqueueWelcomeEmails = Effect.gen(function* () {
  const qffect = yield* Qffect
  const results = yield* qffect.enqueueAll(SendEmail, [
    { input: { to: 'a@example.com' } },
    { input: { to: 'b@example.com' }, options: { idempotency: { key: 'welcome:user_2' } } },
    { input: { to: 'c@example.com' }, options: { delay: '5 minutes' } },
  ])
  // results is positional: one EnqueueResult per entry, in entry order.
  return results
})
```

The result is positional — one `EnqueueResult` per entry, in entry order — because entries have no unique key to join by: inputs may be identical and idempotency keys may repeat. Each result is `'enqueued'` with a new job id or `'idempotent'` with a surviving one, exactly as the matching `enqueue` would report.

Because it is sequential-equivalent, the contested cases are settled: duplicate idempotency keys **within one batch** are not an error — the first occurrence inserts and later ones report `'idempotent'` with its job id; dedup against an already-retained record works per entry; and a dedup stays a success variant, never a failure that would tear the batch.

Validation precedes every write, so the call is all-or-nothing: one invalid entry fails the whole call with the existing typed errors (`EnqueueInputError`, `InvalidEnqueueOptionsError`), the failing entry's position carried in the error (e.g. `entries[2].delay`), and nothing is stored. The records a batch inserts are indistinguishable from sequentially enqueued ones, so no worker, event, or retry behavior changes.

## Priorities

Within one queue, claimable records are claimed in `(priority, runAt, enqueuedAt, jobId)` order, all ascending: **smaller priorities claim earlier**. The default is `0`, so both directions stay expressible — negative priorities jump ahead of unmarked work, positive priorities yield to it. Declare a default on the job contract and override it per enqueue:

```ts
const SendDigest = defineJob({
  name: 'email.send-digest',
  queue: EmailQueue,
  input: DigestInput,
  // Bulk work: yields to anything enqueued with the default priority.
  priority: 10,
})

const enqueueUrgentDigest = Effect.gen(function* () {
  const qffect = yield* Qffect
  // Overrides the contract's priority for this record alone.
  yield* qffect.enqueue(SendDigest, { userId: 'user_123' }, { priority: -5 })
})
```

The effective priority — enqueue override, else contract value, else `0` — is resolved when the record is written and persisted with it, like the retry policy snapshot: redeploying with different definitions never reorders records already stored. Values must be integers in the signed 32-bit range; anything else is rejected with `InvalidDefinitionError` (on a contract) or `InvalidEnqueueOptionsError` (on an override), never clamped or rounded.

Ordering is strict only up to a bound. A steady stream of smaller-priority records would otherwise starve larger ones for as long as it lasts, so a record that has waited past the priority starvation threshold (`QffectPriorityStarvationThreshold`, five minutes by default) is claimed ahead of not-yet-aged work, oldest-first — capping how long priority can hold a record back. Set the threshold to `unbounded` to restore pure strict ordering. Priorities order records within one queue and never arbitrate between queues; fairness between workloads is what distinct queues with their own concurrency are for.

## Terminal record retention

Completed and failed records are no longer claimable work; keeping every one forever would grow the queue table and its indexes without bound. qffect prunes them with a policy that bounds each terminal state two ways:

- **Age** is the operative knob and the user-facing contract: how long a failure stays inspectable and an idempotency key stays deduplicating. It applies uniformly per record. Defaults: completed records are kept for 24 hours, failed records for 7 days.
- **Count** is a global hard backstop per state — when a state exceeds it, eviction is oldest-first across all job names, because under storage pressure bounding the table wins over fairness between job names. The default is deliberately large: 1,000,000 records per state. Sustained overflow past the backstop shortens the effective age window.

Every worker runs a maintenance pass on the retention cadence (every minute by default), deleting at most the batch limit per state and pass (1,000 by default) so cleanup never monopolizes the database. Each pass surfaces on the worker event stream as `worker.pruned` with the deleted counts. Because enforcement is periodic, the operational bound between passes is the configured count plus one cadence interval of throughput.

Deployments that want cleanup independent of worker lifetimes can run the same pass from an external scheduler through the `Qffect` service — same storage contract, no ad hoc SQL against qffect-owned tables:

```ts
const maintenance = Effect.gen(function* () {
  const qffect = yield* Qffect
  const { deletedCompleted, deletedFailed } = yield* qffect.pruneTerminalRecords
  yield* Effect.log(`pruned ${deletedCompleted} completed and ${deletedFailed} failed records`)
})
```

Every bound is configurable through the [environment variables](#configuration) below or the `QffectTerminalRetentionPolicy` and `QffectRetentionMaintenanceInterval` references. Setting a bound to `unbounded` disables that dimension; setting all four to `unbounded` disables retention entirely — an explicit operator choice, not the library's production posture. Pruning never touches `queued` or `running` records and is idempotent across concurrent workers.

## Concurrency

Concurrency has two levels:

- `defineQueue({ concurrency })` is the durable queue-level cap, enforced by the storage adapter across all workers sharing that storage.
- `runWorker({ concurrency })` / `processJobs({ concurrency })` cap how many jobs one worker stream runs at once. When omitted, the worker uses the sum of the selected queues' caps.

`runWorker` and `processJobs` always take `handlers`; `queues` stays optional and defaults to the distinct queues of the handlers' jobs.

## Configuration

Cross-cutting configuration lives in Effect references with defaults, overridable globally with layers or locally with `Effect.provideService`:

- `QffectIdGenerator`: a `Context.Reference<MakeJobId>` (`() => Effect.Effect<JobId>`), defaults to a ULID derived from `DateTime.now` (via `uniku/ulid`). The generator reads the Effect clock when invoked, and nothing needs providing for the default.
- `QffectDefaultJobRetryPolicy`: a `ResolvedRetryPolicy` — the same serializable snapshot shape enqueue persists (`attempts` plus an optional resolved backoff with delays in millis) — used when neither a job nor its queue declares `retry`. Defaults to one attempt with immediate retry timing.
- `QffectStorageTransientRetryPolicy`: the retry budget durable storage adapters apply to transient infrastructure failures. Defaults to three jittered exponential retries with a one-second base delay. Which failures count as transient stays adapter-owned.
- `QffectPollInterval`: how long a worker waits before claiming again when a claim found nothing — the idle sleep when every slot is free, and the longest a busy worker with free slots waits for new work when no settlement wakes it first. Defaults to one second. The idle sleep happens after `worker.idle` is emitted, so finite consumers (e.g. `Stream.take` under `TestClock`) never wait on it.
- `QffectLeaseDuration`: how long a durable claim stays valid without a heartbeat. Defaults to 30 seconds.
- `QffectHeartbeatInterval`: how often a worker extends active durable claims while a job runs. Defaults to 10 seconds.
- `QffectPriorityStarvationThreshold`: how long a claimable record may wait behind higher-priority work before it is claimed ahead of not-yet-aged records, oldest-first, bounding priority [starvation](#priorities). Defaults to five minutes; `unbounded` restores strict priority order.
- `QffectTerminalRetentionPolicy`: age and count bounds for completed and failed records plus the per-pass batch limit. Defaults to the bounded [retention policy](#terminal-record-retention) above.
- `QffectRetentionMaintenanceInterval`: how often a worker runs the retention maintenance pass. Defaults to one minute.

`Qffect.layer` installs `QffectRuntimePolicies.layerConfig`, which reads these environment variables from `process.env` (storage adapters pick the values up from the calling fiber at operation time):

| Variable                                    | Default      |
| ------------------------------------------- | ------------ |
| `QFFECT_DEFAULT_JOB_RETRY_ATTEMPTS`         | `1`          |
| `QFFECT_DEFAULT_JOB_RETRY_BACKOFF`          | unset        |
| `QFFECT_STORAGE_TRANSIENT_RETRY_TIMES`      | `3`          |
| `QFFECT_STORAGE_TRANSIENT_RETRY_BASE_DELAY` | `1 second`   |
| `QFFECT_STORAGE_TRANSIENT_RETRY_JITTER`     | `true`       |
| `QFFECT_POLL_INTERVAL`                      | `1 second`   |
| `QFFECT_LEASE_DURATION`                     | `30 seconds` |
| `QFFECT_HEARTBEAT_INTERVAL`                 | `10 seconds` |
| `QFFECT_PRIORITY_STARVATION_THRESHOLD`      | `5 minutes`  |
| `QFFECT_RETENTION_COMPLETED_MAX_AGE`        | `24 hours`   |
| `QFFECT_RETENTION_COMPLETED_MAX_COUNT`      | `1000000`    |
| `QFFECT_RETENTION_FAILED_MAX_AGE`           | `7 days`     |
| `QFFECT_RETENTION_FAILED_MAX_COUNT`         | `1000000`    |
| `QFFECT_RETENTION_PRUNE_BATCH_LIMIT`        | `1000`       |
| `QFFECT_RETENTION_MAINTENANCE_INTERVAL`     | `1 minute`   |

`QFFECT_DEFAULT_JOB_RETRY_BACKOFF` is a JSON value carrying the same closed backoff variants job and queue definitions accept, with durations as duration strings or plain millis — for example `{"strategy":"exponential","baseDelay":"10 seconds","maxDelay":"5 minutes","jitter":true}`. Unset means the default policy retries immediately. (Earlier releases read a plain fixed delay from `QFFECT_DEFAULT_JOB_RETRY_DELAY`; that variable is no longer interpreted, and a deployment that still sets it fails policy layer construction with the replacement spelled out rather than silently changing retry timing.)

The four `QFFECT_RETENTION_*_MAX_*` bounds also accept the literal `unbounded` to disable that dimension explicitly, as does `QFFECT_PRIORITY_STARVATION_THRESHOLD` to disable the starvation override. Missing variables use built-in defaults. Present but malformed values fail policy layer construction, as do values that break a cross-policy invariant: `heartbeatInterval` must stay shorter than `leaseDuration`, and the worst-case storage retry budget must fit inside their difference. Tests and embedding applications can resolve the same schema against an explicit Effect `ConfigProvider` with `QffectRuntimePolicies.layerProvider(provider)`.

```ts
import { DateTime, Duration, Effect, Layer } from 'effect'
import { QffectIdGenerator, QffectPollInterval } from 'qffect'

const TestIds = Layer.succeed(
  QffectIdGenerator,
  Effect.fn('TestIds.make')(function* () {
    const now = yield* DateTime.now
    return `job-${DateTime.toEpochMillis(now)}`
  }),
)
const FastPolling = Layer.succeed(QffectPollInterval, Duration.millis(50))
```

Because configuration is read from the calling fiber's context, provide overrides around the code that _uses_ `Qffect` (or merge them into the application layer), not into `Qffect.layer` itself. Precedence is by proximity: a programmatic `Effect.provideService` or `Layer.succeed` closest to the call wins over the config-derived layer, which in turn only fills in what `QFFECT_*` variables and built-in defaults provide.

## Errors

All expected failures are `Schema.TaggedErrorClass` errors with typed fields:

- `InvalidDefinitionError`: `Qffect.layer` was built with an invalid definition (duplicate names, non-positive `concurrency` or `attempts`, a retry backoff that violates its strategy's invariants, a job on an unregistered queue or a same-name queue object that is not the registered definition), a producer/control call passed a same-name job or queue object that is not the registered contract, or a worker started with a handler list that does not line up with the registered contracts (a handler for an unregistered job, a duplicate handler, a job on a polled queue with no handler). Surfaces in the layer's error channel at startup, from producer/control calls, or on the worker stream before the first claim.
- `InvalidRuntimePolicyError`: resolved runtime policy values break a cross-policy invariant. Surfaces in the policy layer's error channel at startup.
- `InvalidWorkerOptionsError`: worker configuration would violate a durable queue invariant, such as a heartbeat interval at or above the lease duration. Surfaces when the worker starts.
- `InvalidInspectionOptionsError`: queue inspection stream options are malformed, such as a non-positive or invalid snapshot interval. Surfaces before the first snapshot read.
- `EnqueueInputError`: enqueue input failed Schema validation; `issues` lists every field-level issue.
- `UnknownJobError` / `UnknownQueueError`: a name with no registered definition.
- `UnknownQueueNameError`: a name-addressed operator call targeted a queue with no storage trace, or an empty queue name.
- `QffectStorageError`: a storage adapter operation failed; `operation` names the failed method.

`Qffect.enqueue` fails with `QffectEnqueueError`; `Qffect.streamQueueSnapshots`
fails with `QffectInspectionError`; `Qffect.pauseQueue` / `Qffect.resumeQueue`
fail with `QffectQueueControlError`; top-level `pauseQueue` / `resumeQueue`
fail with `QffectQueueOperationError`; the worker stream fails with
`QffectWorkerError`. Each union is exported alongside the classes above.

### Worker Storage Failures

Worker storage failures are fail-loud by design. Once a storage failure
survives the adapter's transient retries, including a single running job's
heartbeat write, the whole worker stream fails with `QffectStorageError`.
At that point storage has been unreachable long enough that other heartbeats,
settlement writes, and the next claim would hit the same broken dependency, so
continuing to run handlers would only produce side effects whose settlements
cannot be persisted. Teardown still release-sweeps held claims, and any records
it cannot release are recovered through expired-lease claiming by this or
another worker.

Supervise workers at the process boundary with `Effect.retry` and a schedule:

```ts
import { Effect, Schedule } from 'effect'
import type { AnyWorkerHandler, QffectService } from 'qffect'

declare const qffect: QffectService
declare const handlers: readonly AnyWorkerHandler[]

export const supervisedWorker = Effect.retry(qffect.runWorker({ handlers }), {
  schedule: Schedule.exponential('1 second'),
})
```

## Storage adapters

### Memory

`QffectStorageMemory` stores records in process-local memory. It exists for tests, demos, and local development; every operation is a single synchronous step, so operations never interleave mid-update.

The adapter is contract-tested against the same shared modules as PostgreSQL: one set of contract modules pins claim order, enqueue idempotency, batch-enqueue semantics, pause, release, lease recovery, terminal retention, progress, and token-fenced settlement, and runs unchanged against both adapters. Its internal structures mirror the PostgreSQL index shapes (per-queue claim heaps bucketed by priority, per-state retention heaps ordered oldest-first, and a per-queue running index), so claim order and capacity behavior observed in memory tests transfer to the durable adapter. Beyond the shared contracts, randomized stale-settlement interleavings are fuzzed property-based against this adapter, and a PostgreSQL integration test `SIGKILL`s a separate OS process mid-claim, verifying that expired-lease recovery reclaims the record and that the dead process's settlement stays stale.

### PostgreSQL

Provide the adapter layer where the quick start used `QffectStorageMemory`:

```ts
import { Layer, Redacted } from 'effect'
import { Qffect } from 'qffect'
import { QffectStoragePostgres } from 'qffect/postgres'

const AppLayer = Qffect.layer({
  jobs: [SendEmail],
  queues: [EmailQueue],
}).pipe(Layer.provide(QffectStoragePostgres.layerUrl(Redacted.make('postgres://user:pass@localhost:5432/app'))))
```

The adapter has two ways to reach PostgreSQL, differing in who owns the connection:

- **qffect owns the connection.** `QffectStoragePostgres.layerUrl(url, options?)` and `QffectStoragePostgres.layerConfig(config)` open their own pool. `layerConfig` takes a `QffectPostgresConfig`, which is `@effect/sql-pg`'s own `PgPoolConfig` plus the qffect-owned `runMigrations`: every connection and pool option `PgClient` accepts is available here unchanged, qffect does not curate them.
- **The application owns the connection.** `QffectStoragePostgres.layer(options?)` requires a `PgClient` from context, so an application already running `@effect/sql-pg` shares one pool instead of qffect opening a second:

```ts
import * as Pg from '@effect/sql-pg/PgClient'
import { Layer, Redacted } from 'effect'
import { Qffect } from 'qffect'
import { QffectStoragePostgres } from 'qffect/postgres'

const PgLayer = Pg.layer({ url: Redacted.make('postgres://user:pass@localhost:5432/app') })

const AppLayer = Qffect.layer({
  jobs: [SendEmail],
  queues: [EmailQueue],
}).pipe(Layer.provide(QffectStoragePostgres.layer().pipe(Layer.provide(PgLayer))))
```

#### Migrations

Whether the layer runs qffect's built-in versioned migrations on startup follows connection ownership. `layerUrl` and `layerConfig` own their connection, so they default to `runMigrations: true`. `layer` borrows a `PgClient` the application owns, and running DDL on someone else's pool is a stronger action, so it defaults to `runMigrations: false` and validates the schema on startup instead; pass `{ runMigrations: true }` to opt in. Either default can be overridden explicitly.

Migrations run inside a single transaction guarded by a PostgreSQL advisory lock. Job records live in `qffect_jobs`; paused queues live in the `qffect_queues` control table, where one row per paused queue means paused and no row means active; applied versions are recorded in `qffect_schema_migrations` together with a SHA-256 checksum of each step's SQL, so every later startup can verify that the schema in front of it is the one this qffect release expects. The current release defines a single baseline version: one step that creates `qffect_jobs`, the `qffect_queues` control table, and the claim, idempotency, retention, and inspection indexes.

Deployments where the application role must not run DDL pass `{ runMigrations: false }` and own the schema in one of two ways. Either run the same migration program from a deploy step with a DDL-capable role:

```ts
import * as Pg from '@effect/sql-pg/PgClient'
import { Effect, Redacted } from 'effect'
import { QffectStoragePostgres } from 'qffect/postgres'

const PgLayer = Pg.layer({ url: Redacted.make(process.env.DATABASE_URL ?? '') })

await Effect.runPromise(QffectStoragePostgres.migrate().pipe(Effect.provide(PgLayer)))
```

Or hand the schema to external migration tooling: `QffectStoragePostgres.migrations` exports each version as a self-contained, idempotent SQL artifact that also records itself in qffect's ledger, so validation keeps working no matter who applied it. Every relation name in the artifacts, and in the adapter itself, is unqualified and resolves through PostgreSQL's `search_path`, so apply artifacts under the same `search_path` the application role uses (mind migration tools that set their own default schema).

```ts
import { writeFile } from 'node:fs/promises'
import { QffectStoragePostgres } from 'qffect/postgres'

for (const { version, sql } of QffectStoragePostgres.migrations) {
  await writeFile(`migrations/qffect-v${version}.sql`, sql)
}
```

With `runMigrations: false` the layer validates the schema at startup instead of trusting it: the ledger must exist, record every migration this release defines with a matching checksum and nothing it does not define, and the required relations — the `qffect_jobs` relations and the `qffect_queues` control table — must be present. Any divergence (an uninitialized database, a pending or hand-edited migration, a schema from a newer qffect) fails the layer with a `QffectStorageError` naming the problem and the fix, rather than surfacing later as an arbitrary storage error mid-operation. The same check is exported as `QffectStoragePostgres.validateSchema` for deploy-time preflight gates.

When migrations run (`runMigrations: true`) and the ledger verifies but a required relation is missing (out-of-band loss, for example a dropped index), the runner replays the idempotent steps inside the same transaction to restore it instead of failing. With `runMigrations: false`, validation fails and names the missing relation and the artifact to re-apply.

When a qffect upgrade ships a new schema version, deployments with `runMigrations: false` fail fast at startup until the pending version is applied through either path above. A future migration that cannot derive required data will refuse to guess and fail with a remediation that names the records or columns to fix.

#### Admin inspection

`qffect/postgres` also exposes admin effects for dashboards and control panels that need retained job rows without importing Drizzle tables or private row types. They require a `PgClient`. Replay reads the ambient `QffectIdGenerator` reference, so the default works without another layer and can still be overridden with `Layer.succeed` or `Effect.provideService`.

```ts
import * as Pg from '@effect/sql-pg/PgClient'
import { Effect, Redacted } from 'effect'
import { QffectStoragePostgres } from 'qffect/postgres'

const PgLayer = Pg.layer({ url: Redacted.make(process.env.DATABASE_URL ?? '') })

const jobs = await Effect.runPromise(
  QffectStoragePostgres.inspectJobs({ states: ['failed'], limit: 500 }).pipe(Effect.provide(PgLayer)),
)

const replay = await Effect.runPromise(
  QffectStoragePostgres.replayTerminalJob({ jobId: jobs[0]?.jobId ?? '' }).pipe(Effect.provide(PgLayer)),
)

const throughput = await Effect.runPromise(
  QffectStoragePostgres.inspectThroughput({ windowSeconds: 60 }).pipe(Effect.provide(PgLayer)),
)
```

`inspectJobs` returns qffect-owned DTOs with encoded payloads, retry-policy snapshots when present, terminal failure payloads, progress, and lease metadata. `inspectSchemaStatus` reads the real migration ledger and validates it against the current release. `inspectThroughput` counts jobs that completed and failed within a trailing window (60 seconds by default, clamped to 1-86,400 seconds), using exact database counts served by the partial settle-timestamp indexes and returning safe JavaScript integers. `deleteTerminalJob` deletes only `completed` or `failed` rows. `replayTerminalJob` clones one retained terminal row into a fresh `queued` row with a new job id, preserving the already-encoded input, queue/job names, priority, and retry-policy snapshot; it returns a `missing-retry-policy` outcome for terminal rows whose snapshot was removed out of band.

Each claim takes a per-queue transaction-scoped advisory lock before reading the queue's snapshot, then selects candidates with `FOR UPDATE SKIP LOCKED` in the claim order documented in [Priorities](#priorities): `(priority, runAt, enqueuedAt, jobId)`, with records past the starvation threshold claimed first, oldest-first. Serializing claims per queue makes the queue concurrency cap exact across concurrent claimers: the count of running jobs is read after competing claim transactions commit, so two workers claiming at once cannot overshoot the cap. `job_id` and `queue_name` are pinned to `collate "C"`, so SQL ordering tiebreaks agree with the memory adapter's code-unit ordering. A claimed row that fails to decode is failed terminally under the claim's own token rather than released: releasing it would put it back at the head of claim order and livelock the queue, while a terminal failure leaves it to the admin inspect/replay/delete flows. Lease and due-time comparisons use timestamps supplied by the qffect runtime's Effect clock, not database-local `now()`, so workers sharing a database should run on reasonably synchronized clocks; a skewed worker can reclaim early or late by up to the skew, and lease duration should comfortably exceed the maximum skew. Settlement is token-fenced rather than time-fenced: an expired but unstolen claim can still complete, retry, fail, or release, while heartbeat and progress writes still require an active lease.

### Writing your own

Adapters implement the `QffectStorage` port: `enqueue`, a lease-aware batch claim (`claimBatch`), `heartbeat`, `complete`, `retry`, `fail`, `release`, and the `pruneTerminalRecords` maintenance operation over `StoredJobRecord`. The required state transition for each method is documented on `QffectStorageService`.

`claimBatch` is the port's one claim operation: it atomically selects up to `maxCount` claimable records across the requested queues, subject to each queue's remaining capacity, and flips them to `running` under one lease token (callers wanting a single record pass `maxCount: 1`). The PostgreSQL adapter implements it as one transaction; the in-memory adapter as one synchronous state transition.

The split of responsibilities is deliberate. The runtime owns settlement: it decides whether a failure retries or fails terminally, computes the next attempt number for `retry`, and computes the retry due time from the record's persisted policy snapshot — adapters persist `StoredJobRecord.retryPolicy` as the qffect-owned, JSON-serializable data it is and never run retry math themselves. The adapter owns claim-time recovery: when `claimBatch` meets a `running` record whose lease expired, it increments the attempt on reclaim, or fails the record with an `interrupted` failure once attempts are exhausted. Every settlement write is conditional on the claim's lease token, so a stale worker cannot complete, retry, fail, or release a record that another worker has reclaimed. Adapters must not leak infrastructure types into domain modules.

Retention follows the same split: the runtime resolves the policy and computes cutoff timestamps from Effect's clock, and the adapter only executes the resolved request — it never reads configuration or calls database-local time functions to decide eligibility. `pruneTerminalRecords` must never delete `queued` or `running` records, must evict count overflow oldest-first across job names, and must release the idempotency key of every record it deletes.

## Performance

`pnpm --filter qffect bench` runs the benchmarks with enforced thresholds; a scheduled CI workflow runs the same suite. Thresholds are local smoke bounds calibrated on a developer machine with 2-3x headroom: they catch gross regressions and are not portable performance guarantees. A bench run that produces errors or zero samples fails instead of passing silently. Indicative numbers from one developer machine (Node.js 24, PostgreSQL 17 in local Docker), not promises:

- PostgreSQL `claimBatch` of 64 records from a 120,000-row `qffect_jobs` table (12 queues, 10,000 queued each): about 10 ms mean, about 15 ms p99.
- Memory `claimBatch` of 64 from 1,000 queued records: about 0.25 ms mean.
- End-to-end PostgreSQL load harness, 10,000 no-op jobs at worker concurrency 64: about 1,600 jobs/s settled.

Numbers regenerate with `pnpm --filter qffect bench` and the `bench:postgres-load:node` script; results land in the repository-level `bench-results/` directory.

## Development

qffect lives in a [pnpm monorepo](https://github.com/jkomyno/qffect). Useful package scripts:

```sh
pnpm --filter qffect typecheck
pnpm --filter qffect test
pnpm --filter qffect bench
pnpm --filter qffect bench:postgres-load:node
pnpm --filter qffect bench:postgres-load:bun
docker compose up -d --wait postgres && pnpm --filter qffect test:integration
pnpm --filter qffect build
```

Benchmark JSON output is written to the repository-level `bench-results/`
directory, which is intentionally ignored. The Postgres worker load scripts run
against the built ESM package, default to `10,000` no-op jobs on the local
Docker database, and accept `QFFECT_POSTGRES_LOAD_*` environment overrides for
job count, worker concurrency, queue concurrency, enqueue batch size, payload
size, pool size, timeout, and database URL.

## License

Published under the [MIT](https://github.com/jkomyno/qffect/blob/main/LICENSE) license.
