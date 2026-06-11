# qffect

## Purpose

`qffect` is the core queue package. It provides the public API for defining queues and jobs, enqueuing work, processing jobs, and swapping storage adapters without changing job definitions.

## High-Level Behavior

The runtime is Effect-first. Job inputs cross a Schema boundary before enqueueing — storage persists the input's _encoded_ (serializable) form and workers decode it back through the job's codec before running — expected failures stay in typed Effect error channels, and workers emit structured lifecycle events.

`Qffect.layer({ jobs, queues })` owns the job registry, validation, tracing spans, and worker orchestration. Storage stays behind the `QffectStorage` port. `QffectStorageMemory` stores records in process-local memory for tests, demos, and local development. `QffectStoragePostgres` provides the first durable production adapter.

## Usage

Define queues and jobs as data, then wire a layer:

```ts
import { Effect, Layer, Schema } from 'effect'
import { Qffect, defineJob, defineQueue } from 'qffect'
import { QffectStorageMemory } from 'qffect/memory'

const EmailQueue = defineQueue({
  name: 'email',
  concurrency: 5,
  retry: { attempts: 3, delay: '10 seconds' },
})

const SendEmail = defineJob({
  name: 'email.send',
  queue: EmailQueue,
  input: Schema.Struct({ to: Schema.String }),
  run: ({ input, ctx }) => Effect.log(`sending to ${input.to} (attempt ${ctx.attempt})`),
})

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

  // Long-running managed worker…
  yield* qffect.runWorker({ queues: [EmailQueue], concurrency: 2 })
})
```

`processJobs` returns the same worker as a `Stream` of lifecycle events (`job.claimed`, `job.started`, `job.completed`, `job.retrying`, `job.failed`, `job.lost`, `worker.idle`) for tests, CLIs, and dashboards. `runWorker` drains that stream until interrupted. Each poll claims up to the worker's concurrency and a job's events surface as soon as that job settles. Interrupting a worker never strands claims: the job itself is interruptible, but the storage write that settles it is not, and interrupted claims are released back to `queued` without consuming an attempt. `job.lost` means the worker no longer owns the claim, either because another worker reclaimed it (`stale-claim`) or because this worker saw a job name outside its registry and released it for a better-matched worker (`unknown-job`).

### Retries

`RetryPolicy` is `{ attempts, delay? }`. `attempts` counts every run including the first; `delay` (a `Duration.Input`) is applied between a failed attempt and the retry becoming due. A job's `retry` overrides its queue's `retry`; a queue retry policy overrides the global default retry policy.

Retries follow Effect's doctrine: **only expected (typed) failures are retried**. A defect (a thrown bug, `Effect.die`, a rejected `Effect.promise`) fails the job immediately regardless of remaining attempts, and an interrupted job releases its claim without consuming an attempt.

### Configuration

Cross-cutting configuration lives in Effect services and references with defaults, overridable globally with layers or locally with `Effect.provideService`:

- `QffectIdGenerator` — `() => Effect.Effect<JobId>`, defaults to a ULID derived from `DateTime.now` (via `uniku/ulid`). The generator reads the Effect clock when invoked.
- `QffectDefaultJobRetryPolicy` — `RetryPolicy`, defaults to one attempt and a zero retry delay. Used when neither a job nor its queue declares `retry`.
- `QffectStorageTransientRetryPolicy` — the retry budget durable storage adapters apply to transient infrastructure failures, defaults to three jittered exponential retries with a one-second base delay. Which failures count as transient stays adapter-owned.
- `QffectPollInterval` — `Duration`, defaults to one second. Workers sleep this long after a poll that found no due jobs; the sleep happens after `worker.idle` is emitted, so finite consumers (e.g. `Stream.take` under `TestClock`) never wait on it.
- `QffectLeaseDuration` — `Duration`, defaults to 30 seconds. Durable storage adapters use it when claiming a job.
- `QffectHeartbeatInterval` — `Duration`, defaults to 10 seconds. Workers extend active durable claims at this interval while a job is running.

`Qffect.layer` installs `QffectRuntimePolicies.layerConfig`, which reads these deployment variables from `process.env` (storage adapters pick the values up from the calling fiber at operation time):

| Variable                                    | Default      |
| ------------------------------------------- | ------------ |
| `QFFECT_DEFAULT_JOB_ATTEMPTS`               | `1`          |
| `QFFECT_DEFAULT_JOB_RETRY_DELAY`            | `0 millis`   |
| `QFFECT_STORAGE_TRANSIENT_RETRY_TIMES`      | `3`          |
| `QFFECT_STORAGE_TRANSIENT_RETRY_BASE_DELAY` | `1 second`   |
| `QFFECT_STORAGE_TRANSIENT_RETRY_JITTER`     | `true`       |
| `QFFECT_POLL_INTERVAL`                      | `1 second`   |
| `QFFECT_LEASE_DURATION`                     | `30 seconds` |
| `QFFECT_HEARTBEAT_INTERVAL`                 | `10 seconds` |

Missing variables use built-in defaults; present but malformed values fail policy layer construction, as do values that break a cross-policy invariant (`heartbeatInterval` must stay shorter than `leaseDuration`, and the worst-case storage retry budget must fit inside their difference). Tests and embedding applications can resolve the same schema against an explicit Effect `ConfigProvider` with `QffectRuntimePolicies.layerProvider(provider)`.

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

Because configuration is read from the calling fiber's context, provide overrides around the code that _uses_ `Qffect` (or merge them into the application layer) — not into `Qffect.layer` itself. Precedence is by proximity: a programmatic `Effect.provideService` or `Layer.succeed` closest to the call wins over the config-derived layer, which in turn only fills in what `QFFECT_*` variables and built-in defaults provide.

### Concurrency

Concurrency has two levels:

- `defineQueue({ concurrency })` is the durable queue-level cap, enforced by the storage adapter across all workers sharing that storage.
- `runWorker({ concurrency })` / `processJobs({ concurrency })` cap how many jobs one process runs at once. When omitted, the worker uses the sum of the selected queues' caps.

### Errors

All expected failures are `Schema.TaggedErrorClass` errors with typed fields:

- `InvalidDefinitionError` — `Qffect.layer` was built with an invalid definition (duplicate names, non-positive `concurrency` or `attempts`, a job on an unregistered queue); surfaces in the layer's error channel at startup.
- `InvalidRuntimePolicyError` — resolved runtime policy values break a cross-policy invariant (e.g. a heartbeat interval at or above the lease duration); surfaces in the policy layer's error channel at startup.
- `EnqueueInputError` — enqueue input failed Schema validation; `issues` lists every field-level issue.
- `UnknownJobError` / `UnknownQueueError` — a name with no registered definition.
- `QffectStorageError` — a storage adapter operation failed; `operation` names the failed method.

`Qffect.enqueue` fails with `QffectEnqueueError`; the worker stream fails with `QffectWorkerError`. Job failures do **not** fail the worker stream — they are recorded in storage and emitted as `job.retrying` / `job.failed` events carrying a serializable `JobFailure` (`expected` | `defect` | `interrupted`).

## Entrypoints

- `qffect` — the core API: `Qffect`, `defineJob`, `defineQueue`, `QffectStorage` (the storage port), `QffectIdGenerator`, `QffectRuntimePolicies`, the runtime policy references, errors, and public types.
- `qffect/memory` — `QffectStorageMemory`, a `Layer<QffectStorage>` backed by process-local memory.
- `qffect/postgres` — `QffectStoragePostgres`, a PostgreSQL storage adapter backed by Effect SQL and Drizzle.

PostgreSQL wiring:

Install the optional PostgreSQL adapter peers alongside `qffect` before using this subpath:

```bash
pnpm add qffect @effect/sql-pg drizzle-orm
```

```ts
import { Layer, Redacted } from 'effect'
import { Qffect } from 'qffect'
import { QffectStoragePostgres } from 'qffect/postgres'

const AppLayer = Qffect.layer({
  jobs: [SendEmail],
  queues: [EmailQueue],
}).pipe(
  Layer.provide(QffectStoragePostgres.layerUrl(Redacted.make('postgres://qffect:qffect@localhost:55432/qffect_test'))),
)
```

Storage adapters implement the `QffectStorage` port (`enqueue`, lease-aware `claim`, `heartbeat`, `complete`, `retry`, `fail`, `release` over `StoredJobRecord`). The required state transition for each method is documented on `QffectStorageService`; the runtime owns all transition decisions (including the next attempt number), so adapters only persist them. Durable settlement methods are conditional on the current claim's lease token, so stale workers cannot complete, retry, fail, or release records reclaimed by another worker. Adapters must not leak infrastructure types into domain modules.

`QffectStoragePostgres.layerConfig` / `layerUrl` run qffect's built-in versioned migrations by default. Production deployments that apply migrations out of band can pass `{ runMigrations: false }`; in that mode, the adapter validates the existing schema when it starts. The migration runner uses a PostgreSQL advisory lock and records applied versions in `qffect_schema_migrations`.

PostgreSQL lease and due-time comparisons use timestamps supplied by the qffect runtime's Effect clock. Workers sharing a database should run on reasonably synchronized clocks; skew larger than the lease and heartbeat budget can cause premature or delayed claim recovery.

## Development

Useful package scripts:

- `pnpm --filter qffect typecheck`
- `pnpm --filter qffect test`
- `docker compose up -d --wait postgres && pnpm --filter qffect test:integration`
- `pnpm --filter qffect build`
