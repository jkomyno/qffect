# qffect

[![CI](https://github.com/jkomyno/qffect/actions/workflows/ci.yaml/badge.svg?branch=main)](https://github.com/jkomyno/qffect/actions/workflows/ci.yaml)
[![Live Smoke Tests](https://github.com/jkomyno/qffect/actions/workflows/live.yaml/badge.svg?branch=main)](https://github.com/jkomyno/qffect/actions/workflows/live.yaml)
[![npm version](https://img.shields.io/npm/v/qffect)](https://www.npmjs.com/package/qffect)
[![license](https://img.shields.io/badge/license-MIT-blue.svg)](./LICENSE)

> Effect-first durable queue for TypeScript. Jobs and queues are data, payloads cross a `Schema` boundary, workers are `Stream`s of typed events, and storage hides behind a port you can swap without touching a job definition.

👉 The full manual lives in the [package README](packages/qffect/README.md).

> [!IMPORTANT]
> qffect is pre-1.0 and pins `effect@4.0.0-beta.78` (the Effect v4 beta) and `drizzle-orm@1.0.0-rc.4-5d5b77c`. The API is small and tested, but expect lockstep breaking bumps until those dependencies stabilize.

## Why

I built qffect for a RAG ingestion pipeline: many small jobs (fetch, parse, chunk, embed) that must survive a process restart, retry flaky upstreams, and never run twice for the same document. The pipeline was already written in Effect, and I wanted the queue to speak the same language instead of bolting a callback-shaped client onto it: typed errors that decide retries, layers for dependency injection, streams for workers, and a `TestClock` that makes retry timing testable without sleeping in tests.

Predictable memory was the other constraint. A worker's footprint is bounded by its concurrency, not by the backlog: each poll claims at most `concurrency` jobs and holds one decoded payload per running job, while the backlog itself lives in storage. An ingestion burst of 100k documents should change what the database holds, not what the worker process weighs.

The name comes from `q` already sounding like "queue" in English; spelling out `queue-effect` felt impersonal and a bit lame. `qffect` keeps both ideas in six letters.

## Features

- Jobs and queues are plain data: `defineQueue` and `defineJob` declare names, concurrency, retry policies, and a `Schema` codec for the payload.
- Expected failures stay in typed Effect error channels; defects fail immediately; interruptions release claims without consuming an attempt.
- Workers are `Stream`s of lifecycle events (`job.claimed`, `job.started`, `job.completed`, `job.retrying`, `job.failed`, `job.lost`, `worker.idle`).
- Storage behind a port: process-local memory for tests and demos, PostgreSQL with leases, heartbeats, and versioned migrations for durability.
- Idempotent enqueue with keys scoped per job name, plus delayed jobs.
- Runtime policies resolve through Effect Config from `QFFECT_*` environment variables, overridable with plain layers.
- ESM-only, three entrypoints (`qffect`, `qffect/memory`, `qffect/postgres`).

## Comparison

How qffect compares to [BullMQ](https://github.com/taskforcesh/bullmq) (5.x) and [@boringnode/queue](https://github.com/boringnode/queue) (0.5.x), as of June 2026 against qffect pre-1.0. The table is deliberately uncensored: ❌ rows on the qffect column are either explicit design deferrals (ADR-0007) or roadmap input, not omissions we pretend don't exist.

### Core model

| Feature                              | qffect                                                                                                                                       | BullMQ                                                                                 | @boringnode/queue                                                                             |
| ------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------- |
| Job definition                       | ✅ plain data: `defineJob` with name, queue, retry, `Schema` codec                                                                           | ⚠️ name string + one processor function per worker, dispatch by hand                   | ⚠️ class extending `Job`, static `options`, name defaults to class name (minifier risk)       |
| Runtime payload validation           | ✅ Effect Schema at enqueue _and_ execution; schema drift fails the attempt explicitly                                                       | ❌ TypeScript generics only, unchecked at runtime                                      | ❌ TypeScript generics only, unchecked at runtime                                             |
| Typed failure model                  | ✅ expected errors in the Effect error channel retry; defects fail immediately; interruptions release the claim without consuming an attempt | ❌ every thrown error is retried alike; `UnrecoverableError` opts out                  | ❌ every thrown error is retried alike; only timeouts are typed                               |
| Dependency injection                 | ⚠️ Effect layers around definitions today; per-handler typed requirements proposed in ADR-0016                                               | ❌ closures around the processor; severed entirely by sandboxed processors             | ⚠️ constructor injection through one process-wide `jobFactory`; failures surface at first pop |
| Enqueue without linking handler code | ⚠️ contract and handler are fused today; split proposed in ADR-0016                                                                          | ✅ queue addressed by string — maximally decoupled, but untyped                        | ⚠️ typed dispatch is a static on the handler class; the name-string path is untyped           |
| Misconfigured worker detection       | ✅ unknown-job records released for a wider worker (`job.lost`); per-worker handler coverage at startup proposed in ADR-0016                 | ❌ a job name the processor switch misses falls through, typically completing silently | ❌ `E_JOB_NOT_FOUND` per record, at runtime, after claiming it                                |

### Storage and scale

| Feature                       | qffect                                                                                             | BullMQ                                             | @boringnode/queue                                           |
| ----------------------------- | -------------------------------------------------------------------------------------------------- | -------------------------------------------------- | ----------------------------------------------------------- |
| Backends                      | ✅ PostgreSQL (Drizzle: leases, heartbeats, versioned + validated migrations); in-memory for tests | ⚠️ Redis/Valkey/Dragonfly only                     | ✅ Redis (Lua scripts), SQL via Knex, fake + sync for tests |
| Multi-process workers         | ✅ lease + heartbeat coordination on PostgreSQL (in-memory adapter is process-local)               | ✅ atomic claims + stalled-job checker             | ✅ stalled-job recovery with `maxStalledCount`              |
| Queue-level concurrency       | ✅ durable cap enforced across workers, plus a local worker cap                                    | ⚠️ worker cap + global concurrency set out-of-band | ❌ worker-level cap only (default 1)                        |
| Deploy skew on a shared queue | ✅ released back with a delay, emitted as `job.lost`/`unknown-job`                                 | ❌ falls through the processor switch              | ❌ fails the record at pop                                  |

### Queue features

| Feature                     | qffect                                       | BullMQ                                  | @boringnode/queue                                          |
| --------------------------- | -------------------------------------------- | --------------------------------------- | ---------------------------------------------------------- |
| Delayed jobs                | ✅                                           | ✅                                      | ✅                                                         |
| Retry backoff               | ⚠️ attempts + fixed delay only               | ✅ fixed/exponential/custom             | ✅ exponential/linear/fixed/custom, with jitter            |
| "Don't retry" signal        | ❌ only `Effect.die`, which records a defect | ✅ `UnrecoverableError`                 | ❌ config-level `maxRetries` only                          |
| Idempotency / deduplication | ⚠️ permanent key scoped per job name         | ✅ dedup id with TTL and debounce modes | ✅ dedup id with TTL, extend, and replace modes            |
| Priorities                  | ❌ deferred (ADR-0007)                       | ✅                                      | ✅                                                         |
| Recurring / cron schedules  | ❌ deferred (ADR-0007)                       | ✅ job schedulers (cron + every)        | ✅ cron + fixed interval, pausable                         |
| Job results / return values | ❌ fire-and-forget by design (ADR-0007)      | ✅ stored `returnvalue`                 | ❌                                                         |
| Flows / parent-child jobs   | ❌                                           | ✅                                      | ❌                                                         |
| Rate limiting               | ❌                                           | ✅                                      | ❌                                                         |
| Per-job execution timeout   | ❌                                           | ❌ left to the processor                | ✅ `timeout` + `failOnTimeout` (best-effort `AbortSignal`) |
| Batch enqueue               | ❌                                           | ✅ `addBulk`                            | ✅ `dispatchMany` (without dedup)                          |
| Completed/failed retention  | ❌ records are kept; no cleanup policy yet   | ✅ `removeOnComplete` / `removeOnFail`  | ✅ age- and count-based retention                          |
| Pause/resume queues         | ❌                                           | ✅                                      | ❌ (schedules only)                                        |

### Operations and observability

| Feature                     | qffect                                                        | BullMQ                                                      | @boringnode/queue                             |
| --------------------------- | ------------------------------------------------------------- | ----------------------------------------------------------- | --------------------------------------------- |
| Worker lifecycle events     | ✅ typed Effect `Stream` of events, in-process                | ✅ `EventEmitter` per worker + cross-process `QueueEvents`  | ⚠️ async iterator of cycle events, in-process |
| Tracing, logs, metrics      | ✅ native Effect spans/logs/metrics, exported over OTLP       | ⚠️ telemetry interface + separate `bullmq-otel` package     | ✅ built-in OpenTelemetry spans               |
| Deterministic time in tests | ✅ Effect `TestClock`: retry timing testable without sleeping | ❌                                                          | ⚠️ fake adapter, but no clock control         |
| Dashboard / UI              | ❌                                                            | ✅ third-party (`bull-board`) and commercial (Taskforce.sh) | ❌                                            |
| Multi-language clients      | ❌ TypeScript only                                            | ✅ official Python client                                   | ❌ TypeScript only                            |
| Licensing                   | ✅ MIT, no paid tier                                          | ⚠️ MIT core + paid Pro (groups, batches, …)                 | ✅ MIT                                        |

## Quick start

Install, define a job, and run a worker against the in-memory adapter:

```sh
pnpm add qffect effect
```

```ts
import { Effect, Layer, Schema } from 'effect'
import { Qffect, defineJob, defineQueue } from 'qffect'
import { QffectStorageMemory } from 'qffect/memory'

const EmailQueue = defineQueue({ name: 'email', concurrency: 5, retry: { attempts: 3, delay: '10 seconds' } })

const SendEmail = defineJob({
  name: 'email.send',
  queue: EmailQueue,
  input: Schema.Struct({ to: Schema.String }),
  run: ({ input, ctx }) => Effect.log(`sending to ${input.to} (attempt ${ctx.attempt})`),
})

const AppLayer = Qffect.layer({ jobs: [SendEmail], queues: [EmailQueue] }).pipe(Layer.provide(QffectStorageMemory))

const program = Effect.gen(function* () {
  const qffect = yield* Qffect
  yield* qffect.enqueue(SendEmail, { to: 'user@example.com' }, { idempotency: { key: 'welcome:user_123' } })
  yield* qffect.runWorker()
})

Effect.runPromise(program.pipe(Effect.provide(AppLayer)))
```

👉 Worker events, retries, idempotency, configuration, errors, and the PostgreSQL adapter are documented in [`packages/qffect`](packages/qffect/README.md).

## Repository layout

- [`packages/qffect`](packages/qffect): the published package; queue definitions, runtime service, in-memory storage adapter, and PostgreSQL storage adapter.
- [`packages/examples`](packages/examples): private workspace package with example job definitions, a runnable demo, and integration tests.
- [`docs/adrs`](docs/adrs): architecture decision records, from the high-level Effect API (ADR-0007) to runtime policies through Effect Config (ADR-0012).
- [`docs/vendoring.md`](docs/vendoring.md): provenance and refresh process for the vendored references.
- `vendor/effect`, `vendor/drizzle-orm`: read-only source references for the pinned dependency versions, kept as git submodules. A plain clone skips them; they are never imported.

## Development

This repo is pinned to Node.js 24.13.0 (`.nvmrc`) and `pnpm@11.3.0`:

```sh
corepack enable
corepack prepare pnpm@11.3.0 --activate
pnpm install
```

Common checks:

```sh
pnpm lint:ci
pnpm typecheck
pnpm test
pnpm build
```

Integration tests run against PostgreSQL 17, both locally and in CI:

```sh
docker compose up -d --wait postgres
pnpm --filter qffect test:integration
```

The default test run is hermetic: example jobs exercise the queue pipeline against an in-process HTTP fixture, so `pnpm test` works offline. Smoke tests that hit real external services (arxiv.org) run separately via `pnpm test:live`, executed nightly by the [Live Smoke Tests workflow](https://github.com/jkomyno/qffect/actions/workflows/live.yaml) — its badge above tracks upstream drift without blocking PRs.

Try the demo, which downloads an arXiv PDF through an in-memory queue:

```sh
pnpm demo:queue
```

## FAQ

1. Why pin an Effect v4 beta?

qffect is written against the v4 generation of the Schema, Config, and Context APIs (`Schema.TaggedErrorClass`, `Context.Reference`, `Config.schema` as v4 shapes them). Building on v3 today would have meant rewriting those surfaces when v4 lands, so I chose to track the beta and absorb small breakages as they come. The pin is exact and bumps are deliberate; [ADR-0002](docs/adrs/ADR-0002-adopt-effect-v4-beta.md) records the tradeoff.

2. What are the `vendor/` submodules for?

Pinned, read-only copies of the Effect and Drizzle ORM sources matching the versions qffect depends on, useful for offline reference while the upstream APIs are still moving. Fetch them with `git submodule update --init` if you want them; nothing builds against them ([docs/vendoring.md](docs/vendoring.md)).

3. Should I run this in production yet?

The public API is small and covered by unit and PostgreSQL integration tests in CI, but the project is pre-1.0 on top of beta dependencies. Treat every minor version as potentially breaking until 1.0, and read the changelog before bumping.

## 👤 Author

Hi, I'm **Alberto Schiabel**, you can follow me on:

- Github: [@jkomyno](https://github.com/jkomyno)
- X: [@jkomyno](https://x.com/jkomyno)

## 🦄 Show your support

Give a ⭐️ if this project helped or inspired you!

## 📝 License

Built with ❤️ by [Alberto Schiabel](https://github.com/jkomyno).<br />
This project is [MIT](./LICENSE) licensed.
