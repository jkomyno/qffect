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

- Jobs and queues are plain data: `defineQueue` and `defineJob` declare names, concurrency, retry policies, and a `Schema` codec for the payload; `defineHandler` binds the worker-side code separately, so enqueue-only processes never link handler code.
- Handlers take their dependencies from the Effect environment: required services surface in the worker stream's type, and the application provides them as ordinary layers.
- Batch handlers (`defineBatchHandler`) group claimed jobs into one handler call for batch-shaped side effects — one embedding request, one bulk insert — while every job keeps its own durable record, retries, idempotency key, and events.
- Expected failures stay in typed Effect error channels; defects fail immediately; interruptions release claims without consuming an attempt; errors marked as permanent failures opt out of their remaining retries.
- Per-handler execution timeouts: a handler that exceeds its declared `timeout` is interrupted and the attempt fails with a typed `JobTimeoutError` that retries under the record's snapshot — bounding how long one run may hold its slot, with no default.
- Retry timing is data, not code: fixed or jittered exponential backoff declared on jobs and queues, resolved into a serializable snapshot at enqueue time, and persisted with each record — so a redeploy never changes the retries of jobs already stored.
- Workers are `Stream`s of lifecycle events (`job.claimed`, `job.started`, `job.completed`, `job.retrying`, `job.failed`, `job.lost`, `worker.idle`), with storage-backed queue snapshots for cross-worker monitoring.
- Storage behind a port: process-local memory for tests and demos, PostgreSQL with leases, heartbeats, and versioned migrations for durability.
- Idempotent enqueue with keys scoped per job name (deduplicating while the original record is retained), plus delayed jobs.
- Job priorities: a signed integer per record where smaller claims earlier (default `0`), declared on the job contract or per enqueue and persisted at enqueue time, with a starvation threshold (default five minutes) that bounds how long priority can hold a record back.
- Bounded terminal retention: completed and failed records are pruned by age and a count backstop on a worker maintenance cadence, so the queue table does not grow forever.
- Runtime policies resolve through Effect Config from `QFFECT_*` environment variables, overridable with plain layers.
- ESM-only, three entrypoints (`qffect`, `qffect/memory`, `qffect/postgres`).

## Comparison

[COMPARISON.md](./COMPARISON.md) holds an uncensored feature comparison against BullMQ and @boringnode/queue — core model, storage and scale, queue features, and observability — including the gaps qffect has deliberately deferred or not built yet.

## Quick start

Install, define a job, and run a worker against the in-memory adapter:

```sh
# effect is a required peer dependency; the Effect v4 line ships on the `beta`
# dist-tag, so a bare `effect` would install the incompatible v3.
pnpm add qffect effect@beta
```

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

const SendEmail = defineJob({
  name: 'email.send',
  queue: EmailQueue,
  input: Schema.Struct({ to: Schema.String }),
})

const SendEmailHandler = defineHandler(SendEmail, ({ input, ctx }) =>
  Effect.log(`sending to ${input.to} (attempt ${ctx.attempt})`),
)

const AppLayer = Qffect.layer({ jobs: [SendEmail], queues: [EmailQueue] }).pipe(Layer.provide(QffectStorageMemory))

const program = Effect.gen(function* () {
  const qffect = yield* Qffect
  yield* qffect.enqueue(SendEmail, { to: 'user@example.com' }, { idempotency: { key: 'welcome:user_123' } })
  yield* qffect.runWorker({ handlers: [SendEmailHandler] })
})

Effect.runPromise(program.pipe(Effect.provide(AppLayer)))
```

👉 Worker events, retries, idempotency, configuration, errors, and the PostgreSQL adapter are documented in [`packages/qffect`](packages/qffect/README.md).

## Repository layout

- [`packages/qffect`](packages/qffect): the published package; queue definitions, runtime service, in-memory storage adapter, and PostgreSQL storage adapter.
- [`packages/examples`](packages/examples): private workspace package with example job definitions, a runnable demo, and integration tests.
- [`COMPARISON.md`](./COMPARISON.md): feature comparison against other TypeScript queue libraries.
- [`docs/vendoring.md`](docs/vendoring.md): provenance and refresh process for the vendored references.
- `vendor/effect`, `vendor/drizzle-orm`: read-only source references for the pinned dependency versions, kept as git submodules. A plain clone skips them; they are never imported.

## Development

See [CONTRIBUTING.md](CONTRIBUTING.md) for the full contributor guide. This repo is pinned to Node.js 24.13.0 (`.nvmrc`) and `pnpm@11.3.0`:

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

Local benchmarks are opt-in and write an ignored JSON report to
`bench-results/qffect.json`:

```sh
pnpm bench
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

qffect is written against the v4 generation of the Schema, Config, and Context APIs (`Schema.TaggedErrorClass`, `Context.Reference`, `Config.schema` as v4 shapes them). Building on v3 today would have meant rewriting those surfaces when v4 lands, so I chose to track the beta and absorb small breakages as they come. The pin is exact and bumps are deliberate.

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
