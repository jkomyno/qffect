<h1 align="center">qffect</h1>

<p align="center">
Effect-first durable queues for TypeScript.
</p>

<p align="center">
Typed job contracts, Schema-backed payloads, streaming workers, and swappable storage adapters.
</p>

<p align="center">
  <a href="https://github.com/jkomyno/qffect/actions/workflows/ci.yaml">
    <img alt="CI" src="https://github.com/jkomyno/qffect/actions/workflows/ci.yaml/badge.svg?branch=main">
  </a>
  <a href="https://github.com/jkomyno/qffect/actions/workflows/live.yaml">
    <img alt="Live smoke tests" src="https://github.com/jkomyno/qffect/actions/workflows/live.yaml/badge.svg?branch=main">
  </a>
  <a href="https://www.npmjs.com/package/qffect">
    <img alt="npm version" src="https://img.shields.io/npm/v/qffect?style=flat&colorA=18181B&colorB=3178C6">
  </a>
  <a href="https://www.npmjs.com/package/qffect">
    <img alt="npm downloads" src="https://img.shields.io/npm/dm/qffect?style=flat&colorA=18181B&colorB=3178C6">
  </a>
  <a href="https://github.com/jkomyno/qffect/blob/main/LICENSE">
    <img alt="MIT license" src="https://img.shields.io/badge/license-MIT-blue.svg?style=flat&colorA=18181B&colorB=3178C6">
  </a>
</p>

<p align="center">
  <a href="./packages/qffect/README.md">Documentation</a>
  <span> &middot; </span>
  <a href="./COMPARISON.md">Comparison</a>
  <span> &middot; </span>
  <a href="./CONTRIBUTING.md">Contributing</a>
  <span> &middot; </span>
  <a href="./packages/qffect/CHANGELOG.md">Changelog</a>
</p>

> [!IMPORTANT]
> qffect is pre-1.0 and tracks moving dependencies: `effect@4.0.0-beta.83`
> and `drizzle-orm@1.0.0-rc.4`. Install peer dependencies through the
> commands below instead of unqualified `latest` tags, and treat minor releases
> as potentially breaking until 1.0.

## Why qffect?

Use qffect when queue work should stay native to Effect: typed services,
typed failures, `Schema` validation, `Stream` workers, and testable time should
survive the handoff from producer to worker.

Beyond the Effect-native surface, the durable core makes commitments most queues
leave implicit:

- Retry behavior is resolved at enqueue into a serializable policy snapshot persisted with the record; backoff is closed tagged data, never functions, so redeploys never change the retries of jobs already stored ([retries](./packages/qffect/README.md#retries)).
- Failure taxonomy is enforced: expected typed errors retry, defects never do, interruptions release the claim without consuming an attempt, permanent failures settle immediately ([permanent failures](./packages/qffect/README.md#permanent-failures)).
- Settlements are token-fenced and handler starts are lease-gated, so a stale worker cannot settle a stolen record and the duplicate-execution window is bounded by the lease ([storage adapters](./packages/qffect/README.md#storage-adapters)).
- Backpressure reaches storage: a consumer that stops pulling worker events stops claiming within one bounded buffer, so worker memory is sized by concurrency, not backlog ([worker events](./packages/qffect/README.md#worker-events)).
- Both adapters pass one shared contract suite (claim order, idempotency, pause, release, leases, retention, settlement fencing), plus a crash test that `SIGKILL`s a claiming process, so what tests observe on memory holds on PostgreSQL ([storage adapters](./packages/qffect/README.md#storage-adapters)).

The runtime is intentionally small. It proves durable queue semantics through a
single-process worker, a storage port, an in-memory adapter for tests and demos,
and a PostgreSQL adapter with leases, heartbeats, checksummed migrations,
retention, inspection, and queue control.

## Features

- **Jobs and queues as data.** `defineQueue` and `defineJob` declare names,
  concurrency, retry policy, priority, and a `Schema` codec for each payload.
- **Handlers stay separate.** Producers enqueue against contracts without
  importing worker code; workers bind contracts with `defineHandler` or
  `defineBatchHandler`.
- **Effect-native execution.** Handler dependencies come from the Effect
  environment, and expected failures stay in typed error channels.
- **Durable worker semantics.** Retries, delays, idempotency keys, priorities,
  leases, heartbeats, terminal retention, and progress updates are persisted by
  the storage adapter.
- **Streaming observability.** Workers emit typed lifecycle events, and
  `inspectQueues` / `streamQueueSnapshots` expose storage-backed queue progress
  across workers.
- **Queue control.** `pauseQueue` and `resumeQueue` gate future claims while
  running work keeps heartbeating and settling.
- **Swappable storage.** Use `qffect/memory` for tests and local demos, then
  swap to `qffect/postgres` without changing job contracts or handlers.
- **ESM-only package shape.** The package exposes `qffect`, `qffect/memory`,
  and `qffect/postgres`; `effect` stays a peer dependency owned by your app.

## Install

```sh
pnpm add qffect effect@beta
```

`effect` is a required peer dependency. The Effect v4 line currently ships on
the `beta` dist-tag; a bare `pnpm add effect` installs the incompatible v3 line.

Install the PostgreSQL adapter peers only when you import `qffect/postgres`:

```sh
pnpm add @effect/sql-pg@beta drizzle-orm@1.0.0-rc.4
```

See the [package manual](./packages/qffect/README.md#install) for package-manager
notes, peer ranges, and optional dependency details.

## Quick Start

Define queues and job contracts as data, bind handlers to those contracts, then
wire a storage layer:

```ts
import { Effect, Layer, Schema } from 'effect'
import { Qffect, defineHandler, defineJob, defineQueue } from 'qffect'
import { QffectStorageMemory } from 'qffect/memory'

const EmailQueue = defineQueue({
  name: 'email',
  concurrency: 5,
  retry: {
    attempts: 5,
    backoff: {
      strategy: 'exponential',
      baseDelay: '10 seconds',
      maxDelay: '5 minutes',
      jitter: true,
    },
  },
})

const SendEmail = defineJob({
  name: 'email.send',
  queue: EmailQueue,
  input: Schema.Struct({ to: Schema.String }),
})

const SendEmailHandler = defineHandler(SendEmail, ({ input, ctx }) =>
  Effect.log(`sending to ${input.to} on attempt ${ctx.attempt}`),
)

const AppLayer = Qffect.layer({
  jobs: [SendEmail],
  queues: [EmailQueue],
}).pipe(Layer.provide(QffectStorageMemory))

const program = Effect.gen(function* () {
  const qffect = yield* Qffect

  yield* qffect.enqueue(SendEmail, { to: 'user@example.com' }, { idempotency: { key: 'welcome:user_123' } })
  yield* qffect.runWorker({ handlers: [SendEmailHandler], concurrency: 2 })
})

await Effect.runPromise(program.pipe(Effect.provide(AppLayer)))
```

Swapping storage does not change the job definitions, handlers, enqueue calls,
or worker:

```ts
import { Layer, Redacted } from 'effect'
import { QffectStoragePostgres } from 'qffect/postgres'

const Storage = QffectStoragePostgres.layerUrl(Redacted.make('postgres://user:pass@localhost:5432/app'))

const AppLayer = Qffect.layer({
  jobs: [SendEmail],
  queues: [EmailQueue],
}).pipe(Layer.provide(Storage))
```

## Entrypoints

| Entrypoint        | Purpose                                                                  |
| ----------------- | ------------------------------------------------------------------------ |
| `qffect`          | Queue/job definitions, runtime service, policies, errors, and types      |
| `qffect/memory`   | Process-local storage adapter for tests, demos, and local development    |
| `qffect/postgres` | PostgreSQL storage, migrations, schema checks, and admin inspection APIs |

## Documentation

- [Package manual](./packages/qffect/README.md) covers the full API: batch
  handlers, worker events, inspection, pause/resume, retries, idempotency,
  priorities, retention, configuration, errors, storage adapters, and
  migrations.
- [Comparison](./COMPARISON.md) compares qffect with other TypeScript queue
  libraries and keeps deferred features visible.
- [ADRs](./docs/adrs/README.md) record durable architecture decisions.
- [Vendoring notes](./docs/vendoring.md) explain the read-only Effect and
  Drizzle source references under `vendor/`.

## Repository

- [`packages/qffect`](./packages/qffect): published queue package.
- [`packages/dashboard`](./packages/dashboard): private self-hosted
  observability dashboard; queue controls in demo mode, read-only against
  PostgreSQL in v1.
- [`packages/examples`](./packages/examples): private demos, example jobs, and
  example tests.
- [`vendor/effect`](./vendor/effect), [`vendor/drizzle-orm`](./vendor/drizzle-orm):
  read-only source references for pinned dependency versions.

## Development

This repo pins Node.js 24.13.0 and `pnpm@11.3.0` in `.mise.toml`.
Use mise as the only local tool-version manager:

```sh
mise trust .mise.toml
mise install
pnpm install
```

Run the same root checks CI runs:

```sh
pnpm lint:ci
pnpm typecheck
pnpm test
pnpm build
```

PostgreSQL integration tests use PostgreSQL 17:

```sh
docker compose up -d --wait postgres
pnpm --filter qffect test:integration
```

Try the queue demo or the dashboard:

```sh
pnpm demo:queue
pnpm --filter @qffect/dashboard dev
```

The dashboard runs on `http://localhost:3010` in demo mode by default. Set
`QFFECT_DASHBOARD_POSTGRES_URL` to inspect a PostgreSQL-backed qffect database.
PostgreSQL mode is read-only in v1.

## Publishing (OIDC)

Releases are driven by [changesets](.changeset/README.md) and the
[Release workflow](.github/workflows/release.yaml). Pushing changesets to
`main` opens (or updates) a "chore: version packages" PR; merging that PR runs
`pnpm release`, which builds and publishes to npm through
[npm trusted publishing (OIDC)](https://docs.npmjs.com/trusted-publishers) —
no `NPM_TOKEN` secret exists in this repository. `pnpm -r publish` skips
versions that are already on the registry, so re-running the job is safe.

npm cannot publish the _first_ version of a package through OIDC, and a
trusted publisher can only be configured for a package that already exists on
the registry. Bootstrapping a brand-new package is therefore a one-time manual
flow:

1. Make sure the GitHub repository is public — `--provenance` refuses to
   attest builds of private repositories.
2. From a clean checkout of the release-ready commit, publish once with your
   own npm account (use `pnpm publish`, not `npm publish`: it resolves the
   `catalog:` dependency ranges at pack time):

   ```sh
   npm login
   pnpm --filter qffect build
   pnpm --filter qffect publish
   ```

3. Configure the trusted publisher for the package (npmjs.com → package →
   Settings → Trusted publisher, or `npm trust`): provider **GitHub Actions**,
   organization or user `jkomyno`, repository `qffect`, workflow filename
   `release.yaml`, environment left empty.

From then on the Release workflow handles every publish; nothing manual
remains.

## License

Published under the [MIT](./LICENSE) license.
