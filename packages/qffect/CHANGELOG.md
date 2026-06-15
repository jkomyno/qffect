# qffect

## 0.1.0

Initial public release — an Effect-first durable queue for TypeScript.

qffect models queue behavior as data: jobs and queues are plain definitions, payloads cross a `Schema` boundary, workers are `Stream`s of typed lifecycle events, and storage hides behind a port you can swap without touching a job definition. A worker's memory is bounded by its concurrency, not by the backlog.

### Public API

- **Jobs and queues as data** — `defineQueue` and `defineJob` declare names, concurrency, retry policy, priority, and a `Schema` codec for the payload. Inputs are validated on enqueue, persisted encoded, and decoded again before each run.
- **Contracts split from handlers** — `defineJob` declares the durable contract; `defineHandler` binds the worker-side code. Enqueue-only processes never link handler code, and a handler's required services surface in the worker stream's environment, where the application provides them as ordinary layers.
- **Batch handlers** — `defineBatchHandler` groups claimed records into one handler call for batch-shaped side effects (one embedding request, one bulk insert), while each record keeps its own lease, retries, idempotency key, and events.
- **Typed failure model** — expected errors drive retries; defects fail the job immediately; interruptions release the claim without consuming an attempt; errors marked with `PermanentFailureTypeId` opt out of their remaining retries.
- **Execution timeouts** — a handler that exceeds its declared `timeout` is interrupted and the attempt fails with a typed `JobTimeoutError` that retries under the record's persisted snapshot.
- **Execution identity** — `JobContext` carries an opaque `executionId` for the current claimed run, useful as an application-level fencing value for external writes.
- **Data-shaped retries** — fixed or jittered exponential backoff declared on jobs and queues, resolved into a serializable snapshot at enqueue time and persisted per record, so a redeploy never changes the retries of jobs already stored.
- **Idempotent enqueue** — keys scoped per job name dedupe work while the original record is retained; `enqueueAll` writes a whole batch in one atomic transaction with one positional result per entry.
- **Job priorities** — a signed integer per record (smaller claims earlier), declared on the contract or overridden per enqueue, with a starvation threshold that bounds how long priority can hold a record back.
- **Bounded terminal retention** — completed and failed records are pruned by age and a count backstop on a worker maintenance cadence, surfaced as `worker.pruned` events.
- **Worker events** — workers are a `Stream` of `job.claimed`, `job.started`, `job.completed`, `job.retrying`, `job.failed`, `job.lost`, `worker.idle`, and `worker.pruned`.
- **Runtime policies via Effect Config** — poll interval, lease duration, heartbeat cadence, retry budgets, retention bounds, and the priority starvation threshold resolve from `QFFECT_*` environment variables, overridable with plain layers.

### Storage adapters

- **`qffect/memory`** — a process-local in-memory adapter for tests, demos, and local development.
- **`qffect/postgres`** — a PostgreSQL adapter (via `@effect/sql-pg` and Drizzle ORM) with leases, heartbeats, `FOR UPDATE SKIP LOCKED` claims, and versioned, checksum-validated migrations. It supports a qffect-owned connection (`layerUrl` / `layerConfig`) or a shared application `PgClient` (`layer`), exposes `migrate()`, `validateSchema()`, and self-contained SQL migration artifacts for external tooling, and includes qffect-owned admin inspection effects for retained jobs, schema status, terminal replay, and terminal deletion.

### Packaging

- ESM-only with three entrypoints (`qffect`, `qffect/memory`, `qffect/postgres`); the core's only runtime dependency is `uniku`. `effect` is a required peer dependency, and `@effect/sql-pg` and `drizzle-orm` are optional peers needed only by `qffect/postgres`.
- Pre-1.0 on beta dependencies: `effect@4.0.0-beta.78` and `drizzle-orm@1.0.0-rc.4-5d5b77c`. Version floors bump in lockstep with upstream until both stabilize; treat each minor as potentially breaking until 1.0.
