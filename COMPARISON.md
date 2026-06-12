# Comparison

How qffect compares to [BullMQ](https://github.com/taskforcesh/bullmq) (5.x) and [@boringnode/queue](https://github.com/boringnode/queue) (0.5.x), as of June 2026 against qffect pre-1.0. The table is deliberately uncensored: ❌ rows on the qffect column are either explicit design deferrals ([ADR-0007](docs/adrs/ADR-0007-define-high-level-effect-api.md)) or roadmap input, not omissions we pretend don't exist.

## Core model

| Feature                              | qffect                                                                                                                                                                               | BullMQ                                                                                 | @boringnode/queue                                                                             |
| ------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------- |
| Job definition                       | ✅ plain data: `defineJob` declares the contract (name, queue, retry, `Schema` codec); `defineHandler` binds the worker-side code                                                    | ⚠️ name string + one processor function per worker, dispatch by hand                   | ⚠️ class extending `Job`, static `options`, name defaults to class name (minifier risk)       |
| Runtime payload validation           | ✅ Effect Schema at enqueue _and_ execution; schema drift fails the attempt explicitly                                                                                               | ❌ TypeScript generics only, unchecked at runtime                                      | ❌ TypeScript generics only, unchecked at runtime                                             |
| Typed failure model                  | ✅ expected errors in the Effect error channel retry; defects fail immediately; interruptions release the claim without consuming an attempt; the `PermanentFailure` marker opts out | ❌ every thrown error is retried alike; `UnrecoverableError` opts out                  | ❌ every thrown error is retried alike; only timeouts are typed                               |
| Dependency injection                 | ✅ handlers require services from the Effect environment; the typed requirements union surfaces on the worker stream and is satisfied with ordinary layers                           | ❌ closures around the processor; severed entirely by sandboxed processors             | ⚠️ constructor injection through one process-wide `jobFactory`; failures surface at first pop |
| Enqueue without linking handler code | ✅ enqueue is typed against the contract alone; producers never link handlers or their dependencies                                                                                  | ✅ queue addressed by string — maximally decoupled, but untyped                        | ⚠️ typed dispatch is a static on the handler class; the name-string path is untyped           |
| Misconfigured worker detection       | ✅ worker refuses to start unless every job on its polled queues has a handler; unknown-job records (deploy skew) released for a wider worker (`job.lost`)                           | ❌ a job name the processor switch misses falls through, typically completing silently | ❌ `E_JOB_NOT_FOUND` per record, at runtime, after claiming it                                |

## Storage and scale

| Feature                       | qffect                                                                                             | BullMQ                                             | @boringnode/queue                                           |
| ----------------------------- | -------------------------------------------------------------------------------------------------- | -------------------------------------------------- | ----------------------------------------------------------- |
| Backends                      | ✅ PostgreSQL (Drizzle: leases, heartbeats, versioned + validated migrations); in-memory for tests | ⚠️ Redis/Valkey/Dragonfly only                     | ✅ Redis (Lua scripts), SQL via Knex, fake + sync for tests |
| Multi-process workers         | ✅ lease + heartbeat coordination on PostgreSQL (in-memory adapter is process-local)               | ✅ atomic claims + stalled-job checker             | ✅ stalled-job recovery with `maxStalledCount`              |
| Queue-level concurrency       | ✅ durable cap enforced across workers, plus a local worker cap                                    | ⚠️ worker cap + global concurrency set out-of-band | ❌ worker-level cap only (default 1)                        |
| Deploy skew on a shared queue | ✅ released back with a delay, emitted as `job.lost`/`unknown-job`                                 | ❌ falls through the processor switch              | ❌ fails the record at pop                                  |

## Queue features

| Feature                     | qffect                                                                                      | BullMQ                                  | @boringnode/queue                                          |
| --------------------------- | ------------------------------------------------------------------------------------------- | --------------------------------------- | ---------------------------------------------------------- |
| Delayed jobs                | ✅                                                                                          | ✅                                      | ✅                                                         |
| Retry backoff               | ✅ fixed/exponential with factor, cap, and jitter, persisted per job as data                | ✅ fixed/exponential/custom             | ✅ exponential/linear/fixed/custom, with jitter            |
| "Don't retry" signal        | ✅ `PermanentFailure` marker on typed errors, statically or per occurrence                  | ✅ `UnrecoverableError`                 | ❌ config-level `maxRetries` only                          |
| Idempotency / deduplication | ⚠️ key scoped per job name, deduplicating while the record is retained                      | ✅ dedup id with TTL and debounce modes | ✅ dedup id with TTL, extend, and replace modes            |
| Priorities                  | ✅ signed int32 per record, smaller first; job default + per-enqueue override, strict order | ✅                                      | ✅                                                         |
| Recurring / cron schedules  | ❌ deferred (ADR-0007)                                                                      | ✅ job schedulers (cron + every)        | ✅ cron + fixed interval, pausable                         |
| Job results / return values | ❌ fire-and-forget by design (ADR-0007)                                                     | ✅ stored `returnvalue`                 | ❌                                                         |
| Flows / parent-child jobs   | ❌                                                                                          | ✅                                      | ❌                                                         |
| Rate limiting               | ❌                                                                                          | ✅                                      | ❌                                                         |
| Per-job execution timeout   | ❌                                                                                          | ❌ left to the processor                | ✅ `timeout` + `failOnTimeout` (best-effort `AbortSignal`) |
| Batch enqueue               | ❌                                                                                          | ✅ `addBulk`                            | ✅ `dispatchMany` (without dedup)                          |
| Completed/failed retention  | ✅ age- and count-based per state, bounded by default, `worker.pruned` event                | ✅ `removeOnComplete` / `removeOnFail`  | ✅ age- and count-based retention                          |
| Pause/resume queues         | ❌                                                                                          | ✅                                      | ❌ (schedules only)                                        |

## Operations and observability

| Feature                     | qffect                                                        | BullMQ                                                      | @boringnode/queue                             |
| --------------------------- | ------------------------------------------------------------- | ----------------------------------------------------------- | --------------------------------------------- |
| Worker lifecycle events     | ✅ typed Effect `Stream` of events, in-process                | ✅ `EventEmitter` per worker + cross-process `QueueEvents`  | ⚠️ async iterator of cycle events, in-process |
| Tracing, logs, metrics      | ✅ native Effect spans/logs/metrics, exported over OTLP       | ⚠️ telemetry interface + separate `bullmq-otel` package     | ✅ built-in OpenTelemetry spans               |
| Deterministic time in tests | ✅ Effect `TestClock`: retry timing testable without sleeping | ❌                                                          | ⚠️ fake adapter, but no clock control         |
| Dashboard / UI              | ❌                                                            | ✅ third-party (`bull-board`) and commercial (Taskforce.sh) | ❌                                            |
| Multi-language clients      | ❌ TypeScript only                                            | ✅ official Python client                                   | ❌ TypeScript only                            |
| Licensing                   | ✅ MIT, no paid tier                                          | ⚠️ MIT core + paid Pro (groups, batches, …)                 | ✅ MIT                                        |
