# ADR-0008: Design the minimal in-memory queue

- Date: 2026-06-10
- Status: Accepted, amended by [ADR-0009](./ADR-0009-configure-runtime-via-context-references.md) (ID generation, retry policy, worker polling), [ADR-0010](./ADR-0010-productionize-storage-with-postgresql.md) (PostgreSQL durable storage), [ADR-0016](./ADR-0016-split-job-contracts-from-handlers.md) (job contracts split from handlers; layer-time validation now proves contract consistency, not runnability, and the worker entrypoints take handlers), [ADR-0019](./ADR-0019-use-data-shaped-retry-backoff-strategies.md) (data-shaped retry backoff strategies instead of full Schedule interpretation), [ADR-0020](./ADR-0020-add-durable-batch-handlers.md) (durable batch claims and batch handlers), [ADR-0021](./ADR-0021-own-worker-settlement-fibers.md) (worker-owned settlement fibers make interruption await claim settlement), and [ADR-0022](./ADR-0022-claim-continuously-per-slot.md) (claiming is continuous per worker slot instead of poll-discrete, and `worker.idle` is a whole-worker condition)

## Context

ADR-0007 defines the high-level `defineQueue`, `defineJob`, and `Qffect`
API. This decision records the first runnable queue runtime slice, which
proves that shape with real enqueueing, validation, worker events, and tracing
while keeping durable persistence decisions open.

The first implementation must stay single-process and non-durable. It should
still keep storage behind a port so PostgreSQL or other adapters can
replace the in-memory store without changing job definitions or worker code.

## Decision

Add a `qffect` package that exports the high-level API from ADR-0007:

- `defineQueue` for queue definitions.
- `defineJob` for Schema-backed job definitions.
- `Qffect` as an Effect service with `enqueue`, `processJobs`, and
  `runWorker`.
- typed queue errors, `JobId`, `EnqueueResult`, `WorkerEvent`, and
  `JobFailure`.

Add `qffect/memory` as the first storage adapter. `QffectStorageMemory`
stores job records, idempotency indexes, and state transitions in
process-local state owned by the layer. It requires no configuration.

`Qffect.layer({ jobs, queues })` owns the job registry, input validation, ID
generation, tracing spans, and worker orchestration. It depends only on the
`QffectStorage` port and exposes the default `QffectIdGenerator`; callers can
override that service in the consuming fiber or application layer. Storage
adapters implement the storage port and do not receive job handlers or runtime
control.

The initial runtime supports:

- Schema validation before enqueueing; storage persists the input's _encoded_
  form, and workers decode it back through the job's codec before running.
- queue and job definition validation when the layer is built, failing with a
  typed error instead of silently reinterpreting invalid configuration.
- generated job IDs, with a `DateTime.now`-driven ULID wrapper as the default
  generator.
- a plain `JobId = string` boundary, with storage adapters owning any compact
  encoding they need.
- enqueue delay.
- scoped idempotency by `jobName` plus `idempotency.key`.
- a polling `processJobs` stream of worker events; each poll claims up to the
  worker's concurrency and a job's events surface as soon as that job settles.
- a `runWorker` helper that drains that stream until interrupted.
- guaranteed claim settlement: job execution is interruptible, but the storage
  write that settles a claim (complete, retry, fail, or release) is not, so an
  interrupted worker returns its claims to `queued` without consuming attempts
  instead of leaking `running` records that hold queue capacity.
- queue-level durable concurrency caps within the in-memory process.
- local worker concurrency caps for one Node.js process.
- typed failure events for expected failures, defects, and interruptions; a
  claimed record whose job is outside this worker's registry is released and
  emitted as `job.lost` with reason `unknown-job`, so a better-matched worker
  can claim it.
- Effect spans around enqueue, claim, run, retry, completion, and failure.

The first memory runtime intentionally keeps retry scheduling minimal. It
tracks attempt counts, honors fixed `RetryPolicy.delay` values, and emits
retry events when a queue or job allows more than one attempt. Retries follow
Effect's retry doctrine: only expected (typed) failures are retried — a defect
fails the job immediately regardless of remaining attempts, and an
interruption releases the claim without consuming one. Full `Schedule`
interpretation and durable retry backoff are deferred to a later runtime
decision.

Add an example PDF download workload whose job definition lives in
`packages/examples/src/jobs/download-arxiv-pdf.ts`. The runnable script in
`packages/examples/src/index.ts` imports that job, accepts an arXiv abstract
URL, derives the PDF URL, downloads it with `fetch`, writes the file under
`packages/examples/pdf`, and logs lifecycle events. The job's expected URL,
download, and write failures are Schema-backed tagged errors. The example
wires OTLP/HTTP telemetry at the entrypoint so qffect core stays exporter
agnostic.

## Consequences

The in-memory adapter is useful for tests, examples, and local development, but
it is not durable and cannot coordinate work across processes.

The storage port gives future durable adapters a narrow replacement point.
[ADR-0010](./ADR-0010-productionize-storage-with-postgresql.md) makes
PostgreSQL the first production target and explicitly defers SQLite. Durable
adapters should expose configured layers such as
`QffectStoragePostgres.layerConfig(config)` without changing application job
definitions or workers.

The PDF integration test uses the live arXiv network by default. That makes the
example realistic, but the test can fail when the network or arXiv is
unavailable.
