# ADR-0020: Add durable batch handlers

- Date: 2026-06-12
- Status: Accepted, amended by [ADR-0021](./ADR-0021-own-worker-settlement-fibers.md) (execution units run in worker-owned fibers drained on interruption, not `Stream.mapEffect` forks) and [ADR-0022](./ADR-0022-claim-continuously-per-slot.md) (batch groups are sized by demand-sized claims, and slot accounting is the weighted, counted-in-records form this ADR predicted)
- Amends: [ADR-0007](./ADR-0007-define-high-level-effect-api.md), [ADR-0008](./ADR-0008-design-minimal-in-memory-queue.md), [ADR-0010](./ADR-0010-productionize-storage-with-postgresql.md), [ADR-0016](./ADR-0016-split-job-contracts-from-handlers.md)

## Context

qffect currently claims individual records and runs individual handlers. The
worker polls storage, loops through `storage.claim` until it has at most the
worker's local concurrency, then runs those records concurrently. That shape
keeps the memory footprint bounded by worker concurrency and gives every job
its own idempotency key, retry policy snapshot, lease, heartbeat, settlement,
and worker event sequence.

That is the right atomic durability model, but it is not enough for workloads
whose natural side-effect boundary is a batch: embedding requests, vector
upserts, bulk database writes, notification provider calls, search indexing, or
document chunk ingestion. For those jobs, running one handler per record either
turns one external batch operation into many small calls or forces users to
encode a batch as one job payload. The second workaround is worse: one array
payload collapses many logical jobs into one retry, one lease, one idempotency
key, and one failure record. A single bad item can poison the whole group, and a
single successful item cannot be completed independently.

The root cause is a missing execution shape. qffect already separates durable
job contracts from handlers through ADR-0016, but it has only one handler
variant: `JobHandler.run(args)`. The storage port also exposes only a single
claim operation, so the runtime synthesizes a worker-sized claim set with a
loop. That loop proves correctness, but it gives storage no chance to claim a
batch as one transaction and gives handlers no chance to observe the batch as a
batch.

Effect v4 streams have the primitives one might reach for here:
`Stream.grouped(n)` and `Stream.groupedWithin(n, duration)` emit plain
(non-empty) arrays, not `Chunk`s. However, applying those operators after
`processJobs` would only batch worker events, after qffect has already claimed
and run the jobs. Applying a timed grouping window after claims would also
spend lease time waiting for a fuller group. Batching has to enter before
handler execution, with storage and lease semantics still explicit.

## Decision

Keep one persisted qffect record per logical job. Add batching as a worker-side
handler variant over those individual records, not as a new "array job" payload
type.

### The batch handler contract

The public contract grows a batch handler helper alongside `defineHandler`:

```ts
export interface BatchHandlerOptions {
  /** Maximum number of records one handler call receives. A positive integer. */
  readonly maxSize: number
}

export interface BatchJobItem<Input> {
  readonly input: Input
  readonly ctx: JobContext
}

export interface BatchJobRunArgs<Input> {
  readonly items: Arr.NonEmptyReadonlyArray<BatchJobItem<Input>>
}

export interface BatchJobResult<Error> {
  readonly jobId: JobId
  readonly result: Result.Result<void, Error>
}

export interface BatchJobHandler<Name extends string = string, Input = unknown, Error = never, Requirements = never> {
  readonly job: JobDefinition<Name, Input>
  readonly batch: BatchHandlerOptions
  readonly run: (args: BatchJobRunArgs<Input>) => Effect.Effect<readonly BatchJobResult<Error>[], Error, Requirements>
}

export declare const defineBatchHandler: <const Name extends string, Input, Error = never, Requirements = never>(
  job: JobDefinition<Name, Input>,
  options: BatchHandlerOptions,
  run: (args: BatchJobRunArgs<Input>) => Effect.Effect<readonly BatchJobResult<Error>[], Error, Requirements>,
) => BatchJobHandler<Name, Input, Error, Requirements>
```

`defineBatchHandler(job, options, run)` produces a `BatchJobHandler` —
`{ job, batch, run }` — mirroring how `defineHandler(job, run)` produces a
`JobHandler`. The contract keeps these properties:

- a batch handler binds to one `JobDefinition`, just like an individual
  handler, and the type-erased `AnyBatchJobHandler` mirrors `AnyJobHandler`;
  the worker entrypoints accept `AnyWorkerHandler`, the union of both;
- `batch.maxSize` is a positive integer, validated at worker startup before
  the first claim (an `InvalidDefinitionError`, like every other handler-shape
  issue);
- a batch never mixes different job names or different input codecs;
- the handler's requirements flow through `processJobs` and `runWorker` in the
  same generic method position ADR-0016 introduced for individual handlers;
- `items` is a `NonEmptyReadonlyArray`: the runtime never calls a batch
  handler with zero items;
- returned item results use Effect v4 `Result`, not `Either`;
- the runtime validates that the returned result set names exactly the decoded
  items it passed to the handler.

A worker must provide exactly one handler for every registered job on the
selected queues: either an individual handler or a batch handler. Providing both
for the same job is a configuration error (the existing duplicate-handler
check). Providing neither stays the startup-time coverage error from ADR-0016.
Deployment skew remains a per-record condition: if shared storage contains a
job name outside this runtime's registry, the runtime releases the claim and
emits `job.lost` with `reason: 'unknown-job'`.

Queue concurrency and worker concurrency remain measured in jobs, not batches.
A batch of 20 jobs consumes 20 queue slots and 20 local worker slots. The batch
is an execution shape, not a way to bypass durable capacity.

### The storage port claims batches

`claimBatch` replaces `claim` on the storage port. The port keeps exactly one
claim operation; a second single-record method that "must delegate" to the
batch one would be two claim paths per adapter — a drift bug class, not a
convenience. Callers that want one record pass `maxCount: 1`.

```ts
export interface ClaimBatchStorageRequest {
  readonly queues: readonly QueueClaimPolicy[]
  readonly now: DateTime.Utc
  readonly workerId: string
  readonly leaseToken: string
  readonly leaseExpiresAt: DateTime.Utc
  /** Maximum number of records to claim across all requested queues. A positive integer. */
  readonly maxCount: number
}

export interface QffectStorageService {
  readonly claimBatch: (
    request: ClaimBatchStorageRequest,
  ) => Effect.Effect<readonly ClaimedJobRecord[], QffectStorageError>
}
```

`claimBatch` atomically selects up to `maxCount` due or expired records across
the requested queues, subject to each queue's durable capacity. Each returned
record is `running`, carries the worker id, carries a lease token, and keeps the
same token-conditional settlement contract ADR-0010 requires. One lease token
covers all rows returned by one claim batch — the runtime generates one token
per poll — because settlement still matches by `jobId`, `workerId`, and
`leaseToken`; implementations may generate distinct tokens per row later if a
concrete need appears.

The in-memory adapter implements `claimBatch` as one synchronous state
transition. It computes remaining queue capacity once, scans claimable records
in the adapter's established order, decrements capacity per claim, updates each
claimed record through the single record write path, and returns the claimed
records. It must not add a secondary index that can drift from the source map.

The PostgreSQL adapter implements `claimBatch` as one transaction. It keeps the
claim transaction whole because queue locking, capacity checks, row locking with
`FOR UPDATE SKIP LOCKED`, expired-lease handling, and `running` updates are one
correctness boundary. The transaction must:

- acquire queue advisory locks in stable queue-name order;
- compute remaining durable capacity per requested queue using active leases;
- skip queues with no free capacity;
- select due `queued` rows and expired `running` rows with
  `FOR UPDATE SKIP LOCKED`, bounded by the remaining capacity and `maxCount`;
- fail expired `running` rows that have exhausted their attempts, as the
  previous single-claim path did, without letting them consume capacity;
- update claimed rows to `running` with the supplied worker identity, lease
  token, lease expiry, and heartbeat timestamp;
- return only qffect-owned `ClaimedJobRecord` values and `QffectStorageError`
  failures.

The first version is size-triggered, not time-window-triggered. It runs whatever
records storage returned for that poll, even when the final group is smaller
than `maxSize`. Do not wait after claiming just to fill a batch. A future
pre-claim coalescing policy may use `Stream.groupedWithin` or a storage-side
peek/count operation, but it must not hold leases while waiting for more work.

### Worker scheduling

Each poll issues one `claimBatch` with `maxCount` equal to the worker's local
concurrency, then partitions the claimed records into execution units:

- a record whose handler is individual is a unit of one;
- records whose handler is a batch handler are grouped by job name in claim
  order and chunked into groups of at most `maxSize`;
- a record with no handler in this worker's registry is the existing
  `unknown-job` release unit.

All units from one poll run concurrently. Because the poll claimed at most
`concurrency` records and units never share records, the records in flight can
never exceed the worker concurrency — the guarantee is counted in records, not
handler calls. If qffect later moves to continuous per-slot claiming, it will
need weighted permits so a batch of `n` records consumes `n` local slots.

### The batch lifecycle

Batch execution follows the existing job lifecycle, per item:

1. emit `job.claimed` for each claimed record;
2. emit `job.started` for each claimed record — including records whose input
   later fails to decode, exactly like the individual path;
3. decode each record's encoded input through that job's `Schema` codec;
4. settle decode failures through the existing expected-failure path — retry
   or terminal failure per the record's persisted policy snapshot — without
   passing them to the batch handler;
5. pass only decoded records for the same job name to `run`;
6. heartbeat every record handed to the handler while it runs (decode-failed
   records are already settled by then);
7. settle each returned item result independently: a `Result` success
   completes the record, a `Result` failure goes through the same
   expected-failure settlement as an individual job error (retry, permanent
   failure, attempt exhaustion);
8. release every still-owned claim if the batch fiber is interrupted, without
   consuming an attempt — matching the individual interrupt path.

If the batch handler effect fails with an expected error, every decoded item in
that handler call receives that expected failure and settles independently
(records may be on different attempt numbers). If it defects, every decoded
item fails terminally as a defect, matching the existing single-job doctrine.

Result validation happens after the handler returns and before any item
settles, so a malformed result set — a missing job id, a duplicate job id, an
unknown job id, or an entry whose `result` is not a `Result` — is treated as a
handler defect for every decoded item in that call. The handler had already
accepted responsibility for the batch and returned a value that qffect cannot
interpret safely.

Heartbeats are conservative. If any heartbeat in a batch returns `stale`, the
runtime treats the whole handler call as claim-lost: it interrupts the handler
effect, attempts to release every record in the call (token-conditional writes
make releasing genuinely-stale records a safe no-op), and emits `job.lost` with
`reason: 'stale-claim'` for every record in the call — released records are
claimable again immediately, and from this worker's perspective the claim group
is equally lost either way. That may stop work that could have completed for
the remaining items, but it preserves the more important invariant: a worker
that has lost part of a batch must not keep applying side effects as if it
still owned the whole group.

Worker events remain per job in the first version. A batch handler emits the
same `job.claimed`, `job.started`, and terminal events that an individual
handler would emit for each record. The batch-level span annotates the batch
size, job name, and queue name, but the event stream stays the stable per-job
inspection surface until a separate querying or metrics decision needs batch
events.

## Alternatives considered

**Encode batches as one job payload.** Rejected. It makes qffect durable at the
wrong level. One record would have to represent many idempotency keys, many
retry outcomes, many failure reasons, and many side-effect results. That is not
a batch of jobs; it is one larger job with application-private structure.

**Batch `WorkerEvent`s after `processJobs`.** Rejected. By the time events reach
the consumer, qffect has already claimed, decoded, run, and settled the work.
Grouping events can make a CLI quieter, but it cannot reduce external calls or
change queue execution semantics.

**Add only `claimBatch` and keep individual handlers.** Rejected as the whole
feature. It is a useful storage improvement, and the runtime should claim in
batches, but it does not let an embedding or bulk-write handler receive a group
of inputs. Users would still have to rebuild batching inside each handler, after
qffect had already modeled the work one item at a time.

**Keep a single-record `claim` next to `claimBatch`.** Rejected. A port method
that must delegate to another is contract noise, and one that need not delegate
is a second claim implementation that can drift from the first. Pre-stable, the
cheaper contract is the smaller one: every caller of the old `claim` passes
`maxCount: 1` and reads the first element.

**Allow mixed-job batches.** Rejected. Mixing job definitions in one handler call
would erase the Schema boundary ADR-0007 put at each job contract, complicate
the handler requirement type, and make retry/failure reporting harder to
inspect. If two job names need one bulk side effect, model that as one job
contract or have application code batch at its own side-effect boundary.

**Wait after claim with `groupedWithin`.** Rejected for the first version.
Effect's timed grouping is useful, but post-claim waiting spends lease time and
can force unnecessary heartbeats before any work has started. Timed coalescing
belongs before claim, or behind a storage operation that can observe due work
without owning it.

**Make batch size a queue property.** Rejected. Queue concurrency is a durable
capacity policy. Batch size is a handler execution policy. Putting both on the
queue would make two workers with different side-effect backends fight over one
global batch size even though they process the same durable job contract.

**A distinct `job.lost` reason for batch-released records.** Rejected. When a
batch aborts on a stale heartbeat, the stale records and the records this
worker released describe the same condition at the granularity that matters to
a consumer: this worker no longer owns the claim and the record will surface
again elsewhere. A third reason value would force every consumer to handle a
variant that carries no actionable difference.

## Consequences

The storage port changes incompatibly: `claim` is gone and `claimBatch` is
required. Built-in adapters, custom adapters, and tests migrate by passing
`maxCount` (1 where one record is wanted) and consuming an array; this is
acceptable before a stable release because batching changes the storage
contract's useful shape, not only runtime plumbing.

The runtime gains a second execution path, but not a second durability model.
Every persisted row still has one attempt counter, one retry policy snapshot,
one lease, one idempotency key, and one terminal state. Batch handlers only
change how decoded records are handed to user code.

Polling gets cheaper for every worker, including ones with only individual
handlers: one storage round trip (and one PostgreSQL transaction) per poll
instead of one per claimed record plus one to learn nothing is left.

The event stream can grow noisier for large batches because it still emits per
record events. That is intentional. Event volume is an observability cost, but
collapsing item events would hide the per-record retry and settlement behavior
qffect is designed to expose.

Tests must cover batch behavior in both storage and runtime:

- `claimBatch` never exceeds durable queue capacity or `maxCount`;
- concurrent PostgreSQL workers do not claim the same row;
- expired leases are reclaimed or failed according to the existing attempt
  rules;
- a partial batch result completes successful items and retries or fails failed
  items;
- a decode failure for one record does not poison decoded records in the same
  claim batch;
- batch interruption releases all still-owned claims;
- a stale heartbeat aborts the batch and emits lost events;
- malformed batch results are recorded as defects;
- handler requirements still surface through `processJobs` and `runWorker`.

Documentation shows batching with a real side-effect boundary — embedding
several chunks in one provider request — in the package README. The example
enqueues individual jobs and batches only in the worker, because that is the
whole point of the decision.

## Links

- [ADR-0007: Define the high-level Effect API](./ADR-0007-define-high-level-effect-api.md)
- [ADR-0008: Design the minimal in-memory queue](./ADR-0008-design-minimal-in-memory-queue.md)
- [ADR-0010: Productionize storage with PostgreSQL](./ADR-0010-productionize-storage-with-postgresql.md)
- [ADR-0016: Split job contracts from handlers so handlers can require services](./ADR-0016-split-job-contracts-from-handlers.md)
