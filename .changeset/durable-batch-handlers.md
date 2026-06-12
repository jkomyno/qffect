---
'qffect': minor
---

**Feature:** durable batch handlers. `defineBatchHandler(job, { maxSize }, run)` binds a job contract to a `run` that receives a whole group of claimed records — for side effects that are naturally batch-shaped, like one embedding request or one bulk insert. The decision is recorded in [ADR-0020](https://github.com/jkomyno/qffect/blob/main/docs/adrs/ADR-0020-add-durable-batch-handlers.md).

Durability stays per record: each job keeps its own lease, retry policy snapshot, attempt counter, idempotency key, and lifecycle events. Producers enqueue individual jobs; the worker groups up to `maxSize` claimed records per handler call (size-triggered per poll, never waiting to fill a batch) and the handler reports one Effect `Result` per item, so every record settles independently — completed, retried, or failed. A handler-level expected failure reaches every record in the call; a defect, or a malformed result set (missing, duplicate, unknown, or non-`Result` entries), fails every record terminally. If any heartbeat in a running call reports a stale claim, the whole call is treated as lost: the handler is interrupted, still-owned records are released, and every record surfaces as `job.lost`. Concurrency stays counted in records — a batch of 20 jobs consumes 20 queue and worker slots.

A worker registers exactly one handler per job — individual or batch; `processJobs`/`runWorker` accept both shapes and batch handler requirements surface on the worker stream's `R` exactly like individual ones.

**Breaking:** the storage port's claim operation is now batch-shaped. `claimBatch` replaces `claim`: it atomically selects up to `maxCount` claimable records across the requested queues, subject to each queue's remaining durable capacity, and flips them to `running` under one lease token. The runtime issues one `claimBatch` per poll instead of looping a single-record claim, which also makes polling one storage round trip for every worker.

Migration for custom adapters and direct port callers:

- Implement `claimBatch(request: ClaimBatchStorageRequest): Effect<readonly ClaimedJobRecord[], QffectStorageError>` instead of `claim`. `ClaimBatchStorageRequest` is the former `ClaimStorageRequest` plus `maxCount`; settlement stays token-conditional per record, and expired `running` records with exhausted attempts are still failed at claim time.
- Callers that want one record pass `maxCount: 1` and read the first array element.
