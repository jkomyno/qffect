import { DateTime, Effect, Layer, Order } from 'effect'
import { QffectStorageError } from './errors'
import type { EnqueueResult, JobFailure, JobId } from './model'
import {
  QffectStorage,
  type ClaimBatchStorageRequest,
  type ClaimedJobRecord,
  type ClaimTransitionResult,
  type CompleteStorageRequest,
  type EnqueueStorageRequest,
  type FailStorageRequest,
  type HeartbeatStorageRequest,
  type JobClaim,
  type PruneStorageRequest,
  type PruneStorageResult,
  type ReleaseStorageRequest,
  type RetryStorageRequest,
  type StoredJobRecord,
  type TerminalStatePruneRequest,
} from './storage'
import { BinaryHeap, minBinaryHeap } from './util/heap'

const clearClaim = (record: StoredJobRecord): StoredJobRecord => {
  const {
    lastHeartbeatAt: _lastHeartbeatAt,
    leaseExpiresAt: _leaseExpiresAt,
    leaseToken: _leaseToken,
    workerId: _workerId,
    ...rest
  } = record
  return rest
}

const hasActiveLease = (record: StoredJobRecord, now: DateTime.Utc): boolean =>
  record.leaseExpiresAt !== undefined && DateTime.Order(record.leaseExpiresAt, now) > 0

const isClaimable = (record: StoredJobRecord, now: DateTime.Utc): boolean =>
  (record.state === 'queued' && DateTime.Order(record.runAt, now) <= 0) ||
  (record.state === 'running' && !hasActiveLease(record, now))

const expiredLeaseFailure: JobFailure = {
  kind: 'interrupted',
  message: 'Lease expired before the job settled',
}

/**
 * A record in a terminal state (`completed` / `failed` — see
 * `StoredJobState` in storage.ts) paired with the timestamp it settled
 * there, the key the retention index orders by.
 */
interface TerminalRecord {
  readonly record: StoredJobRecord
  readonly terminalAt: DateTime.Utc
}

// Terminal records oldest-first by terminal timestamp — the record that
// settled longest ago is the next eviction candidate — across all job
// names; jobId breaks ties deterministically.
const oldestTerminalFirst: Order.Order<TerminalRecord> = Order.combine(
  Order.mapInput(DateTime.Order, (entry: TerminalRecord) => entry.terminalAt),
  Order.mapInput(Order.String, (entry: TerminalRecord) => entry.record.jobId),
)

/**
 * In-memory storage adapter for tests, demos, and local development.
 *
 * State is process-local and owned by the layer. Every operation is a single
 * synchronous step (`Effect.sync` / `Effect.suspend`), so operations never
 * interleave mid-update and no extra locking is needed.
 */
export const QffectStorageMemory: Layer.Layer<QffectStorage> = Layer.effect(
  QffectStorage,
  Effect.sync(() => {
    // Map iteration preserves insertion order, which doubles as FIFO claim order.
    const records = new Map<JobId, StoredJobRecord>()
    // jobName -> idempotency key -> jobId, so keys are scoped per job name.
    const idempotency = new Map<string, Map<string, JobId>>()
    // Per-state retention index with the oldest terminal record at the root —
    // the in-memory analogue of the PostgreSQL partial retention indexes.
    // Terminal records are insert-only (their only exit is pruning), so the
    // heaps never hold stale entries: settlement pushes, pruning pops.
    const terminalIndex = {
      completed: minBinaryHeap<TerminalRecord>(oldestTerminalFirst),
      failed: minBinaryHeap<TerminalRecord>(oldestTerminalFirst),
    }

    // The single write path for records: any transition that lands in a
    // terminal state is indexed here, so no caller can forget to.
    const setRecord = (record: StoredJobRecord): void => {
      records.set(record.jobId, record)
      if (record.state === 'completed' && record.completedAt !== undefined) {
        terminalIndex.completed.push({ record, terminalAt: record.completedAt })
      } else if (record.state === 'failed' && record.failedAt !== undefined) {
        terminalIndex.failed.push({ record, terminalAt: record.failedAt })
      }
    }

    const transition = (
      _operation: string,
      claim: JobClaim,
      validAt: DateTime.Utc,
      update: (record: StoredJobRecord) => StoredJobRecord,
    ): Effect.Effect<ClaimTransitionResult, QffectStorageError> =>
      Effect.suspend(() => {
        const record = records.get(claim.jobId)
        if (!record) {
          return Effect.succeed('stale')
        }
        if (
          record.state !== 'running' ||
          record.workerId !== claim.workerId ||
          record.leaseToken !== claim.leaseToken ||
          !hasActiveLease(record, validAt)
        ) {
          return Effect.succeed('stale')
        }
        setRecord(update(record))
        return Effect.succeed('applied')
      })

    return QffectStorage.of({
      enqueue: Effect.fn('QffectStorageMemory.enqueue')(({ record }: EnqueueStorageRequest) =>
        Effect.suspend((): Effect.Effect<EnqueueResult, QffectStorageError> => {
          const key = record.idempotencyKey
          if (key !== undefined) {
            const existing = idempotency.get(record.jobName)?.get(key)
            if (existing !== undefined) {
              return Effect.succeed({ jobId: existing, outcome: 'idempotent' })
            }
          }

          if (records.has(record.jobId)) {
            return Effect.fail(
              new QffectStorageError({
                operation: 'enqueue',
                message: `Duplicate job id ${record.jobId}`,
              }),
            )
          }

          if (key !== undefined) {
            const keys = idempotency.get(record.jobName) ?? new Map<string, JobId>()
            keys.set(key, record.jobId)
            idempotency.set(record.jobName, keys)
          }
          setRecord(record)
          return Effect.succeed({ jobId: record.jobId, outcome: 'enqueued' })
        }),
      ),
      claimBatch: Effect.fn('QffectStorageMemory.claimBatch')((request: ClaimBatchStorageRequest) =>
        Effect.sync((): readonly ClaimedJobRecord[] => {
          // Remaining claimable slots per requested queue, after running jobs.
          const capacity = new Map(request.queues.map((queue) => [queue.name, queue.concurrency] as const))
          for (const record of records.values()) {
            if (record.state === 'running' && hasActiveLease(record, request.now) && capacity.has(record.queueName)) {
              capacity.set(record.queueName, (capacity.get(record.queueName) ?? 0) - 1)
            }
          }

          const claimed: ClaimedJobRecord[] = []
          for (const record of records.values()) {
            if (claimed.length >= request.maxCount) {
              break
            }
            const remaining = capacity.get(record.queueName)
            if (remaining === undefined || remaining <= 0) {
              continue
            }
            if (!isClaimable(record, request.now)) {
              continue
            }
            if (record.state === 'running' && record.attempt >= record.maxAttempts) {
              setRecord({
                ...clearClaim(record),
                state: 'failed',
                failedAt: request.now,
                failure: expiredLeaseFailure,
              })
              continue
            }
            const { failure: _failure, ...claimable } = record
            const claimedRecord: ClaimedJobRecord = {
              ...claimable,
              state: 'running',
              attempt: record.state === 'running' ? record.attempt + 1 : record.attempt,
              workerId: request.workerId,
              leaseToken: request.leaseToken,
              leaseExpiresAt: request.leaseExpiresAt,
              lastHeartbeatAt: request.now,
            }
            setRecord(claimedRecord)
            capacity.set(record.queueName, remaining - 1)
            claimed.push(claimedRecord)
          }

          return claimed
        }),
      ),
      heartbeat: Effect.fn('QffectStorageMemory.heartbeat')((request: HeartbeatStorageRequest) =>
        transition('heartbeat', request, request.now, (record) => ({
          ...record,
          workerId: request.workerId,
          leaseToken: request.leaseToken,
          leaseExpiresAt: request.leaseExpiresAt,
          lastHeartbeatAt: request.now,
        })),
      ),
      complete: Effect.fn('QffectStorageMemory.complete')((request: CompleteStorageRequest) =>
        transition('complete', request, request.completedAt, (record) => ({
          ...clearClaim(record),
          state: 'completed',
          completedAt: request.completedAt,
        })),
      ),
      retry: Effect.fn('QffectStorageMemory.retry')((retry: RetryStorageRequest) =>
        transition('retry', retry, retry.retriedAt, (record) => {
          const { failure: _failure, ...retryable } = clearClaim(record)
          return {
            ...retryable,
            state: 'queued',
            attempt: retry.attempt,
            runAt: retry.runAt,
          }
        }),
      ),
      fail: Effect.fn('QffectStorageMemory.fail')((request: FailStorageRequest) =>
        transition('fail', request, request.failedAt, (record) => ({
          ...clearClaim(record),
          state: 'failed',
          failedAt: request.failedAt,
          failure: request.failure,
        })),
      ),
      release: Effect.fn('QffectStorageMemory.release')((request: ReleaseStorageRequest) =>
        transition('release', request, request.releasedAt, (record) => ({
          ...clearClaim(record),
          state: 'queued',
          runAt: request.runAt,
        })),
      ),
      pruneTerminalRecords: Effect.fn('QffectStorageMemory.pruneTerminalRecords')((request: PruneStorageRequest) =>
        Effect.sync((): PruneStorageResult => {
          const deleteRecord = (record: StoredJobRecord): void => {
            records.delete(record.jobId)
            // Deleting a terminal record releases its idempotency key: the
            // dedup contract is "while the original record is retained".
            if (record.idempotencyKey !== undefined) {
              const keys = idempotency.get(record.jobName)
              if (keys?.get(record.idempotencyKey) === record.jobId) {
                keys.delete(record.idempotencyKey)
                if (keys.size === 0) {
                  idempotency.delete(record.jobName)
                }
              }
            }
          }

          // The heap root is always the oldest terminal record, so eviction
          // is one comparison per deletion: pop while the root is older than
          // the age cutoff or the state still exceeds the count backstop,
          // never more than `batchLimit` per state and pass.
          const pruneState = (heap: BinaryHeap<TerminalRecord>, bounds: TerminalStatePruneRequest): number => {
            let deleted = 0
            while (deleted < request.batchLimit && !heap.isEmpty()) {
              const oldest = heap.peek()
              const beyondAge = bounds.before !== undefined && DateTime.Order(oldest.terminalAt, bounds.before) < 0
              const beyondCount = bounds.maxCount !== undefined && heap.size > bounds.maxCount
              if (!beyondAge && !beyondCount) {
                break
              }
              heap.pop()
              deleteRecord(oldest.record)
              deleted += 1
            }
            return deleted
          }

          return {
            deletedCompleted: pruneState(terminalIndex.completed, request.completed),
            deletedFailed: pruneState(terminalIndex.failed, request.failed),
          }
        }),
      ),
    })
  }),
)
