import { DateTime, Effect, Layer, Order } from 'effect'
import { QffectStorageError } from './errors'
import type { EnqueueResult, JobFailure, JobId } from './model'
import {
  QffectStorage,
  type ClaimedJobRecord,
  type ClaimTransitionResult,
  type ClaimStorageRequest,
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

interface TerminalRecord {
  readonly record: StoredJobRecord
  readonly terminalAt: DateTime.Utc
}

// Terminal records oldest-first by terminal timestamp, across all job names;
// jobId breaks ties deterministically.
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
        records.set(claim.jobId, update(record))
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
          records.set(record.jobId, record)
          return Effect.succeed({ jobId: record.jobId, outcome: 'enqueued' })
        }),
      ),
      claim: Effect.fn('QffectStorageMemory.claim')((request: ClaimStorageRequest) =>
        Effect.sync((): ClaimedJobRecord | undefined => {
          // Remaining claimable slots per requested queue, after running jobs.
          const capacity = new Map(request.queues.map((queue) => [queue.name, queue.concurrency] as const))
          for (const record of records.values()) {
            if (record.state === 'running' && hasActiveLease(record, request.now) && capacity.has(record.queueName)) {
              capacity.set(record.queueName, (capacity.get(record.queueName) ?? 0) - 1)
            }
          }

          for (const record of records.values()) {
            const remaining = capacity.get(record.queueName)
            if (remaining === undefined || remaining <= 0) {
              continue
            }
            if (!isClaimable(record, request.now)) {
              continue
            }
            if (record.state === 'running' && record.attempt >= record.maxAttempts) {
              records.set(record.jobId, {
                ...clearClaim(record),
                state: 'failed',
                failedAt: request.now,
                failure: expiredLeaseFailure,
              })
              continue
            }
            const { failure: _failure, ...claimable } = record
            const claimed: ClaimedJobRecord = {
              ...claimable,
              state: 'running',
              attempt: record.state === 'running' ? record.attempt + 1 : record.attempt,
              workerId: request.workerId,
              leaseToken: request.leaseToken,
              leaseExpiresAt: request.leaseExpiresAt,
              lastHeartbeatAt: request.now,
            }
            records.set(claimed.jobId, claimed)
            return claimed
          }

          return undefined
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

          const pruneState = (state: 'completed' | 'failed', bounds: TerminalStatePruneRequest): number => {
            if (bounds.before === undefined && bounds.maxCount === undefined) {
              return 0
            }
            const terminal = [...records.values()]
              .flatMap((record) => {
                const terminalAt = state === 'completed' ? record.completedAt : record.failedAt
                return record.state === state && terminalAt !== undefined ? [{ record, terminalAt }] : []
              })
              .toSorted(oldestTerminalFirst)

            // Both bounds evict oldest-first from this ordering, so a pass
            // always deletes a prefix of it: every record strictly before the
            // age cutoff, or however many the count backstop must shed —
            // whichever prefix is longer, capped at the batch limit.
            const before = bounds.before
            const firstRetainedByAge =
              before === undefined ? 0 : terminal.findIndex(({ terminalAt }) => DateTime.Order(terminalAt, before) >= 0)
            const ageVictims = firstRetainedByAge === -1 ? terminal.length : firstRetainedByAge
            const countVictims = bounds.maxCount === undefined ? 0 : Math.max(0, terminal.length - bounds.maxCount)
            const victims = terminal.slice(0, Math.min(request.batchLimit, Math.max(ageVictims, countVictims)))
            for (const { record } of victims) {
              deleteRecord(record)
            }
            return victims.length
          }

          return {
            deletedCompleted: pruneState('completed', request.completed),
            deletedFailed: pruneState('failed', request.failed),
          }
        }),
      ),
    })
  }),
)
