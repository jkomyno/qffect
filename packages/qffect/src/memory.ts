import { DateTime, Effect, Layer } from 'effect'
import { QffectStorageError } from './errors'
import type { EnqueueResult, JobId } from './model'
import {
  QffectStorage,
  type ClaimStorageRequest,
  type EnqueueStorageRequest,
  type RetryStorageRequest,
  type StoredJobRecord,
} from './storage'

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
      operation: string,
      jobId: JobId,
      update: (record: StoredJobRecord) => StoredJobRecord,
    ): Effect.Effect<void, QffectStorageError> =>
      Effect.suspend(() => {
        const record = records.get(jobId)
        if (!record) {
          return Effect.fail(new QffectStorageError({ operation, message: `Unknown job ${jobId}` }))
        }
        records.set(jobId, update(record))
        return Effect.void
      })

    return QffectStorage.of({
      enqueue: Effect.fn('QffectStorageMemory.enqueue')(({ record }: EnqueueStorageRequest) =>
        Effect.sync((): EnqueueResult => {
          const key = record.idempotencyKey
          if (key !== undefined) {
            const existing = idempotency.get(record.jobName)?.get(key)
            if (existing !== undefined) {
              return { jobId: existing, outcome: 'idempotent' }
            }
            const keys = idempotency.get(record.jobName) ?? new Map<string, JobId>()
            keys.set(key, record.jobId)
            idempotency.set(record.jobName, keys)
          }
          records.set(record.jobId, record)
          return { jobId: record.jobId, outcome: 'enqueued' }
        }),
      ),
      claim: Effect.fn('QffectStorageMemory.claim')((request: ClaimStorageRequest) =>
        Effect.sync((): StoredJobRecord | undefined => {
          // Remaining claimable slots per requested queue, after running jobs.
          const capacity = new Map(request.queues.map((queue) => [queue.name, queue.concurrency] as const))
          for (const record of records.values()) {
            if (record.state === 'running' && capacity.has(record.queueName)) {
              capacity.set(record.queueName, (capacity.get(record.queueName) ?? 0) - 1)
            }
          }

          for (const record of records.values()) {
            if (record.state !== 'queued') {
              continue
            }
            const remaining = capacity.get(record.queueName)
            if (remaining === undefined || remaining <= 0) {
              continue
            }
            if (DateTime.Order(record.runAt, request.now) > 0) {
              continue
            }
            const claimed: StoredJobRecord = { ...record, state: 'running' }
            records.set(claimed.jobId, claimed)
            return claimed
          }

          return undefined
        }),
      ),
      complete: Effect.fn('QffectStorageMemory.complete')((jobId: JobId) =>
        transition('complete', jobId, (record) => ({
          ...record,
          state: 'completed',
        })),
      ),
      retry: Effect.fn('QffectStorageMemory.retry')((jobId: JobId, retry: RetryStorageRequest) =>
        transition('retry', jobId, (record) => ({
          ...record,
          state: 'queued',
          attempt: retry.attempt,
          runAt: retry.runAt,
        })),
      ),
      fail: Effect.fn('QffectStorageMemory.fail')((jobId: JobId, failure) =>
        transition('fail', jobId, (record) => ({
          ...record,
          state: 'failed',
          failure,
        })),
      ),
      release: Effect.fn('QffectStorageMemory.release')((jobId: JobId) =>
        transition('release', jobId, (record) => ({
          ...record,
          state: 'queued',
        })),
      ),
    })
  }),
)
