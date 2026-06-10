import { Context, DateTime, Effect } from 'effect'
import type { QffectStorageError } from './errors'
import type { EnqueueResult, JobFailure, JobId } from './model'

export type StoredJobState = 'queued' | 'running' | 'completed' | 'failed'

export interface StoredJobRecord {
  readonly jobId: JobId
  readonly jobName: string
  readonly queueName: string
  /** The job input in its *encoded* (serializable) form, as produced by the job's codec. */
  readonly input: unknown
  readonly state: StoredJobState
  readonly attempt: number
  readonly maxAttempts: number
  readonly enqueuedAt: DateTime.Utc
  readonly runAt: DateTime.Utc
  readonly idempotencyKey?: string
  readonly failure?: JobFailure
}

export interface EnqueueStorageRequest {
  readonly record: StoredJobRecord
}

export interface QueueClaimPolicy {
  readonly name: string
  /** Maximum number of `running` records the queue may have across all workers. */
  readonly concurrency: number
}

export interface ClaimStorageRequest {
  readonly queues: readonly QueueClaimPolicy[]
  readonly now: DateTime.Utc
}

export interface RetryStorageRequest {
  /** The attempt number the next run will carry (runtime-computed). */
  readonly attempt: number
  /** When the retried job becomes due again. */
  readonly runAt: DateTime.Utc
}

/**
 * Storage port for queue adapters. The runtime owns all state-transition
 * decisions; adapters only persist the transitions described on each method.
 */
export interface QffectStorageService {
  /**
   * Inserts a `queued` record, or — when the record carries an
   * `idempotencyKey` already known for the same `jobName` — inserts nothing
   * and reports the existing job. Idempotency keys are scoped per job name.
   */
  readonly enqueue: (request: EnqueueStorageRequest) => Effect.Effect<EnqueueResult, QffectStorageError>
  /**
   * Atomically selects one `queued` record that is due (`runAt <= now`) on a
   * requested queue with free capacity, flips it to `running`, and returns
   * it. Returns `undefined` when nothing is claimable.
   */
  readonly claim: (request: ClaimStorageRequest) => Effect.Effect<StoredJobRecord | undefined, QffectStorageError>
  /** Transitions a `running` record to `completed`. */
  readonly complete: (jobId: JobId) => Effect.Effect<void, QffectStorageError>
  /** Transitions a `running` record back to `queued` with the given attempt number and due time. */
  readonly retry: (jobId: JobId, retry: RetryStorageRequest) => Effect.Effect<void, QffectStorageError>
  /** Transitions a `running` record to `failed`, persisting the failure. */
  readonly fail: (jobId: JobId, failure: JobFailure) => Effect.Effect<void, QffectStorageError>
  /**
   * Transitions a `running` record back to `queued` without consuming an
   * attempt. The runtime calls this when a worker is interrupted before the
   * job settles, so the claim does not hold queue capacity forever.
   */
  readonly release: (jobId: JobId) => Effect.Effect<void, QffectStorageError>
}

export class QffectStorage extends Context.Service<QffectStorage, QffectStorageService>()('qffect/QffectStorage') {}
