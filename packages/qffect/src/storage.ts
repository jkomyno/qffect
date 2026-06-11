import { Context, DateTime, Effect } from 'effect'
import type { QffectStorageError } from './errors'
import type { EnqueueResult, JobFailure, JobId } from './model'

export type StoredJobState = 'queued' | 'running' | 'completed' | 'failed'

export interface JobClaim {
  readonly jobId: JobId
  readonly workerId: string
  readonly leaseToken: string
}

export type ClaimTransitionResult = 'applied' | 'stale'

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
  readonly completedAt?: DateTime.Utc
  readonly failedAt?: DateTime.Utc
  readonly workerId?: string
  readonly leaseToken?: string
  readonly leaseExpiresAt?: DateTime.Utc
  readonly lastHeartbeatAt?: DateTime.Utc
}

export interface ClaimedJobRecord extends StoredJobRecord {
  readonly state: 'running'
  readonly workerId: string
  readonly leaseToken: string
  readonly leaseExpiresAt: DateTime.Utc
  readonly lastHeartbeatAt: DateTime.Utc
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
  readonly workerId: string
  readonly leaseToken: string
  readonly leaseExpiresAt: DateTime.Utc
}

export interface CompleteStorageRequest extends JobClaim {
  readonly completedAt: DateTime.Utc
}

export interface RetryStorageRequest extends JobClaim {
  readonly retriedAt: DateTime.Utc
  /** The attempt number the next run will carry (runtime-computed). */
  readonly attempt: number
  /** When the retried job becomes due again. */
  readonly runAt: DateTime.Utc
}

export interface FailStorageRequest extends JobClaim {
  readonly failedAt: DateTime.Utc
  readonly failure: JobFailure
}

export interface ReleaseStorageRequest extends JobClaim {
  readonly releasedAt: DateTime.Utc
  /** When the released job becomes claimable again. */
  readonly runAt: DateTime.Utc
}

export interface HeartbeatStorageRequest extends JobClaim {
  readonly now: DateTime.Utc
  readonly leaseExpiresAt: DateTime.Utc
}

/**
 * Storage port for queue adapters. The runtime owns all state-transition
 * decisions; adapters only persist the transitions described on each method.
 */
export interface QffectStorageService {
  /**
   * Inserts a `queued` record. When the record carries an `idempotencyKey`
   * already known for the same `jobName`, it inserts nothing and reports the
   * existing job instead. Idempotency keys are scoped per job name.
   */
  readonly enqueue: (request: EnqueueStorageRequest) => Effect.Effect<EnqueueResult, QffectStorageError>
  /**
   * Atomically selects one `queued` record that is due (`runAt <= now`) on a
   * requested queue with free capacity, or one `running` record whose lease
   * expired, flips it to `running` under the supplied lease token, and returns
   * it. Returns `undefined` when nothing is claimable.
   */
  readonly claim: (request: ClaimStorageRequest) => Effect.Effect<ClaimedJobRecord | undefined, QffectStorageError>
  /** Extends a `running` record's lease, conditional on the current lease token. */
  readonly heartbeat: (request: HeartbeatStorageRequest) => Effect.Effect<ClaimTransitionResult, QffectStorageError>
  /** Transitions a `running` record to `completed`, conditional on the current lease token. */
  readonly complete: (request: CompleteStorageRequest) => Effect.Effect<ClaimTransitionResult, QffectStorageError>
  /**
   * Transitions a `running` record back to `queued` with the given attempt
   * number and due time, conditional on the current lease token.
   */
  readonly retry: (request: RetryStorageRequest) => Effect.Effect<ClaimTransitionResult, QffectStorageError>
  /** Transitions a `running` record to `failed`, persisting the failure, conditional on the current lease token. */
  readonly fail: (request: FailStorageRequest) => Effect.Effect<ClaimTransitionResult, QffectStorageError>
  /**
   * Transitions a `running` record back to `queued` without consuming an
   * attempt. The runtime calls this when a worker is interrupted before the
   * job settles, or when it finds a claim for a job this worker does not know
   * how to run, so the claim does not hold queue capacity forever. The write is
   * conditional on the current lease token; the runtime owns the next due time.
   */
  readonly release: (request: ReleaseStorageRequest) => Effect.Effect<ClaimTransitionResult, QffectStorageError>
}

/**
 * Context tag for the storage port. Built-in layers: `QffectStorageMemory`
 * (`qffect/memory`) and `QffectStoragePostgres` (`qffect/postgres`); custom
 * adapters implement `QffectStorageService`.
 */
export class QffectStorage extends Context.Service<QffectStorage, QffectStorageService>()('qffect/QffectStorage') {}
