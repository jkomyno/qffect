import { Array as Arr, Context, DateTime, Effect, Order } from 'effect'
import type { QffectStorageError } from './errors'
import type { EnqueueResult, JobFailure, JobId, JobProgress, JobProgressUpdate } from './model'
import type { ResolvedRetryPolicy } from './retry'

/**
 * Lifecycle states of a stored job. `completed` and `failed` are the
 * *terminal* states: a record that reaches one of them never transitions
 * again — nothing claims, retries, or updates it, and its only exit is
 * deletion by retention pruning. Its terminal timestamp (`completedAt` /
 * `failedAt`) records when it settled there.
 */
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
  /** Denormalized from `retryPolicy.attempts` for query and transition convenience. */
  readonly maxAttempts: number
  /**
   * The retry policy snapshot resolved at enqueue time (ADR-0019):
   * qffect-owned, Schema-validated, JSON-serializable data. Workers compute
   * every retry due time from this snapshot, never from the definitions
   * linked when a later attempt fails.
   */
  readonly retryPolicy: ResolvedRetryPolicy
  /**
   * Claim order within the queue, resolved at enqueue time (ADR-0023): a
   * signed 32-bit integer where smaller claims earlier. Claim order within a
   * queue is `(priority, runAt, enqueuedAt, jobId)`, all ascending.
   */
  readonly priority: number
  readonly enqueuedAt: DateTime.Utc
  readonly runAt: DateTime.Utc
  readonly idempotencyKey?: string
  readonly failure?: JobFailure
  readonly completedAt?: DateTime.Utc
  readonly failedAt?: DateTime.Utc
  readonly progress?: JobProgress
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

export interface EnqueueBatchStorageRequest {
  readonly records: Arr.NonEmptyReadonlyArray<StoredJobRecord>
}

export interface QueueClaimPolicy {
  readonly name: string
  /** Maximum number of `running` records the queue may have across all workers. */
  readonly concurrency: number
}

export interface ClaimBatchStorageRequest {
  readonly queues: readonly QueueClaimPolicy[]
  readonly now: DateTime.Utc
  readonly workerId: string
  readonly leaseToken: string
  readonly leaseExpiresAt: DateTime.Utc
  /** Maximum number of records to claim across all requested queues. A positive integer (runtime-validated). */
  readonly maxCount: number
  /**
   * Starvation cutoff (ADR-0027): a claimable record whose `runAt` is at or
   * before this instant has waited past the priority starvation threshold and
   * is claimed before any not-yet-aged record, oldest-`(runAt, enqueuedAt,
   * jobId)`-first; every other record keeps strict `(priority, runAt,
   * enqueuedAt, jobId)` order. Absent — an `'unbounded'` threshold — means no
   * override, exactly the strict priority order ADR-0023 first shipped. The
   * runtime resolves it from `QffectPriorityStarvationThreshold` and `now`, so
   * adapters never read configuration or the clock to decide aging.
   */
  readonly agedBefore?: DateTime.Utc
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

export interface UpdateJobProgressStorageRequest extends JobClaim {
  readonly updatedAt: DateTime.Utc
  readonly progress: JobProgressUpdate
}

/**
 * Retention bounds for one terminal state, already resolved by the runtime —
 * adapters never read configuration or call database-local time functions to
 * decide eligibility.
 */
export interface TerminalStatePruneRequest {
  /** Delete records whose terminal timestamp is strictly before this instant. Absent: no age bound. */
  readonly before?: DateTime.Utc
  /** Keep at most this many records in the state, evicting oldest-first across job names. Absent: no count bound. */
  readonly maxCount?: number
}

export interface PruneStorageRequest {
  readonly completed: TerminalStatePruneRequest
  readonly failed: TerminalStatePruneRequest
  /** Maximum number of records one pass may delete per terminal state, so a pass never monopolizes the database. */
  readonly batchLimit: number
  /** The runtime's current instant, for deterministic tests and consistent event timing. */
  readonly now: DateTime.Utc
}

/** How many records one pruning pass deleted, by terminal state. */
export interface PruneStorageResult {
  readonly deletedCompleted: number
  readonly deletedFailed: number
}

export interface QueueSnapshotSelector {
  readonly queueNames?: readonly string[]
  readonly jobNames?: readonly string[]
}

export interface QueueSnapshotRequest extends QueueSnapshotSelector {
  readonly now: DateTime.Utc
}

/**
 * Sets a queue's durable paused state (ADR-0028). A single boolean keeps pause
 * and resume on one write path, so the control state has exactly one mutator in
 * each adapter and cannot drift.
 */
export interface SetQueuePausedStorageRequest {
  readonly queueName: string
  readonly paused: boolean
  /** When the pause took effect; persisted as `pausedAt`. Ignored when `paused` is false. */
  readonly now: DateTime.Utc
}

export interface QueueSnapshotCounts {
  /**
   * Outstanding work not currently held by a live worker: queued rows plus
   * expired running rows that a later claim can recover.
   */
  readonly backlog: number
  readonly queued: number
  readonly due: number
  readonly delayed: number
  readonly running: number
  readonly activeRunning: number
  readonly expiredRunning: number
  readonly completed: number
  readonly failed: number
  readonly terminal: number
  readonly total: number
}

export interface QueueSnapshotBaseCounts {
  readonly due: number
  readonly delayed: number
  readonly activeRunning: number
  readonly expiredRunning: number
  readonly completed: number
  readonly failed: number
}

export interface RunningJobSnapshot {
  readonly jobId: JobId
  readonly queueName: string
  readonly jobName: string
  readonly attempt: number
  readonly workerId?: string
  readonly leaseExpiresAt?: DateTime.Utc
  readonly lastHeartbeatAt?: DateTime.Utc
  readonly active: boolean
  readonly progress?: JobProgress
}

export interface QueueJobSnapshot {
  readonly queueName: string
  readonly jobName: string
  readonly counts: QueueSnapshotCounts
  /** Earliest `runAt` among queued records in this queue/job group. */
  readonly nextRunAt?: DateTime.Utc
  /** Oldest enqueue time among queued records in this queue/job group. */
  readonly oldestQueuedAt?: DateTime.Utc
  /** Running records in this group, including their active/expired lease status and latest progress payload. */
  readonly runningJobs: readonly RunningJobSnapshot[]
}

export interface QueueSnapshot {
  readonly inspectedAt: DateTime.Utc
  readonly groups: readonly QueueJobSnapshot[]
  readonly totals: QueueSnapshotCounts
  /**
   * The paused queues within the inspected selection (ADR-0028, ADR-0031),
   * sorted by name. A queue-level field, not a flag on each job group, so a
   * paused queue that has fully drained — no queued or running records, hence
   * no group — still reports as paused.
   */
  readonly pausedQueues: readonly PausedQueueSnapshot[]
}

export interface PausedQueueSnapshot {
  readonly queueName: string
  readonly pausedAt: DateTime.Utc
}

type MutableQueueSnapshotCounts = {
  -readonly [Key in keyof QueueSnapshotCounts]: QueueSnapshotCounts[Key]
}

const emptyQueueSnapshotBaseCounts = (): QueueSnapshotBaseCounts => ({
  due: 0,
  delayed: 0,
  activeRunning: 0,
  expiredRunning: 0,
  completed: 0,
  failed: 0,
})

export const deriveQueueSnapshotCounts = (base: QueueSnapshotBaseCounts): QueueSnapshotCounts => {
  const queued = base.due + base.delayed
  const running = base.activeRunning + base.expiredRunning
  const terminal = base.completed + base.failed
  return {
    backlog: queued + base.expiredRunning,
    queued,
    due: base.due,
    delayed: base.delayed,
    running,
    activeRunning: base.activeRunning,
    expiredRunning: base.expiredRunning,
    completed: base.completed,
    failed: base.failed,
    terminal,
    total: queued + running + terminal,
  }
}

export const emptyQueueSnapshotCounts = (): QueueSnapshotCounts =>
  deriveQueueSnapshotCounts(emptyQueueSnapshotBaseCounts())

const emptyMutableQueueSnapshotCounts = (): MutableQueueSnapshotCounts => ({ ...emptyQueueSnapshotCounts() })

const queueSnapshotGroupByCodeUnitNames: Order.Order<QueueJobSnapshot> = Order.combine(
  Order.mapInput(Order.String, (group: QueueJobSnapshot) => group.queueName),
  Order.mapInput(Order.String, (group: QueueJobSnapshot) => group.jobName),
)

const pausedQueueSnapshotByCodeUnitName: Order.Order<PausedQueueSnapshot> = Order.mapInput(
  Order.String,
  (queue: PausedQueueSnapshot) => queue.queueName,
)

export const makeQueueSnapshot = (
  inspectedAt: DateTime.Utc,
  groups: readonly QueueJobSnapshot[],
  pausedQueues: readonly PausedQueueSnapshot[] = [],
): QueueSnapshot => {
  const totals = emptyMutableQueueSnapshotCounts()
  for (const group of groups) {
    addCounts(totals, group.counts)
  }
  return {
    inspectedAt,
    groups: [...groups].toSorted(queueSnapshotGroupByCodeUnitNames),
    totals,
    pausedQueues: [...pausedQueues].toSorted(pausedQueueSnapshotByCodeUnitName),
  }
}

const addCounts = (target: MutableQueueSnapshotCounts, counts: QueueSnapshotCounts): void => {
  target.backlog += counts.backlog
  target.queued += counts.queued
  target.due += counts.due
  target.delayed += counts.delayed
  target.running += counts.running
  target.activeRunning += counts.activeRunning
  target.expiredRunning += counts.expiredRunning
  target.completed += counts.completed
  target.failed += counts.failed
  target.terminal += counts.terminal
  target.total += counts.total
}

/**
 * Storage port for queue adapters. The runtime owns settlement decisions:
 * complete/retry/fail/release choices, retry due times, and handler timeouts.
 * `claimBatch` is the adapter-owned decision point because durable concurrency,
 * pause admission, expired-lease recovery, and atomic claim/fail transitions
 * must be decided where state is persisted. Each method documents its exact
 * obligations.
 *
 * Fencing is asymmetric by operation. Settlement writes
 * (`complete`/`retry`/`fail`/`release`) are conditional on the owner triple
 * (`jobId`, `workerId`, `leaseToken`) only, and apply even after lease expiry
 * while no other claimer has rotated the token; a stolen claim reports
 * `'stale'`. Liveness writes (`heartbeat`/`updateProgress`) additionally
 * require an unexpired lease.
 *
 * Adapters never call database-local time functions such as `now()` for queue
 * correctness. Every due-time and lease comparison uses runtime-supplied
 * timestamps, so multi-worker correctness assumes the lease duration
 * comfortably exceeds maximum inter-worker clock skew; a skewed worker can
 * reclaim early or late by up to the skew.
 */
export interface QffectStorageService {
  /**
   * Inserts a batch of `queued` records in one atomic transaction, behaving
   * exactly as enqueueing the records one at a time in order — only the writes
   * are atomic. The result is positional: one `EnqueueResult` per request
   * record, in request order. A record whose `idempotencyKey` is already known
   * for the same `jobName` — whether by a retained earlier record or by an
   * earlier record of this same batch — inserts nothing and reports the
   * surviving job as `'idempotent'`; every other record reports `'enqueued'`
   * with its new job id. Idempotency keys are scoped per job name, and a dedup
   * is a success variant, never an error. The single-record `enqueue` path
   * wraps one record and reads the one result. The whole call is all-or-nothing:
   * a failure of any kind (e.g. a duplicate job id) leaves no record behind.
   * Duplicate job ids are validated before idempotency resolution, so a record
   * whose id already exists fails the batch even if its idempotency key would
   * otherwise deduplicate.
   */
  readonly enqueueBatch: (
    request: EnqueueBatchStorageRequest,
  ) => Effect.Effect<Arr.NonEmptyReadonlyArray<EnqueueResult>, QffectStorageError>
  /**
   * Adapter-owned claim decision point. In one atomic operation, selects up to
   * `maxCount` records that are claimable and flips every returned record to
   * `running` under the supplied worker id and one lease token for the whole
   * batch; settlement remains conditional on (`jobId`, `workerId`,
   * `leaseToken`) per record.
   *
   * Claimable records are due `queued` records (`runAt <= now`) and expired
   * `running` records. An expired-lease reclaim increments `attempt`, because
   * the abandoned run consumed the previous attempt. An expired `running`
   * record with no attempts left is transitioned to `failed` with an
   * `interrupted` failure instead of being returned, and that synthesized
   * failure does not consume queue capacity or the request's `maxCount`.
   *
   * Paused queues admit nothing: neither due records nor expired-lease
   * recovery. For active queues, claims respect each queue's remaining durable
   * `concurrency` across all workers.
   *
   * Progress is per run: every returned claim starts with no progress payload.
   * `retry` and `release` also clear progress when they make a record runnable
   * again; terminal settlement keeps the last progress payload.
   *
   * Queues are visited in code-unit name order, matching claim-order
   * tiebreaks and PostgreSQL's pinned `COLLATE "C"` for ASCII queue names.
   * Within a queue both claimable populations compete in `(priority, runAt,
   * enqueuedAt, jobId)` ascending order (ADR-0023), except that records older
   * than `request.agedBefore` are claimed first, oldest-`(runAt, enqueuedAt,
   * jobId)`-first, bounding how long priority can hold a record back
   * (ADR-0027). The `jobId` tiebreak follows code-unit order in memory; the
   * PostgreSQL adapter pins `COLLATE "C"` for byte-wise/code-point order,
   * which agrees for ASCII job ids such as the default ULID generator's.
   * Returns an empty array when nothing is claimable.
   */
  readonly claimBatch: (
    request: ClaimBatchStorageRequest,
  ) => Effect.Effect<readonly ClaimedJobRecord[], QffectStorageError>
  /**
   * Extends a `running` record's lease, conditional on the current owner triple
   * and an unexpired lease.
   */
  readonly heartbeat: (request: HeartbeatStorageRequest) => Effect.Effect<ClaimTransitionResult, QffectStorageError>
  /**
   * Stores the latest progress payload for a `running` record, conditional on
   * the current owner triple and an unexpired lease. Progress belongs to one
   * run only: every claim starts with no progress, and retry/release clear it
   * before the record is runnable again.
   */
  readonly updateProgress: (
    request: UpdateJobProgressStorageRequest,
  ) => Effect.Effect<ClaimTransitionResult, QffectStorageError>
  /**
   * Transitions a `running` record to `completed`, conditional on the owner
   * triple. Applies even if the lease has expired while still unstolen; reports
   * `'stale'` after another claimer rotates the token.
   */
  readonly complete: (request: CompleteStorageRequest) => Effect.Effect<ClaimTransitionResult, QffectStorageError>
  /**
   * Transitions a `running` record back to `queued` with the given attempt
   * number and due time, conditional on the owner triple. Applies even if the
   * lease has expired while still unstolen; reports `'stale'` after another
   * claimer rotates the token.
   */
  readonly retry: (request: RetryStorageRequest) => Effect.Effect<ClaimTransitionResult, QffectStorageError>
  /**
   * Transitions a `running` record to `failed`, persisting the failure,
   * conditional on the owner triple. Applies even if the lease has expired
   * while still unstolen; reports `'stale'` after another claimer rotates the
   * token.
   */
  readonly fail: (request: FailStorageRequest) => Effect.Effect<ClaimTransitionResult, QffectStorageError>
  /**
   * Transitions a `running` record back to `queued` without consuming an
   * attempt. The runtime calls this when a worker is interrupted before the
   * job settles, or when it finds a claim for a job this worker does not know
   * how to run, so the claim does not hold queue capacity forever. The write is
   * conditional on the owner triple (`jobId`, `workerId`, `leaseToken`) and
   * applies even if the lease has expired: an expired but unstolen claim returns
   * to `queued` without consuming an attempt, while a claim stolen by another
   * lease reports `'stale'`. The runtime owns the next due time.
   */
  readonly release: (request: ReleaseStorageRequest) => Effect.Effect<ClaimTransitionResult, QffectStorageError>
  /**
   * Deletes terminal (`completed` / `failed`) records that fall outside the
   * supplied retention bounds: first records whose terminal timestamp is
   * strictly before the state's `before` cutoff, then — oldest-first across
   * all job names — whatever still exceeds the state's `maxCount`, deleting
   * at most `batchLimit` records per state in one pass.
   *
   * Must never delete `queued` or `running` records. Pruning is idempotent:
   * concurrent workers or repeated passes may do less work than requested,
   * but they must not corrupt live claims or settleable records. Deleting a
   * terminal record releases any idempotency key it held.
   */
  readonly pruneTerminalRecords: (request: PruneStorageRequest) => Effect.Effect<PruneStorageResult, QffectStorageError>
  /**
   * Reads a storage-backed queue progress snapshot across workers. Adapters
   * group records by queue and job name, split queued work into due vs delayed,
   * split running work into active vs expired leases relative to `now`, and
   * return terminal counts plus the running records' latest progress payloads.
   * Snapshot groups and paused queues are returned in code-unit order, matching
   * claim-order tiebreaks and PostgreSQL's pinned `COLLATE "C"` for ASCII
   * names and ids.
   */
  readonly inspectQueues: (request: QueueSnapshotRequest) => Effect.Effect<QueueSnapshot, QffectStorageError>
  /**
   * Sets a queue's durable, fleet-shared paused state (ADR-0028). Idempotent
   * and authoritative: pausing a paused queue and resuming an active one both
   * succeed as no-ops, and this is the single mutator of the control state each
   * adapter enforces in `claimBatch` and reports through `inspectQueues`. While
   * a queue is paused, `claimBatch` admits no records from it — neither due
   * `queued` records nor expired-lease recovery — across every worker in every
   * process; admission resumes on the next claim after the queue is resumed.
   */
  readonly setQueuePaused: (request: SetQueuePausedStorageRequest) => Effect.Effect<void, QffectStorageError>
}

/**
 * Context tag for the storage port. Built-in layers: `QffectStorageMemory`
 * (`qffect/memory`) and `QffectStoragePostgres` (`qffect/postgres`); custom
 * adapters implement `QffectStorageService`.
 */
export class QffectStorage extends Context.Service<QffectStorage, QffectStorageService>()('qffect/QffectStorage') {}
