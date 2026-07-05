import { Array as Arr, DateTime, Effect, Layer, Order } from 'effect'
import { QffectStorageError } from './errors'
import type { EnqueueResult, JobFailure, JobId } from './model'
import {
  QffectStorage,
  type ClaimBatchStorageRequest,
  type ClaimedJobRecord,
  type ClaimTransitionResult,
  type CompleteStorageRequest,
  type EnqueueBatchStorageRequest,
  type FailStorageRequest,
  type HeartbeatStorageRequest,
  type JobClaim,
  type PruneStorageRequest,
  type PruneStorageResult,
  type QueueClaimPolicy,
  type QueueSnapshotBaseCounts,
  type QueueSnapshotRequest,
  type RunningJobSnapshot,
  type ReleaseStorageRequest,
  type RetryStorageRequest,
  type SetQueuePausedStorageRequest,
  type StoredJobRecord,
  type TerminalStatePruneRequest,
  type UpdateJobProgressStorageRequest,
  deriveQueueSnapshotCounts,
  makeQueueSnapshot,
} from './storage'
import { BucketedMinHeap } from './util/bucket-heap'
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

const claimMatches = (record: StoredJobRecord, claim: JobClaim): boolean =>
  record.state === 'running' && record.workerId === claim.workerId && record.leaseToken === claim.leaseToken

const minDateTime = (left: DateTime.Utc | undefined, right: DateTime.Utc): DateTime.Utc =>
  left === undefined || DateTime.Order(right, left) < 0 ? right : left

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

// In-bucket order of the claim index: earliest due record first, with the
// enqueue time and job id breaking ties deterministically.
const earliestDueFirst: Order.Order<StoredJobRecord> = Order.combineAll([
  Order.mapInput(DateTime.Order, (record: StoredJobRecord) => record.runAt),
  Order.mapInput(DateTime.Order, (record: StoredJobRecord) => record.enqueuedAt),
  Order.mapInput(Order.String, (record: StoredJobRecord) => record.jobId),
])

// Claim order within a queue (ADR-0023): smaller priority claims earlier,
// every column ascending. Both claimable populations — due queued records
// and expired-lease running records — compete in this one order.
const claimOrder: Order.Order<StoredJobRecord> = Order.combine(
  Order.mapInput(Order.Number, (record: StoredJobRecord) => record.priority),
  earliestDueFirst,
)

const queueClaimPolicyByCodeUnitName: Order.Order<QueueClaimPolicy> = Order.mapInput(
  Order.String,
  (queue: QueueClaimPolicy) => queue.name,
)

const runningJobSnapshotByCodeUnitJobId: Order.Order<RunningJobSnapshot> = Order.mapInput(
  Order.String,
  (job: RunningJobSnapshot) => job.jobId,
)

/**
 * In-memory storage adapter for tests, demos, and small local workloads. The
 * PostgreSQL adapter is the production backend; durability across a process
 * restart and efficiency at a large backlog are its job, not this one's.
 *
 * State is process-local and owned by the layer. Every operation is a single
 * synchronous step (`Effect.sync` / `Effect.suspend`), so operations never
 * interleave mid-update and no extra locking is needed.
 *
 * Scale is a deliberate non-goal. The queued population is served by an indexed
 * heap walk (the per-queue claim index), while the running population is served
 * by a per-queue running index that mirrors PostgreSQL's lease index shape:
 * claim checks only the requested queues' running records to count active
 * leases and collect expired-lease candidates. A deployment that needs
 * durability or production-scale backlog handling uses PostgreSQL, whose
 * indexed, locked claim query the runtime is built around.
 */
export const QffectStorageMemory: Layer.Layer<QffectStorage> = Layer.effect(
  QffectStorage,
  Effect.sync(() => {
    // The record map is the source of truth; claim order lives in the
    // per-queue claim index below.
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
    // Per-queue claim index — the in-memory analogue of the PostgreSQL claim
    // index (ADR-0023): priority buckets ascending, each a min heap over
    // queued records by (runAt, enqueuedAt, jobId). Records leave `queued`
    // only through claiming (and pruning never touches it), so membership
    // cannot drift from the record map: enqueue/retry/release push, claiming
    // pops, nothing else writes.
    const claimIndex = new Map<string, BucketedMinHeap<StoredJobRecord>>()
    // Per-queue running index — the in-memory analogue of PostgreSQL's
    // (queue_name, state, lease_expires_at) claim lease index. The inner map is
    // keyed by job id because running records are rewritten on heartbeat and
    // progress, so the current object must replace the previous one.
    const runningIndex = new Map<string, Map<JobId, StoredJobRecord>>()
    // Paused queue name -> `pausedAt` (ADR-0028): the in-memory analogue of the
    // PostgreSQL `qffect_queues` control table, where presence means paused and
    // absence means active. It is the single write path for paused state — only
    // `setQueuePaused` mutates it, only claim and inspection read it — so it
    // cannot drift from intent, mirroring the durable adapter's one-row-per-queue
    // invariant.
    const pausedQueues = new Map<string, DateTime.Utc>()
    const claimIndexFor = (queueName: string): BucketedMinHeap<StoredJobRecord> => {
      const existing = claimIndex.get(queueName)
      if (existing !== undefined) {
        return existing
      }
      const index = new BucketedMinHeap<StoredJobRecord>((record) => record.priority, earliestDueFirst)
      claimIndex.set(queueName, index)
      return index
    }

    // The single write path for records: every derived record index is
    // maintained here, so no caller can forget to.
    const setRecord = (record: StoredJobRecord): void => {
      records.set(record.jobId, record)
      if (record.state === 'running') {
        const running = runningIndex.get(record.queueName) ?? new Map<JobId, StoredJobRecord>()
        running.set(record.jobId, record)
        runningIndex.set(record.queueName, running)
      } else {
        const running = runningIndex.get(record.queueName)
        running?.delete(record.jobId)
        if (running?.size === 0) {
          runningIndex.delete(record.queueName)
        }
      }
      if (record.state === 'queued') {
        claimIndexFor(record.queueName).push(record)
      } else if (record.state === 'completed' && record.completedAt !== undefined) {
        terminalIndex.completed.push({ record, terminalAt: record.completedAt })
      } else if (record.state === 'failed' && record.failedAt !== undefined) {
        terminalIndex.failed.push({ record, terminalAt: record.failedAt })
      }
    }

    // Transition defaults to active-lease fencing for liveness writes:
    // heartbeat/progress describe work still in progress and must not
    // resurrect an expired run that `claimBatch` may recover. Settlement
    // (complete/retry/fail/release) passes `requireActiveLease: false` because
    // the owner triple is enough: every reclaim rotates the token, and this
    // adapter applies each operation as one synchronous step, so an expired but
    // unstolen owner can settle finished work while a stolen claim returns
    // `stale`.
    const transition = (
      _operation: string,
      claim: JobClaim,
      validAt: DateTime.Utc,
      update: (record: StoredJobRecord) => StoredJobRecord,
      options: { readonly requireActiveLease?: boolean } = {},
    ): Effect.Effect<ClaimTransitionResult, QffectStorageError> =>
      Effect.suspend(() => {
        const record = records.get(claim.jobId)
        if (!record) {
          return Effect.succeed('stale')
        }
        if (
          !claimMatches(record, claim) ||
          (options.requireActiveLease !== false && !hasActiveLease(record, validAt))
        ) {
          return Effect.succeed('stale')
        }
        setRecord(update(record))
        return Effect.succeed('applied')
      })

    return QffectStorage.of({
      enqueueBatch: Effect.fn('QffectStorageMemory.enqueueBatch')(({ records: batch }: EnqueueBatchStorageRequest) =>
        Effect.suspend((): Effect.Effect<Arr.NonEmptyReadonlyArray<EnqueueResult>, QffectStorageError> => {
          // Validation precedes every write, so the synchronous step stays
          // all-or-nothing (ADR-0024): a duplicate job id — against the store
          // or within the batch — fails the whole call before any insert.
          const seenIds = new Set<JobId>()
          for (const record of batch) {
            if (records.has(record.jobId) || seenIds.has(record.jobId)) {
              return Effect.fail(
                new QffectStorageError({
                  operation: 'enqueueBatch',
                  message: `Duplicate job id ${record.jobId}`,
                }),
              )
            }
            seenIds.add(record.jobId)
          }

          // Walk entries in order applying the same per-item idempotency as the
          // single path — including against a key an earlier entry of this same
          // batch just claimed — through the single record write path.
          const results = Arr.map(batch, (record): EnqueueResult => {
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
            setRecord(record)
            return { jobId: record.jobId, outcome: 'enqueued' }
          })
          return Effect.succeed(results)
        }),
      ),
      claimBatch: Effect.fn('QffectStorageMemory.claimBatch')((request: ClaimBatchStorageRequest) =>
        Effect.sync((): readonly ClaimedJobRecord[] => {
          // Queues are visited in code-unit name order, matching claim-order
          // tiebreaks and PostgreSQL's pinned `COLLATE "C"` for ASCII names.
          // Priorities order records within one queue and never arbitrate
          // between queues (ADR-0023). Deduplicated by name (last entry wins,
          // like the capacity map) so each queue's expired
          // snapshot below is consumed exactly once. Paused queues (ADR-0028)
          // are dropped here, before any capacity is consumed or claim index
          // walked: a paused queue admits nothing — neither due records nor
          // expired-lease recovery — while the rest claim normally.
          const queues = [...new Map(request.queues.map((queue) => [queue.name, queue] as const)).values()]
            .filter((queue) => !pausedQueues.has(queue.name))
            .toSorted(queueClaimPolicyByCodeUnitName)

          // The per-queue running index serves both `running` populations:
          // active leases consume their queue's capacity, expired ones become
          // that queue's reclaim candidates. Expired candidates compete in the
          // same claim order as the queued index walk; only the index shape
          // differs (ADR-0023).
          const capacity = new Map(queues.map((queue) => [queue.name, queue.concurrency] as const))
          const expiredByQueue = new Map<string, StoredJobRecord[]>()
          for (const queue of queues) {
            const running = runningIndex.get(queue.name)
            if (running === undefined) {
              continue
            }
            for (const record of running.values()) {
              if (hasActiveLease(record, request.now)) {
                capacity.set(queue.name, (capacity.get(queue.name) ?? 0) - 1)
              } else {
                const candidates = expiredByQueue.get(queue.name) ?? []
                candidates.push(record)
                expiredByQueue.set(queue.name, candidates)
              }
            }
          }
          const isDue = (record: StoredJobRecord): boolean => DateTime.Order(record.runAt, request.now) <= 0
          const claimed: ClaimedJobRecord[] = []

          const claim = (record: StoredJobRecord): void => {
            const { failure: _failure, progress: _progress, ...claimable } = record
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
            claimed.push(claimedRecord)
          }

          // One drain of a (queued heap source, pre-sorted expired source)
          // pair: claim in the merge of the two by `order` until the queue's
          // capacity or `maxCount` runs out. An expired lease whose attempts
          // are exhausted fails in place, consuming neither capacity nor a slot
          // of `maxCount`. `cap` is a holder so the two starvation phases below
          // share one queue capacity across calls.
          const drainSource = (
            cap: { value: number },
            peekHeap: () => StoredJobRecord | undefined,
            popHeap: () => void,
            expired: readonly StoredJobRecord[],
            order: Order.Order<StoredJobRecord>,
          ): void => {
            let expiredAt = 0
            while (cap.value > 0 && claimed.length < request.maxCount) {
              const heapNext = peekHeap()
              const expiredNext = expired[expiredAt]
              const candidate =
                heapNext !== undefined && (expiredNext === undefined || order(heapNext, expiredNext) <= 0)
                  ? heapNext
                  : expiredNext
              if (candidate === undefined) {
                break
              }
              if (candidate === heapNext) {
                popHeap()
              } else {
                expiredAt += 1
                if (candidate.attempt >= candidate.maxAttempts) {
                  setRecord({
                    ...clearClaim(candidate),
                    state: 'failed',
                    failedAt: request.now,
                    failure: expiredLeaseFailure,
                  })
                  continue
                }
              }
              claim(candidate)
              cap.value -= 1
            }
          }

          const agedBefore = request.agedBefore
          for (const queue of queues) {
            const cap = { value: capacity.get(queue.name) ?? 0 }
            const index = claimIndexFor(queue.name)
            const expired = expiredByQueue.get(queue.name) ?? []

            if (agedBefore === undefined) {
              // No starvation override: one strict-priority drain, the queued
              // index and the expired leases competing in `claimOrder`
              // (ADR-0023).
              drainSource(
                cap,
                () => index.peekFirst(isDue),
                () => index.popFirst(isDue),
                expired.toSorted(claimOrder),
                claimOrder,
              )
              continue
            }

            // ADR-0027: records waiting since at or before `agedBefore` claim
            // first, oldest-first across every priority bucket, then the rest in
            // strict priority order. The aged predicate is downward-closed in
            // the in-bucket `runAt` order, so `popMin` skips whole buckets just
            // as the due walk does, and every aged record leaves both sources in
            // the first phase — so `isDue` in the second only matches
            // not-yet-aged records.
            const isAged = (record: StoredJobRecord): boolean => DateTime.Order(record.runAt, agedBefore) <= 0
            drainSource(
              cap,
              () => index.peekMin(isAged),
              () => index.popMin(isAged),
              expired.filter(isAged).toSorted(earliestDueFirst),
              earliestDueFirst,
            )
            drainSource(
              cap,
              () => index.peekFirst(isDue),
              () => index.popFirst(isDue),
              expired.filter((record) => !isAged(record)).toSorted(claimOrder),
              claimOrder,
            )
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
      updateProgress: Effect.fn('QffectStorageMemory.updateProgress')((request: UpdateJobProgressStorageRequest) =>
        transition('updateProgress', request, request.updatedAt, (record) => ({
          ...record,
          progress: {
            ...request.progress,
            updatedAt: request.updatedAt,
          },
        })),
      ),
      complete: Effect.fn('QffectStorageMemory.complete')((request: CompleteStorageRequest) =>
        transition(
          'complete',
          request,
          request.completedAt,
          (record) => ({
            ...clearClaim(record),
            state: 'completed',
            completedAt: request.completedAt,
          }),
          { requireActiveLease: false },
        ),
      ),
      retry: Effect.fn('QffectStorageMemory.retry')((retry: RetryStorageRequest) =>
        transition(
          'retry',
          retry,
          retry.retriedAt,
          (record) => {
            const { failure: _failure, progress: _progress, ...retryable } = clearClaim(record)
            return {
              ...retryable,
              state: 'queued',
              attempt: retry.attempt,
              runAt: retry.runAt,
            }
          },
          { requireActiveLease: false },
        ),
      ),
      fail: Effect.fn('QffectStorageMemory.fail')((request: FailStorageRequest) =>
        transition(
          'fail',
          request,
          request.failedAt,
          (record) => ({
            ...clearClaim(record),
            state: 'failed',
            failedAt: request.failedAt,
            failure: request.failure,
          }),
          { requireActiveLease: false },
        ),
      ),
      release: Effect.fn('QffectStorageMemory.release')((request: ReleaseStorageRequest) =>
        transition(
          'release',
          request,
          request.releasedAt,
          (record) => {
            const { progress: _progress, ...releasable } = clearClaim(record)
            return {
              ...releasable,
              state: 'queued',
              runAt: request.runAt,
            }
          },
          { requireActiveLease: false },
        ),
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
      inspectQueues: Effect.fn('QffectStorageMemory.inspectQueues')((request: QueueSnapshotRequest) =>
        Effect.sync(() => {
          const queueNames = request.queueNames === undefined ? undefined : new Set(request.queueNames)
          const jobNames = request.jobNames === undefined ? undefined : new Set(request.jobNames)
          const groups = new Map<string, MutableQueueJobSnapshot>()

          const groupFor = (record: StoredJobRecord): MutableQueueJobSnapshot => {
            const key = `${record.queueName}\0${record.jobName}`
            const existing = groups.get(key)
            if (existing !== undefined) {
              return existing
            }
            const group: MutableQueueJobSnapshot = {
              queueName: record.queueName,
              jobName: record.jobName,
              baseCounts: emptyMutableQueueSnapshotBaseCounts(),
              runningJobs: [],
            }
            groups.set(key, group)
            return group
          }

          for (const record of records.values()) {
            if (queueNames !== undefined && !queueNames.has(record.queueName)) {
              continue
            }
            if (jobNames !== undefined && !jobNames.has(record.jobName)) {
              continue
            }

            const group = groupFor(record)
            switch (record.state) {
              case 'queued': {
                if (DateTime.Order(record.runAt, request.now) <= 0) {
                  group.baseCounts.due += 1
                } else {
                  group.baseCounts.delayed += 1
                }
                group.nextRunAt = minDateTime(group.nextRunAt, record.runAt)
                group.oldestQueuedAt = minDateTime(group.oldestQueuedAt, record.enqueuedAt)
                break
              }
              case 'running': {
                const active = hasActiveLease(record, request.now)
                if (active) {
                  group.baseCounts.activeRunning += 1
                } else {
                  group.baseCounts.expiredRunning += 1
                }
                group.runningJobs.push(runningJobSnapshot(record, active))
                break
              }
              case 'completed':
                group.baseCounts.completed += 1
                break
              case 'failed':
                group.baseCounts.failed += 1
                break
            }
          }

          // Paused state is queue-level: filter the control map by the
          // inspected queue selection only (ADR-0028). A paused queue is
          // reported even with no job group, so a fully drained paused queue
          // still surfaces; `jobNames` never narrows it.
          const pausedInSelection = [...pausedQueues]
            .filter(([name]) => queueNames === undefined || queueNames.has(name))
            .map(([queueName, pausedAt]) => ({ queueName, pausedAt }))

          return makeQueueSnapshot(
            request.now,
            [...groups.values()].map((group) => ({
              queueName: group.queueName,
              jobName: group.jobName,
              counts: deriveQueueSnapshotCounts(group.baseCounts),
              ...(group.nextRunAt !== undefined ? { nextRunAt: group.nextRunAt } : undefined),
              ...(group.oldestQueuedAt !== undefined ? { oldestQueuedAt: group.oldestQueuedAt } : undefined),
              runningJobs: group.runningJobs.toSorted(runningJobSnapshotByCodeUnitJobId),
            })),
            pausedInSelection,
          )
        }),
      ),
      setQueuePaused: Effect.fn('QffectStorageMemory.setQueuePaused')((request: SetQueuePausedStorageRequest) =>
        Effect.sync((): void => {
          // The single write path for paused state, idempotent by construction:
          // setting an already-set value is a no-op on the map (ADR-0028).
          if (request.paused) {
            if (!pausedQueues.has(request.queueName)) {
              pausedQueues.set(request.queueName, request.now)
            }
          } else {
            pausedQueues.delete(request.queueName)
          }
        }),
      ),
    })
  }),
)

interface MutableQueueJobSnapshot {
  readonly queueName: string
  readonly jobName: string
  readonly baseCounts: MutableQueueSnapshotBaseCounts
  nextRunAt?: DateTime.Utc
  oldestQueuedAt?: DateTime.Utc
  readonly runningJobs: RunningJobSnapshot[]
}

type MutableQueueSnapshotBaseCounts = {
  -readonly [Key in keyof QueueSnapshotBaseCounts]: QueueSnapshotBaseCounts[Key]
}

const emptyMutableQueueSnapshotBaseCounts = (): MutableQueueSnapshotBaseCounts => ({
  due: 0,
  delayed: 0,
  activeRunning: 0,
  expiredRunning: 0,
  completed: 0,
  failed: 0,
})

const runningJobSnapshot = (record: StoredJobRecord, active: boolean): RunningJobSnapshot => ({
  jobId: record.jobId,
  queueName: record.queueName,
  jobName: record.jobName,
  attempt: record.attempt,
  ...(record.workerId !== undefined ? { workerId: record.workerId } : undefined),
  ...(record.leaseExpiresAt !== undefined ? { leaseExpiresAt: record.leaseExpiresAt } : undefined),
  ...(record.lastHeartbeatAt !== undefined ? { lastHeartbeatAt: record.lastHeartbeatAt } : undefined),
  active,
  ...(record.progress !== undefined ? { progress: record.progress } : undefined),
})
