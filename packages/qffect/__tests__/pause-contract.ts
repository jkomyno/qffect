import { assert } from '@effect/vitest'
import { assertDefined } from '@effect/vitest/utils'
import { DateTime, Effect } from 'effect'
import { QffectStorage } from 'src'
import type { JobFailure, QffectStorageService, StoredJobRecord } from 'src'

// Two queues so every contract can prove a paused queue admits nothing while an
// active queue claims normally in the very same `claimBatch`.
const pausedQueue = 'pause-contract-paused'
const activeQueue = 'pause-contract-active'
const jobName = 'pause-contract.job'

const base = DateTime.makeUnsafe('2026-06-14T00:00:00.000Z')
const minute = (minutes: number) => DateTime.addDuration(base, `${minutes} minutes`)

interface RecordOptions {
  readonly priority?: number
  readonly maxAttempts?: number
  readonly runAt?: DateTime.Utc
  readonly enqueuedAt?: DateTime.Utc
}

const storedRecord = (jobId: string, queueName: string, options?: RecordOptions): StoredJobRecord => ({
  jobId,
  jobName,
  queueName,
  input: { value: jobId },
  state: 'queued',
  attempt: 1,
  maxAttempts: options?.maxAttempts ?? 1,
  retryPolicy: { attempts: options?.maxAttempts ?? 1 },
  priority: options?.priority ?? 0,
  enqueuedAt: options?.enqueuedAt ?? base,
  runAt: options?.runAt ?? base,
})

interface ClaimOptions {
  readonly leaseExpiresAt?: DateTime.Utc
  readonly maxCount?: number
  readonly concurrency?: number
  readonly agedBefore?: DateTime.Utc
}

const claimFrom = (
  storage: QffectStorageService,
  queues: readonly string[],
  now: DateTime.Utc,
  leaseToken: string,
  options?: ClaimOptions,
) =>
  storage.claimBatch({
    queues: queues.map((name) => ({ name, concurrency: options?.concurrency ?? 10 })),
    now,
    workerId: 'pause-contract-worker',
    leaseToken,
    leaseExpiresAt: options?.leaseExpiresAt ?? DateTime.addDuration(now, '1 hour'),
    maxCount: options?.maxCount ?? 10,
    ...(options?.agedBefore !== undefined ? { agedBefore: options.agedBefore } : undefined),
  })

const ids = (records: ReadonlyArray<{ readonly jobId: string }>): readonly string[] =>
  records.map((record) => record.jobId).toSorted((left, right) => left.localeCompare(right))

const pausedEntries = (
  queues: ReadonlyArray<{ readonly queueName: string; readonly pausedAt: DateTime.Utc }>,
): readonly { readonly queueName: string; readonly pausedAt: number }[] =>
  queues.map((queue) => ({
    queueName: queue.queueName,
    pausedAt: DateTime.toEpochMillis(queue.pausedAt),
  }))

const expiredFailure: JobFailure = { kind: 'expected', message: 'pause contract failure', error: { _tag: 'PauseTest' } }

/**
 * The admission half of the pause contract (ADR-0028): while a queue is paused,
 * `claimBatch` admits no records from it across the requested queues, every
 * active queue claims normally in the same call, producers keep enqueuing into
 * the paused queue, and the accumulated records claim only after resume.
 * Registered against both built-in adapters; run with the adapter's
 * `QffectStorage` layer provided.
 */
export const pausedQueueAdmitsNothingWhileActiveQueuesClaim = Effect.gen(function* () {
  const storage = yield* QffectStorage
  yield* storage.enqueueBatch({
    records: [storedRecord('paused-1', pausedQueue), storedRecord('active-1', activeQueue)],
  })
  yield* storage.setQueuePaused({ queueName: pausedQueue, paused: true, now: minute(1) })

  // Same claim over both queues: only the active queue's record is admitted.
  const claimed = yield* claimFrom(storage, [pausedQueue, activeQueue], minute(2), 'lease-1')
  assert.deepStrictEqual(
    claimed.map((record) => record.jobId),
    ['active-1'],
  )

  // Producers keep enqueuing into the paused queue; the record accumulates.
  const [enqueued] = yield* storage.enqueueBatch({ records: [storedRecord('paused-2', pausedQueue)] })
  assert.strictEqual(enqueued.outcome, 'enqueued')

  // A second claim still admits nothing from the paused queue.
  const stillPaused = yield* claimFrom(storage, [pausedQueue, activeQueue], minute(3), 'lease-2')
  assert.deepStrictEqual(stillPaused, [])

  // After resume the whole accumulated backlog claims.
  yield* storage.setQueuePaused({ queueName: pausedQueue, paused: false, now: minute(4) })
  const afterResume = yield* claimFrom(storage, [pausedQueue, activeQueue], minute(5), 'lease-3')
  assert.deepStrictEqual(ids(afterResume), ['paused-1', 'paused-2'])
})

/**
 * Pause governs admission, not execution (ADR-0028): records already running on
 * a paused queue keep their lease and settle normally — heartbeat, complete,
 * fail, and retry all proceed — enqueue keeps accepting, and a retried record
 * re-enters `queued` but is not claimed until resume.
 */
export const pausedQueueSettlesInflightWork = Effect.gen(function* () {
  const storage = yield* QffectStorage
  yield* storage.enqueueBatch({
    records: [
      storedRecord('settle-complete', pausedQueue, { maxAttempts: 2 }),
      storedRecord('settle-fail', pausedQueue, { maxAttempts: 2 }),
      storedRecord('settle-retry', pausedQueue, { maxAttempts: 2 }),
    ],
  })

  // Claim all three before pausing, so they are running when the pause lands.
  const claimed = yield* claimFrom(storage, [pausedQueue], minute(1), 'lease-run', { leaseExpiresAt: minute(60) })
  assert.lengthOf(claimed, 3)
  const [running] = claimed
  assertDefined(running)
  const leaseToken = running.leaseToken
  const claim = { workerId: 'pause-contract-worker', leaseToken }

  yield* storage.setQueuePaused({ queueName: pausedQueue, paused: true, now: minute(2) })

  // A running record heartbeats despite the pause.
  const heartbeat = yield* storage.heartbeat({
    ...claim,
    jobId: 'settle-complete',
    now: minute(3),
    leaseExpiresAt: minute(70),
  })
  assert.strictEqual(heartbeat, 'applied')

  // Each settlement path applies while the queue is paused.
  const completed = yield* storage.complete({ ...claim, jobId: 'settle-complete', completedAt: minute(4) })
  assert.strictEqual(completed, 'applied')
  const failed = yield* storage.fail({ ...claim, jobId: 'settle-fail', failedAt: minute(4), failure: expiredFailure })
  assert.strictEqual(failed, 'applied')
  const retried = yield* storage.retry({
    ...claim,
    jobId: 'settle-retry',
    retriedAt: minute(4),
    attempt: 2,
    runAt: minute(5),
  })
  assert.strictEqual(retried, 'applied')

  // Enqueue keeps accepting into the paused queue.
  const [enqueued] = yield* storage.enqueueBatch({ records: [storedRecord('settle-new', pausedQueue)] })
  assert.strictEqual(enqueued.outcome, 'enqueued')

  // The retried record re-entered `queued` but, like the new one, is not
  // claimed while the queue stays paused.
  const whilePaused = yield* claimFrom(storage, [pausedQueue], minute(6), 'lease-paused')
  assert.deepStrictEqual(whilePaused, [])

  // After resume both queued records claim; the retried one carries attempt 2.
  yield* storage.setQueuePaused({ queueName: pausedQueue, paused: false, now: minute(7) })
  const afterResume = yield* claimFrom(storage, [pausedQueue], minute(8), 'lease-resumed')
  const sorted = afterResume.toSorted((left, right) => left.jobId.localeCompare(right.jobId))
  assert.deepStrictEqual(
    sorted.map((record) => record.jobId),
    ['settle-new', 'settle-retry'],
  )
  assert.deepStrictEqual(
    sorted.map((record) => record.attempt),
    [1, 2],
  )
})

/**
 * Recovery is a form of claiming, so a paused queue does none (ADR-0028): its
 * expired-lease records are not reclaimed until resume, then are — with their
 * attempt consumed, exactly as expired-lease recovery does on an active queue.
 */
export const pausedQueueDefersExpiredLeaseRecovery = Effect.gen(function* () {
  const storage = yield* QffectStorage
  yield* storage.enqueueBatch({ records: [storedRecord('orphan', pausedQueue, { maxAttempts: 2 })] })

  // Claim under a short lease, then let it expire.
  const claimed = yield* claimFrom(storage, [pausedQueue], minute(0), 'lease-short', {
    leaseExpiresAt: minute(1),
    maxCount: 1,
  })
  assert.deepStrictEqual(
    claimed.map((record) => record.jobId),
    ['orphan'],
  )

  yield* storage.setQueuePaused({ queueName: pausedQueue, paused: true, now: minute(2) })

  // The lease has expired, but a paused queue does no recovery.
  const whilePaused = yield* claimFrom(storage, [pausedQueue], minute(3), 'lease-recover-1')
  assert.deepStrictEqual(whilePaused, [])

  // After resume the orphan is reclaimed with its attempt incremented.
  yield* storage.setQueuePaused({ queueName: pausedQueue, paused: false, now: minute(4) })
  const afterResume = yield* claimFrom(storage, [pausedQueue], minute(5), 'lease-recover-2')
  assert.deepStrictEqual(
    afterResume.map((record) => record.jobId),
    ['orphan'],
  )
  assert.deepStrictEqual(
    afterResume.map((record) => record.attempt),
    [2],
  )
})

/**
 * Terminal-retention pruning is orthogonal to admission (ADR-0028): terminal
 * records are never claimed, so their cleanup runs for a paused queue exactly
 * as for an active one.
 */
export const pausedQueueStillPrunesTerminalRecords = Effect.gen(function* () {
  const storage = yield* QffectStorage
  yield* storage.enqueueBatch({ records: [storedRecord('to-prune', pausedQueue)] })

  const claimed = yield* claimFrom(storage, [pausedQueue], minute(0), 'lease-prune', { maxCount: 1 })
  const [running] = claimed
  assertDefined(running)
  const completed = yield* storage.complete({
    workerId: 'pause-contract-worker',
    leaseToken: running.leaseToken,
    jobId: 'to-prune',
    completedAt: minute(1),
  })
  assert.strictEqual(completed, 'applied')

  yield* storage.setQueuePaused({ queueName: pausedQueue, paused: true, now: minute(2) })

  // The completed record is pruned despite the queue being paused.
  const result = yield* storage.pruneTerminalRecords({
    completed: { before: minute(3) },
    failed: {},
    batchLimit: 100,
    now: minute(3),
  })
  assert.strictEqual(result.deletedCompleted, 1)
})

/**
 * The starvation-override half of enforcement (ADR-0028, ADR-0027): with an
 * `agedBefore` cutoff in play, a paused queue is excluded from *both* the aged
 * phase and the priority phase, while an active queue claims through both
 * phases in the same call.
 */
export const pausedQueueExcludedFromAgedAndPriorityPhases = Effect.gen(function* () {
  const storage = yield* QffectStorage
  yield* storage.enqueueBatch({
    records: [
      // Aged (runAt at the cutoff) and fresh (past it) records on each queue, so
      // both claim phases have candidates to consider.
      storedRecord('paused-aged', pausedQueue, { priority: 5, runAt: minute(0) }),
      storedRecord('paused-fresh', pausedQueue, { priority: -5, runAt: minute(11) }),
      storedRecord('active-aged', activeQueue, { priority: 5, runAt: minute(0) }),
      storedRecord('active-fresh', activeQueue, { priority: -5, runAt: minute(11) }),
    ],
  })
  yield* storage.setQueuePaused({ queueName: pausedQueue, paused: true, now: minute(1) })

  const claimed = yield* claimFrom(storage, [pausedQueue, activeQueue], minute(20), 'lease-aged', {
    agedBefore: minute(10),
  })
  // Only the active queue's records claim; the aged one leads (aged phase), the
  // fresh one follows (priority phase). The paused queue contributes nothing to
  // either phase.
  assert.deepStrictEqual(
    claimed.map((record) => record.jobId),
    ['active-aged', 'active-fresh'],
  )
})

/**
 * Pausing is an idempotent no-op while the queue is already paused
 * (ADR-0028, ADR-0031): re-pausing preserves the original `pausedAt`, while a
 * resume followed by pause writes a fresh timestamp.
 */
export const repausingPausedQueuePreservesPausedAt = Effect.gen(function* () {
  const storage = yield* QffectStorage
  yield* storage.setQueuePaused({ queueName: pausedQueue, paused: true, now: minute(1) })
  yield* storage.setQueuePaused({ queueName: pausedQueue, paused: true, now: minute(2) })

  const afterRePause = yield* storage.inspectQueues({ now: minute(3), queueNames: [pausedQueue] })
  assert.deepStrictEqual(pausedEntries(afterRePause.pausedQueues), [
    { queueName: pausedQueue, pausedAt: DateTime.toEpochMillis(minute(1)) },
  ])

  yield* storage.setQueuePaused({ queueName: pausedQueue, paused: false, now: minute(4) })
  yield* storage.setQueuePaused({ queueName: pausedQueue, paused: true, now: minute(5) })

  const afterResumeAndPause = yield* storage.inspectQueues({ now: minute(6), queueNames: [pausedQueue] })
  assert.deepStrictEqual(pausedEntries(afterResumeAndPause.pausedQueues), [
    { queueName: pausedQueue, pausedAt: DateTime.toEpochMillis(minute(5)) },
  ])
})

/**
 * Paused queues are reported in queue-name code-unit order (ADR-0031), matching
 * the rest of the snapshot ordering contract rather than adapter insertion
 * order.
 */
export const inspectQueuesSortsPausedQueuesByName = Effect.gen(function* () {
  const storage = yield* QffectStorage
  yield* storage.setQueuePaused({ queueName: pausedQueue, paused: true, now: minute(1) })
  yield* storage.setQueuePaused({ queueName: activeQueue, paused: true, now: minute(2) })

  const snapshot = yield* storage.inspectQueues({ now: minute(3) })
  assert.deepStrictEqual(pausedEntries(snapshot.pausedQueues), [
    { queueName: activeQueue, pausedAt: DateTime.toEpochMillis(minute(2)) },
    { queueName: pausedQueue, pausedAt: DateTime.toEpochMillis(minute(1)) },
  ])
})

/**
 * The inspection half of the contract (ADR-0028): `inspectQueues` reports the
 * paused queues within the inspected selection in `pausedQueues`, including a
 * fully drained queue with no job group, and stops reporting one after resume.
 */
export const inspectQueuesReportsPausedQueues = Effect.gen(function* () {
  const storage = yield* QffectStorage
  // The paused queue holds no records at all; the active queue holds one.
  yield* storage.enqueueBatch({ records: [storedRecord('active-rec', activeQueue)] })
  yield* storage.setQueuePaused({ queueName: pausedQueue, paused: true, now: minute(1) })

  const selected = yield* storage.inspectQueues({ now: minute(2), queueNames: [pausedQueue, activeQueue] })
  assert.deepStrictEqual(pausedEntries(selected.pausedQueues), [
    { queueName: pausedQueue, pausedAt: DateTime.toEpochMillis(minute(1)) },
  ])
  // The paused queue produced no job group yet still reports as paused.
  assert.deepStrictEqual(
    selected.groups.map((group) => group.queueName),
    [activeQueue],
  )

  // An inspection with no queue selector reports every paused queue.
  const unselected = yield* storage.inspectQueues({ now: minute(2) })
  assert.deepStrictEqual(pausedEntries(unselected.pausedQueues), [
    { queueName: pausedQueue, pausedAt: DateTime.toEpochMillis(minute(1)) },
  ])

  // A `jobNames`-only selector never narrows the queue-level paused field.
  const byJob = yield* storage.inspectQueues({ now: minute(2), jobNames: [jobName] })
  assert.deepStrictEqual(pausedEntries(byJob.pausedQueues), [
    { queueName: pausedQueue, pausedAt: DateTime.toEpochMillis(minute(1)) },
  ])

  // After resume the queue stops being reported.
  yield* storage.setQueuePaused({ queueName: pausedQueue, paused: false, now: minute(3) })
  const afterResume = yield* storage.inspectQueues({ now: minute(4), queueNames: [pausedQueue, activeQueue] })
  assert.deepStrictEqual(afterResume.pausedQueues, [])
})
