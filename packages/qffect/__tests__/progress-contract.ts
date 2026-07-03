import { assert } from '@effect/vitest'
import { assertDefined } from '@effect/vitest/utils'
import { DateTime, Effect } from 'effect'
import { QffectStorage } from 'src'
import type { ClaimedJobRecord, QffectStorageService, StoredJobRecord } from 'src'

const queueName = 'progress-contract'
const jobName = 'contract.progress'

const base = DateTime.makeUnsafe('2026-06-15T00:00:00.000Z')
const minute = (minutes: number) => DateTime.addDuration(base, `${minutes} minutes`)

const record = (jobId: string, maxAttempts = 2): StoredJobRecord => ({
  jobId,
  jobName,
  queueName,
  input: { value: jobId },
  state: 'queued',
  attempt: 1,
  maxAttempts,
  retryPolicy: { attempts: maxAttempts },
  priority: 0,
  enqueuedAt: base,
  runAt: base,
})

const claimOne = (
  storage: QffectStorageService,
  now: DateTime.Utc,
  workerId: string,
  leaseToken: string,
  leaseExpiresAt: DateTime.Utc = DateTime.addDuration(now, '1 hour'),
) =>
  storage
    .claimBatch({
      queues: [{ name: queueName, concurrency: 1 }],
      now,
      workerId,
      leaseToken,
      leaseExpiresAt,
      maxCount: 1,
    })
    .pipe(Effect.map(([claimed]) => claimed))

const writeProgress = (storage: QffectStorageService, claim: ClaimedJobRecord, updatedAt: DateTime.Utc) =>
  storage.updateProgress({
    jobId: claim.jobId,
    workerId: claim.workerId,
    leaseToken: claim.leaseToken,
    updatedAt,
    progress: { message: `progress for ${claim.jobId}`, current: 1, total: 2, percent: 50 },
  })

const assertRunningSnapshotHasNoProgress = (storage: QffectStorageService, now: DateTime.Utc, jobId: string) =>
  Effect.gen(function* () {
    const snapshot = yield* storage.inspectQueues({ now, queueNames: [queueName] })
    const group = snapshot.groups.find((entry) => entry.queueName === queueName && entry.jobName === jobName)
    assertDefined(group)
    const running = group.runningJobs.find((entry) => entry.jobId === jobId)
    assertDefined(running)
    assert.isUndefined(running.progress)
  })

/**
 * Progress is per run: retry makes the record runnable again for a fresh run,
 * so the next claim must not surface the previous attempt's progress payload.
 */
export const retryClearsProgressBeforeNextClaim = Effect.gen(function* () {
  const storage = yield* QffectStorage
  yield* storage.enqueueBatch({ records: [record('progress-retry')] })

  const first = yield* claimOne(storage, minute(0), 'progress-worker-a', 'progress-lease-a')
  assertDefined(first)
  const progress = yield* writeProgress(storage, first, minute(0))
  assert.strictEqual(progress, 'applied')

  const retried = yield* storage.retry({
    jobId: first.jobId,
    workerId: first.workerId,
    leaseToken: first.leaseToken,
    retriedAt: minute(1),
    attempt: 2,
    runAt: minute(2),
  })
  assert.strictEqual(retried, 'applied')

  const reclaimed = yield* claimOne(storage, minute(2), 'progress-worker-b', 'progress-lease-b')
  assertDefined(reclaimed)
  assert.strictEqual(reclaimed.jobId, 'progress-retry')
  assert.strictEqual(reclaimed.attempt, 2)
  assert.isUndefined(reclaimed.progress)
  yield* assertRunningSnapshotHasNoProgress(storage, minute(2), 'progress-retry')
})

/**
 * Release keeps the attempt number, but the handler restarts from scratch on
 * the next claim, so progress from the released run is stale and must clear.
 */
export const releaseClearsProgressBeforeNextClaim = Effect.gen(function* () {
  const storage = yield* QffectStorage
  yield* storage.enqueueBatch({ records: [record('progress-release')] })

  const first = yield* claimOne(storage, minute(0), 'progress-worker-a', 'progress-lease-a')
  assertDefined(first)
  const progress = yield* writeProgress(storage, first, minute(0))
  assert.strictEqual(progress, 'applied')

  const released = yield* storage.release({
    jobId: first.jobId,
    workerId: first.workerId,
    leaseToken: first.leaseToken,
    releasedAt: minute(1),
    runAt: minute(2),
  })
  assert.strictEqual(released, 'applied')

  const reclaimed = yield* claimOne(storage, minute(2), 'progress-worker-b', 'progress-lease-b')
  assertDefined(reclaimed)
  assert.strictEqual(reclaimed.jobId, 'progress-release')
  assert.strictEqual(reclaimed.attempt, 1)
  assert.isUndefined(reclaimed.progress)
  yield* assertRunningSnapshotHasNoProgress(storage, minute(2), 'progress-release')
})

/**
 * Expired-lease recovery moves directly from one `running` run to the next.
 * Since there is no intermediate queued transition, `claimBatch` itself must
 * clear progress for every claim.
 */
export const expiredReclaimClearsProgressBeforeNextRun = Effect.gen(function* () {
  const storage = yield* QffectStorage
  yield* storage.enqueueBatch({ records: [record('progress-expired', 2)] })

  const first = yield* claimOne(storage, minute(0), 'progress-worker-a', 'progress-lease-a', minute(1))
  assertDefined(first)
  const progress = yield* writeProgress(storage, first, minute(0))
  assert.strictEqual(progress, 'applied')

  const reclaimed = yield* claimOne(storage, minute(2), 'progress-worker-b', 'progress-lease-b')
  assertDefined(reclaimed)
  assert.strictEqual(reclaimed.jobId, 'progress-expired')
  assert.strictEqual(reclaimed.attempt, 2)
  assert.isUndefined(reclaimed.progress)
  yield* assertRunningSnapshotHasNoProgress(storage, minute(2), 'progress-expired')
})
