import { assert } from '@effect/vitest'
import { assertDefined } from '@effect/vitest/utils'
import { DateTime, Effect } from 'effect'
import { QffectStorage } from 'src'
import type { QffectStorageService, StoredJobRecord } from 'src'

const jobName = 'contract.settlement-fencing'

const base = DateTime.makeUnsafe('2026-06-16T00:00:00.000Z')
const minute = (minutes: number) => DateTime.addDuration(base, `${minutes} minutes`)

const record = (queueName: string, jobId: string, maxAttempts = 3): StoredJobRecord => ({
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
  queueName: string,
  now: DateTime.Utc,
  workerId: string,
  leaseToken: string,
  leaseExpiresAt: DateTime.Utc = DateTime.addDuration(now, '1 minute'),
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

const snapshotGroup = (storage: QffectStorageService, queueName: string, now: DateTime.Utc) =>
  Effect.gen(function* () {
    const snapshot = yield* storage.inspectQueues({ now, queueNames: [queueName] })
    const group = snapshot.groups.find((entry) => entry.queueName === queueName && entry.jobName === jobName)
    assertDefined(group)
    return group
  })

export const lateSettlementAppliesWhenUnstolen = Effect.gen(function* () {
  const storage = yield* QffectStorage

  yield* storage.enqueueBatch({ records: [record('settlement-late-complete', 'late-complete')] })
  const completeClaim = yield* claimOne(storage, 'settlement-late-complete', minute(0), 'worker-a', 'lease-complete')
  assertDefined(completeClaim)
  const complete = yield* storage.complete({
    jobId: completeClaim.jobId,
    workerId: completeClaim.workerId,
    leaseToken: completeClaim.leaseToken,
    completedAt: minute(2),
  })
  assert.strictEqual(complete, 'applied')
  const completeGroup = yield* snapshotGroup(storage, 'settlement-late-complete', minute(2))
  assert.strictEqual(completeGroup.counts.completed, 1)
  assert.strictEqual(completeGroup.counts.expiredRunning, 0)

  yield* storage.enqueueBatch({ records: [record('settlement-late-retry', 'late-retry')] })
  const retryClaim = yield* claimOne(storage, 'settlement-late-retry', minute(0), 'worker-a', 'lease-retry')
  assertDefined(retryClaim)
  const retry = yield* storage.retry({
    jobId: retryClaim.jobId,
    workerId: retryClaim.workerId,
    leaseToken: retryClaim.leaseToken,
    retriedAt: minute(2),
    attempt: 2,
    runAt: minute(3),
  })
  assert.strictEqual(retry, 'applied')
  const retried = yield* claimOne(storage, 'settlement-late-retry', minute(3), 'worker-b', 'lease-retry-next')
  assertDefined(retried)
  assert.strictEqual(retried.jobId, 'late-retry')
  assert.strictEqual(retried.attempt, 2)

  yield* storage.enqueueBatch({ records: [record('settlement-late-fail', 'late-fail')] })
  const failClaim = yield* claimOne(storage, 'settlement-late-fail', minute(0), 'worker-a', 'lease-fail')
  assertDefined(failClaim)
  const fail = yield* storage.fail({
    jobId: failClaim.jobId,
    workerId: failClaim.workerId,
    leaseToken: failClaim.leaseToken,
    failedAt: minute(2),
    failure: { kind: 'expected', message: 'late failure', error: { _tag: 'LateFailure' } },
  })
  assert.strictEqual(fail, 'applied')
  const failGroup = yield* snapshotGroup(storage, 'settlement-late-fail', minute(2))
  assert.strictEqual(failGroup.counts.failed, 1)
  assert.strictEqual(failGroup.counts.expiredRunning, 0)
})

export const stolenSettlementStaysStale = Effect.gen(function* () {
  const storage = yield* QffectStorage
  const queueName = 'settlement-stolen'
  yield* storage.enqueueBatch({ records: [record(queueName, 'stolen-settlement', 4)] })

  const first = yield* claimOne(storage, queueName, minute(0), 'worker-a', 'lease-a')
  assertDefined(first)
  const reclaimed = yield* claimOne(storage, queueName, minute(2), 'worker-b', 'lease-b')
  assertDefined(reclaimed)
  assert.strictEqual(reclaimed.jobId, 'stolen-settlement')
  assert.strictEqual(reclaimed.attempt, 2)

  const staleComplete = yield* storage.complete({
    jobId: first.jobId,
    workerId: first.workerId,
    leaseToken: first.leaseToken,
    completedAt: minute(2),
  })
  assert.strictEqual(staleComplete, 'stale')

  const staleRetry = yield* storage.retry({
    jobId: first.jobId,
    workerId: first.workerId,
    leaseToken: first.leaseToken,
    retriedAt: minute(2),
    attempt: 2,
    runAt: minute(3),
  })
  assert.strictEqual(staleRetry, 'stale')

  const staleFail = yield* storage.fail({
    jobId: first.jobId,
    workerId: first.workerId,
    leaseToken: first.leaseToken,
    failedAt: minute(2),
    failure: { kind: 'expected', message: 'stolen failure', error: { _tag: 'StolenFailure' } },
  })
  assert.strictEqual(staleFail, 'stale')

  const staleRelease = yield* storage.release({
    jobId: first.jobId,
    workerId: first.workerId,
    leaseToken: first.leaseToken,
    releasedAt: minute(2),
    runAt: minute(3),
  })
  assert.strictEqual(staleRelease, 'stale')

  const staleHeartbeat = yield* storage.heartbeat({
    jobId: first.jobId,
    workerId: first.workerId,
    leaseToken: first.leaseToken,
    now: minute(2),
    leaseExpiresAt: minute(4),
  })
  assert.strictEqual(staleHeartbeat, 'stale')

  const complete = yield* storage.complete({
    jobId: reclaimed.jobId,
    workerId: reclaimed.workerId,
    leaseToken: reclaimed.leaseToken,
    completedAt: minute(2),
  })
  assert.strictEqual(complete, 'applied')

  const group = yield* snapshotGroup(storage, queueName, minute(2))
  assert.strictEqual(group.counts.completed, 1)
  assert.strictEqual(group.counts.running, 0)
})

export const expiredLivenessWritesStayStaleWhenUnstolen = Effect.gen(function* () {
  const storage = yield* QffectStorage
  const queueName = 'settlement-expired-liveness'
  yield* storage.enqueueBatch({ records: [record(queueName, 'expired-liveness')] })

  const claim = yield* claimOne(storage, queueName, minute(0), 'worker-a', 'lease-a')
  assertDefined(claim)

  const heartbeat = yield* storage.heartbeat({
    jobId: claim.jobId,
    workerId: claim.workerId,
    leaseToken: claim.leaseToken,
    now: minute(2),
    leaseExpiresAt: minute(3),
  })
  assert.strictEqual(heartbeat, 'stale')

  const progress = yield* storage.updateProgress({
    jobId: claim.jobId,
    workerId: claim.workerId,
    leaseToken: claim.leaseToken,
    updatedAt: minute(2),
    progress: { message: 'too late', current: 1, total: 1, percent: 100 },
  })
  assert.strictEqual(progress, 'stale')

  const group = yield* snapshotGroup(storage, queueName, minute(2))
  assert.strictEqual(group.counts.expiredRunning, 1)
  const running = group.runningJobs.find((job) => job.jobId === 'expired-liveness')
  assertDefined(running)
  assert.isFalse(running.active)
  assert.isUndefined(running.progress)
})
