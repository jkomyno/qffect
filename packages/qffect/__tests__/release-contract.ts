import { assert } from '@effect/vitest'
import { assertDefined } from '@effect/vitest/utils'
import { DateTime, Effect } from 'effect'
import { QffectStorage } from 'src'
import type { QffectStorageService, StoredJobRecord } from 'src'

const jobName = 'contract.release'

const base = DateTime.makeUnsafe('2026-06-17T00:00:00.000Z')
const minute = (minutes: number) => DateTime.addDuration(base, `${minutes} minutes`)

const record = (queueName: string, jobId: string, maxAttempts = 1): StoredJobRecord => ({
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

export const releaseHonorsRuntimeProvidedDueTime = Effect.gen(function* () {
  const storage = yield* QffectStorage
  const queueName = 'release-due-time'
  yield* storage.enqueueBatch({ records: [record(queueName, 'release-deferred')] })

  const claim = yield* claimOne(storage, queueName, minute(0), 'worker-a', 'lease-a')
  assertDefined(claim)

  const release = yield* storage.release({
    jobId: claim.jobId,
    workerId: claim.workerId,
    leaseToken: claim.leaseToken,
    releasedAt: minute(0),
    runAt: minute(5),
  })
  assert.strictEqual(release, 'applied')

  const beforeDue = yield* claimOne(storage, queueName, minute(4), 'worker-b', 'lease-b')
  assert.isUndefined(beforeDue)

  const afterDue = yield* claimOne(storage, queueName, minute(5), 'worker-c', 'lease-c')
  assertDefined(afterDue)
  assert.strictEqual(afterDue.jobId, 'release-deferred')
})

export const expiredUnstolenReleaseRequeuesWithoutConsumingAttempt = Effect.gen(function* () {
  const storage = yield* QffectStorage
  const queueName = 'release-expired-unstolen'
  yield* storage.enqueueBatch({ records: [record(queueName, 'release-expired', 2)] })

  const claim = yield* claimOne(storage, queueName, minute(0), 'worker-a', 'lease-a')
  assertDefined(claim)

  // Release is owner-token-conditional without a lease-expiry check: the
  // lease expired at minute(1), nobody stole the claim, so the owner's late
  // release still applies and does not consume the attempt.
  const release = yield* storage.release({
    jobId: claim.jobId,
    workerId: claim.workerId,
    leaseToken: claim.leaseToken,
    releasedAt: minute(2),
    runAt: minute(2),
  })
  assert.strictEqual(release, 'applied')

  const reclaimed = yield* claimOne(storage, queueName, minute(2), 'worker-b', 'lease-b')
  assertDefined(reclaimed)
  assert.strictEqual(reclaimed.jobId, 'release-expired')
  assert.strictEqual(reclaimed.attempt, 1)
})
