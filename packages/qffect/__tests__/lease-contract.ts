import { assert } from '@effect/vitest'
import { assertDefined } from '@effect/vitest/utils'
import { DateTime, Effect } from 'effect'
import { QffectStorage } from 'src'
import type { QffectStorageService, StoredJobRecord } from 'src'

const jobName = 'contract.lease'

const base = DateTime.makeUnsafe('2026-06-18T00:00:00.000Z')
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

export const expiredLeaseReclaimConsumesAttemptsAndStopsAtMax = Effect.gen(function* () {
  const storage = yield* QffectStorage
  const queueName = 'lease-reclaim-attempts'
  yield* storage.enqueueBatch({ records: [record(queueName, 'reclaim-attempts', 2)] })

  const first = yield* claimOne(storage, queueName, minute(0), 'worker-a', 'lease-a')
  assertDefined(first)
  assert.strictEqual(first.attempt, 1)

  // The lease expired at minute(1); reclaiming the abandoned run consumes
  // the next attempt.
  const reclaimed = yield* claimOne(storage, queueName, minute(2), 'worker-b', 'lease-b')
  assertDefined(reclaimed)
  assert.strictEqual(reclaimed.attempt, 2)

  // Attempt 2 of 2 has been handed out; a further expired-lease reclaim
  // would exceed maxAttempts and must not happen.
  const exhausted = yield* claimOne(storage, queueName, minute(4), 'worker-c', 'lease-c')
  assert.isUndefined(exhausted)
})

export const heartbeatExtensionBlocksReclaimUntilNewExpiry = Effect.gen(function* () {
  const storage = yield* QffectStorage
  const queueName = 'lease-heartbeat-extension'
  yield* storage.enqueueBatch({ records: [record(queueName, 'heartbeat-extension', 2)] })

  const claim = yield* claimOne(storage, queueName, minute(0), 'worker-a', 'lease-a')
  assertDefined(claim)

  const heartbeat = yield* storage.heartbeat({
    jobId: claim.jobId,
    workerId: claim.workerId,
    leaseToken: claim.leaseToken,
    now: DateTime.addDuration(minute(0), '30 seconds'),
    leaseExpiresAt: minute(2),
  })
  assert.strictEqual(heartbeat, 'applied')

  // Past the original minute(1) expiry but inside the extended lease: the
  // record is not reclaimable.
  const blockedByHeartbeat = yield* claimOne(
    storage,
    queueName,
    DateTime.addDuration(minute(1), '30 seconds'),
    'worker-b',
    'lease-b',
  )
  assert.isUndefined(blockedByHeartbeat)

  // Past the extended expiry the reclaim proceeds and consumes an attempt.
  const reclaimed = yield* claimOne(storage, queueName, minute(3), 'worker-b', 'lease-b')
  assertDefined(reclaimed)
  assert.strictEqual(reclaimed.jobId, 'heartbeat-extension')
  assert.strictEqual(reclaimed.attempt, 2)
})
