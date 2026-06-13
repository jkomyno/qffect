import { assert } from '@effect/vitest'
import { DateTime, Effect } from 'effect'
import { QffectStorage } from 'src'
import type { StoredJobRecord } from 'src'

const queueName = 'priority-order-contract'

const base = DateTime.makeUnsafe('2026-06-13T00:00:00.000Z')
const minute = (minutes: number) => DateTime.addDuration(base, `${minutes} minutes`)

interface ContractRecord {
  readonly jobId: string
  readonly priority: number
  readonly runAt: DateTime.Utc
  readonly enqueuedAt: DateTime.Utc
}

const toStoredRecord = ({ enqueuedAt, jobId, priority, runAt }: ContractRecord): StoredJobRecord => ({
  jobId,
  jobName: 'contract.claim-order',
  queueName,
  input: { value: jobId },
  state: 'queued',
  attempt: 1,
  maxAttempts: 1,
  retryPolicy: { attempts: 1 },
  priority,
  enqueuedAt,
  runAt,
})

// Every ordering column decides at least once, and the job ids are chosen so
// that insertion order and alphabetical order would both produce a different
// result than the contract order.
const seeded: readonly ContractRecord[] = [
  // priority beats every later column: earliest runAt, first job id, claimed last.
  { jobId: 'a-low', priority: 7, runAt: minute(0), enqueuedAt: minute(0) },
  // runAt beats enqueuedAt and jobId within one priority.
  { jobId: 'a-urgent-late', priority: -1, runAt: minute(2), enqueuedAt: minute(0) },
  { jobId: 'b-urgent-early', priority: -1, runAt: minute(0), enqueuedAt: minute(1) },
  // enqueuedAt beats jobId within one (priority, runAt).
  { jobId: 'z-default-early-enqueue', priority: 0, runAt: minute(2), enqueuedAt: minute(0) },
  { jobId: 'default-tie-b', priority: 0, runAt: minute(2), enqueuedAt: minute(1) },
  { jobId: 'default-tie-a', priority: 0, runAt: minute(2), enqueuedAt: minute(1) },
  // Priority never beats due-ness: not due at claim time, not claimed at all.
  { jobId: 'urgent-future', priority: -10, runAt: minute(30), enqueuedAt: minute(0) },
]

/**
 * The within-queue claim-order contract every storage adapter must satisfy
 * (ADR-0023): due records claim in `(priority, runAt, enqueuedAt, jobId)`
 * order, all ascending, and priority only orders the due population — it
 * never makes a record due earlier. Registered against both built-in
 * adapters; run it with the adapter's `QffectStorage` layer provided.
 */
export const claimsInPriorityOrder = Effect.gen(function* () {
  const storage = yield* QffectStorage
  yield* Effect.forEach(seeded, (record) => storage.enqueueBatch({ records: [toStoredRecord(record)] }))

  const claimAt = (now: DateTime.Utc, leaseToken: string) =>
    storage.claimBatch({
      queues: [{ name: queueName, concurrency: 10 }],
      now,
      workerId: 'claim-order-contract-worker',
      leaseToken,
      leaseExpiresAt: DateTime.addDuration(now, '1 hour'),
      maxCount: 10,
    })

  const claimed = yield* claimAt(minute(5), 'lease-contract-1')
  assert.deepStrictEqual(
    claimed.map((record) => record.jobId),
    ['b-urgent-early', 'a-urgent-late', 'z-default-early-enqueue', 'default-tie-a', 'default-tie-b', 'a-low'],
  )
  assert.deepStrictEqual(
    claimed.map((record) => record.priority),
    [-1, -1, 0, 0, 0, 7],
  )

  // The not-yet-due record stays unclaimed until its due time, then claims
  // like any other record.
  const beforeDue = yield* claimAt(minute(29), 'lease-contract-2')
  assert.deepStrictEqual(beforeDue, [])
  const afterDue = yield* claimAt(minute(30), 'lease-contract-3')
  assert.deepStrictEqual(
    afterDue.map((record) => record.jobId),
    ['urgent-future'],
  )
})

/**
 * The cross-population half of the same contract: an expired-lease `running`
 * record competes with `queued` records in the one
 * `(priority, runAt, enqueuedAt, jobId)` order — a queued record with a
 * smaller priority claims ahead of it, and it claims ahead of queued records
 * the order places after it. Only the index shape may differ between the two
 * populations, never the order.
 */
export const expiredLeasesCompeteInClaimOrder = Effect.gen(function* () {
  const storage = yield* QffectStorage
  const claimAt = (now: DateTime.Utc, leaseToken: string, leaseExpiresAt: DateTime.Utc, maxCount: number) =>
    storage.claimBatch({
      queues: [{ name: queueName, concurrency: 10 }],
      now,
      workerId: 'claim-order-contract-worker',
      leaseToken,
      leaseExpiresAt,
      maxCount,
    })

  // Claimed at minute 0 under a lease that expires at minute 1; from minute 2
  // on it is an expired-lease candidate with its original runAt and priority.
  yield* storage.enqueueBatch({
    records: [
      {
        ...toStoredRecord({ jobId: 'expired-mid', priority: 0, runAt: minute(0), enqueuedAt: minute(0) }),
        maxAttempts: 2,
        retryPolicy: { attempts: 2 },
      },
    ],
  })
  const [claimedFirst] = yield* claimAt(minute(0), 'lease-expiring', minute(1), 1)
  assert.strictEqual(claimedFirst?.jobId, 'expired-mid')

  // Queued competitors placed around the expired record in the claim order.
  yield* Effect.forEach(
    [
      { jobId: 'queued-urgent', priority: -1, runAt: minute(0), enqueuedAt: minute(0) },
      { jobId: 'queued-later', priority: 0, runAt: minute(1), enqueuedAt: minute(1) },
      { jobId: 'queued-low', priority: 1, runAt: minute(0), enqueuedAt: minute(0) },
    ],
    (record) => storage.enqueueBatch({ records: [toStoredRecord(record)] }),
  )

  const claimed = yield* claimAt(minute(2), 'lease-after-expiry', minute(10), 10)
  assert.deepStrictEqual(
    claimed.map((record) => record.jobId),
    ['queued-urgent', 'expired-mid', 'queued-later', 'queued-low'],
  )
  // Only the expired-lease reclaim consumed an attempt.
  assert.deepStrictEqual(
    claimed.map((record) => record.attempt),
    [1, 2, 1, 1],
  )
})

/**
 * The starvation-override half of the contract (ADR-0027): with an `agedBefore`
 * cutoff, a record claimable since at or before it is claimed ahead of every
 * not-yet-aged record, oldest-`(runAt, enqueuedAt, jobId)`-first regardless of
 * priority; the rest keep the strict `(priority, runAt, enqueuedAt, jobId)`
 * order. A record that is not yet due is never aged. Registered against both
 * built-in adapters.
 */
export const claimsAgedRecordsFirst = Effect.gen(function* () {
  const storage = yield* QffectStorage
  const records: readonly ContractRecord[] = [
    // High priority *number* (claims last under strict order) but the oldest
    // wait — aged, so it claims first.
    { jobId: 'aged-old', priority: 5, runAt: minute(0), enqueuedAt: minute(0) },
    // The cutoff is inclusive: a record whose runAt equals it is aged. Most
    // urgent priority, yet it claims after `aged-old` — aged order ignores
    // priority and goes oldest-first.
    { jobId: 'aged-boundary', priority: -3, runAt: minute(10), enqueuedAt: minute(0) },
    // Just past the cutoff: not aged, so it competes in strict priority order.
    { jobId: 'fresh-urgent', priority: -1, runAt: minute(11), enqueuedAt: minute(0) },
    { jobId: 'fresh-low', priority: 2, runAt: minute(11), enqueuedAt: minute(1) },
    // Not yet due at claim time: never aged, never claimed.
    { jobId: 'future', priority: -10, runAt: minute(30), enqueuedAt: minute(0) },
  ]
  yield* Effect.forEach(records, (record) => storage.enqueueBatch({ records: [toStoredRecord(record)] }))

  const now = minute(20)
  const claimed = yield* storage.claimBatch({
    queues: [{ name: queueName, concurrency: 10 }],
    now,
    workerId: 'claim-order-contract-worker',
    leaseToken: 'lease-aged',
    leaseExpiresAt: DateTime.addDuration(now, '1 hour'),
    maxCount: 10,
    agedBefore: minute(10),
  })
  assert.deepStrictEqual(
    claimed.map((record) => record.jobId),
    ['aged-old', 'aged-boundary', 'fresh-urgent', 'fresh-low'],
  )
})

/**
 * The cross-population half of the override (ADR-0027): an aged expired-lease
 * `running` record interleaves with aged `queued` records in the one
 * oldest-first phase before any not-yet-aged record, and the not-yet-aged
 * records still follow in strict priority order.
 */
export const agedExpiredLeasesClaimFirst = Effect.gen(function* () {
  const storage = yield* QffectStorage
  const claimAt = (now: DateTime.Utc, leaseToken: string, leaseExpiresAt: DateTime.Utc, agedBefore?: DateTime.Utc) =>
    storage.claimBatch({
      queues: [{ name: queueName, concurrency: 10 }],
      now,
      workerId: 'claim-order-contract-worker',
      leaseToken,
      leaseExpiresAt,
      maxCount: 10,
      ...(agedBefore !== undefined ? { agedBefore } : undefined),
    })

  // Claimed at minute 0 under a lease that expires at minute 1; from minute 2
  // on it is an expired-lease candidate with its original runAt of minute 0.
  yield* storage.enqueueBatch({
    records: [
      {
        ...toStoredRecord({ jobId: 'expired-aged', priority: 5, runAt: minute(0), enqueuedAt: minute(0) }),
        maxAttempts: 2,
        retryPolicy: { attempts: 2 },
      },
    ],
  })
  const [first] = yield* claimAt(minute(0), 'lease-expiring', minute(1))
  assert.strictEqual(first?.jobId, 'expired-aged')

  yield* Effect.forEach(
    [
      // Aged and newer than the expired record: claims second, oldest-first.
      { jobId: 'queued-aged', priority: -2, runAt: minute(5), enqueuedAt: minute(0) },
      // Past the cutoff: not aged, competes in strict priority order.
      { jobId: 'fresh-urgent', priority: -1, runAt: minute(15), enqueuedAt: minute(0) },
      { jobId: 'fresh-low', priority: 3, runAt: minute(15), enqueuedAt: minute(1) },
    ],
    (record) => storage.enqueueBatch({ records: [toStoredRecord(record)] }),
  )

  const claimed = yield* claimAt(minute(20), 'lease-aged-expiry', minute(80), minute(10))
  assert.deepStrictEqual(
    claimed.map((record) => record.jobId),
    ['expired-aged', 'queued-aged', 'fresh-urgent', 'fresh-low'],
  )
  // Only the expired-lease reclaim consumed an attempt.
  assert.deepStrictEqual(
    claimed.map((record) => record.attempt),
    [2, 1, 1, 1],
  )
})
