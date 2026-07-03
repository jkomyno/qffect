import { assert } from '@effect/vitest'
import { DateTime, Duration, Effect } from 'effect'
import { QffectStorage } from 'src'
import type { JobFailure, StoredJobRecord } from 'src'

const base = DateTime.makeUnsafe('2026-06-19T00:00:00.000Z')
const at = (minutes: number) => DateTime.addDuration(base, Duration.minutes(minutes))

const failure: JobFailure = {
  kind: 'expected',
  message: 'retention contract failure',
  error: { _tag: 'RetentionContractFailure' },
}

const makeRecord = (
  queueName: string,
  jobId: string,
  overrides?: Partial<Pick<StoredJobRecord, 'jobName' | 'idempotencyKey'>>,
): StoredJobRecord => ({
  jobId,
  jobName: overrides?.jobName ?? 'contract.retention',
  queueName,
  input: { value: jobId },
  state: 'queued',
  attempt: 1,
  maxAttempts: 1,
  retryPolicy: { attempts: 1 },
  priority: 0,
  enqueuedAt: base,
  runAt: base,
  ...(overrides?.idempotencyKey !== undefined ? { idempotencyKey: overrides.idempotencyKey } : undefined),
})

/** Enqueues one record and drives it to the requested terminal state at `terminalAt`. */
const addTerminalRecord = (
  queueName: string,
  jobId: string,
  state: 'completed' | 'failed',
  terminalAt: DateTime.Utc,
  overrides?: Partial<Pick<StoredJobRecord, 'jobName' | 'idempotencyKey'>>,
) =>
  Effect.gen(function* () {
    const storage = yield* QffectStorage
    yield* storage.enqueueBatch({ records: [makeRecord(queueName, jobId, overrides)] })
    const [claimed] = yield* storage.claimBatch({
      queues: [{ name: queueName, concurrency: 1 }],
      now: base,
      workerId: 'retention-worker',
      leaseToken: `lease-${jobId}`,
      leaseExpiresAt: at(10_000),
      maxCount: 1,
    })
    assert.strictEqual(claimed?.jobId, jobId)
    const claim = { jobId, workerId: 'retention-worker', leaseToken: `lease-${jobId}` }
    const outcome = yield* state === 'completed'
      ? storage.complete({ ...claim, completedAt: terminalAt })
      : storage.fail({ ...claim, failedAt: terminalAt, failure })
    assert.strictEqual(outcome, 'applied')
  })

/**
 * Probes whether `jobId` still exists through the port alone: a retained
 * record rejects a duplicate enqueue of its id, a pruned one accepts it
 * (re-inserting a `queued` record, which later prune passes must in turn
 * never touch).
 */
const assertRetained = (queueName: string, jobId: string, retained: boolean) =>
  Effect.gen(function* () {
    const storage = yield* QffectStorage
    const outcome = yield* storage.enqueueBatch({ records: [makeRecord(queueName, jobId)] }).pipe(
      Effect.map(() => 'inserted' as const),
      Effect.catchTag('QffectStorageError', () => Effect.succeed('duplicate' as const)),
    )
    assert.strictEqual(outcome, retained ? 'duplicate' : 'inserted', `record ${jobId}`)
  })

export const prunesStrictlyOlderThanAgeCutoffsAndLeavesLiveRecords = Effect.gen(function* () {
  const storage = yield* QffectStorage
  const queueName = 'retention-age'
  yield* addTerminalRecord(queueName, 'completed-old', 'completed', at(1))
  yield* addTerminalRecord(queueName, 'completed-at-cutoff', 'completed', at(2))
  yield* addTerminalRecord(queueName, 'failed-old', 'failed', at(1))
  // A queued and a running record must never be deleted.
  yield* storage.enqueueBatch({ records: [makeRecord(queueName, 'still-queued')] })
  const [running] = yield* storage.claimBatch({
    queues: [{ name: queueName, concurrency: 1 }],
    now: base,
    workerId: 'retention-worker',
    leaseToken: 'lease-running',
    leaseExpiresAt: at(10_000),
    maxCount: 1,
  })
  assert.strictEqual(running?.jobId, 'still-queued')

  const result = yield* storage.pruneTerminalRecords({
    completed: { before: at(2) },
    failed: { before: at(2) },
    batchLimit: 10,
    now: at(60),
  })
  assert.deepStrictEqual(result, { deletedCompleted: 1, deletedFailed: 1 })

  // The record at exactly the cutoff survives: deletion is strictly-before.
  yield* assertRetained(queueName, 'completed-at-cutoff', true)
  yield* assertRetained(queueName, 'still-queued', true)
  yield* assertRetained(queueName, 'completed-old', false)
  yield* assertRetained(queueName, 'failed-old', false)

  // Idempotent: a repeated pass (now also facing the re-inserted queued
  // probes) deletes nothing further.
  const secondPass = yield* storage.pruneTerminalRecords({
    completed: { before: at(2) },
    failed: { before: at(2) },
    batchLimit: 10,
    now: at(61),
  })
  assert.deepStrictEqual(secondPass, { deletedCompleted: 0, deletedFailed: 0 })
})

export const countBackstopEvictsOldestFirstAcrossJobNames = Effect.gen(function* () {
  const storage = yield* QffectStorage
  const queueName = 'retention-count'
  yield* addTerminalRecord(queueName, 'count-a', 'completed', at(1), { jobName: 'contract.retention.a' })
  yield* addTerminalRecord(queueName, 'count-b', 'completed', at(2), { jobName: 'contract.retention.b' })
  yield* addTerminalRecord(queueName, 'count-c', 'completed', at(3), { jobName: 'contract.retention.c' })

  const result = yield* storage.pruneTerminalRecords({
    completed: { maxCount: 1 },
    failed: {},
    batchLimit: 10,
    now: at(60),
  })
  assert.deepStrictEqual(result, { deletedCompleted: 2, deletedFailed: 0 })

  // Eviction is global and oldest-first: the newest record survives even
  // though every record belongs to a different job name.
  yield* assertRetained(queueName, 'count-c', true)
  yield* assertRetained(queueName, 'count-a', false)
  yield* assertRetained(queueName, 'count-b', false)
})

export const batchLimitCapsDeletionsPerStatePerPass = Effect.gen(function* () {
  const storage = yield* QffectStorage
  const queueName = 'retention-batch-limit'
  yield* addTerminalRecord(queueName, 'batch-1', 'completed', at(1))
  yield* addTerminalRecord(queueName, 'batch-2', 'completed', at(2))
  yield* addTerminalRecord(queueName, 'batch-3', 'completed', at(3))

  const request = { completed: { before: at(10) }, failed: {}, batchLimit: 2, now: at(60) }
  const first = yield* storage.pruneTerminalRecords(request)
  assert.deepStrictEqual(first, { deletedCompleted: 2, deletedFailed: 0 })
  const second = yield* storage.pruneTerminalRecords(request)
  assert.deepStrictEqual(second, { deletedCompleted: 1, deletedFailed: 0 })
})

export const batchLimitSharedBetweenAgeBoundAndCountBackstop = Effect.gen(function* () {
  const storage = yield* QffectStorage
  const queueName = 'retention-shared-limit'
  yield* addTerminalRecord(queueName, 'mixed-1', 'completed', at(1))
  yield* addTerminalRecord(queueName, 'mixed-2', 'completed', at(2))
  yield* addTerminalRecord(queueName, 'mixed-3', 'completed', at(3))

  // Age deletes mixed-1 and consumes one of the two slots; the count
  // backstop (maxCount 1 against two survivors) gets the remaining slot.
  const result = yield* storage.pruneTerminalRecords({
    completed: { before: at(2), maxCount: 1 },
    failed: {},
    batchLimit: 2,
    now: at(60),
  })
  assert.deepStrictEqual(result, { deletedCompleted: 2, deletedFailed: 0 })
  yield* assertRetained(queueName, 'mixed-3', true)
})

export const pruneReleasesIdempotencyKeys = Effect.gen(function* () {
  const storage = yield* QffectStorage
  const queueName = 'retention-idempotency'
  yield* addTerminalRecord(queueName, 'idem-original', 'completed', at(1), { idempotencyKey: 'retention-key' })

  // While retained, the terminal record still deduplicates.
  const [whileRetained] = yield* storage.enqueueBatch({
    records: [makeRecord(queueName, 'idem-duplicate', { idempotencyKey: 'retention-key' })],
  })
  assert.deepStrictEqual(whileRetained, { jobId: 'idem-original', outcome: 'idempotent' })

  const result = yield* storage.pruneTerminalRecords({
    completed: { before: at(2) },
    failed: {},
    batchLimit: 10,
    now: at(60),
  })
  assert.strictEqual(result.deletedCompleted, 1)

  // After pruning, the key may be used again (ADR-0018's bounded contract).
  const [afterPrune] = yield* storage.enqueueBatch({
    records: [makeRecord(queueName, 'idem-fresh', { idempotencyKey: 'retention-key' })],
  })
  assert.deepStrictEqual(afterPrune, { jobId: 'idem-fresh', outcome: 'enqueued' })
})
