import { assert, describe, it } from '@effect/vitest'
import { assertTrue } from '@effect/vitest/utils'
import { Config, ConfigProvider, DateTime, Duration, Effect, Layer, Schema, Stream } from 'effect'
import { TestClock } from 'effect/testing'
import {
  Qffect,
  QffectRetentionMaintenanceInterval,
  QffectRuntimePolicies,
  QffectStorage,
  QffectTerminalRetentionPolicy,
  defineHandler,
  defineJob,
  defineQueue,
} from 'src'
import type { JobFailure, StoredJobRecord, TerminalRetentionPolicy } from 'src'
import { QffectStorageMemory } from 'src/memory'

const queueName = 'retention'
const base = DateTime.makeUnsafe('2026-06-12T00:00:00.000Z')
const at = (minutes: number) => DateTime.addDuration(base, Duration.minutes(minutes))

const failure: JobFailure = {
  kind: 'expected',
  message: 'retention test failure',
  error: { _tag: 'RetentionTestFailure' },
}

const makeRecord = (
  jobId: string,
  overrides?: Partial<Pick<StoredJobRecord, 'jobName' | 'idempotencyKey'>>,
): StoredJobRecord => ({
  jobId,
  jobName: overrides?.jobName ?? 'retention.job',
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
  jobId: string,
  state: 'completed' | 'failed',
  terminalAt: DateTime.Utc,
  overrides?: Partial<Pick<StoredJobRecord, 'jobName' | 'idempotencyKey'>>,
) =>
  Effect.gen(function* () {
    const storage = yield* QffectStorage
    yield* storage.enqueueBatch({ records: [makeRecord(jobId, overrides)] })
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
 * Probes whether `jobId` still exists: a retained record rejects a duplicate
 * enqueue of its id, a pruned one accepts it (re-inserting a `queued` record,
 * which later prune passes must in turn never touch).
 */
const assertRetained = (jobId: string, retained: boolean) =>
  Effect.gen(function* () {
    const storage = yield* QffectStorage
    const outcome = yield* storage.enqueueBatch({ records: [makeRecord(jobId)] }).pipe(
      Effect.map(() => 'inserted' as const),
      Effect.catchTag('QffectStorageError', () => Effect.succeed('duplicate' as const)),
    )
    assert.strictEqual(outcome, retained ? 'duplicate' : 'inserted', `record ${jobId}`)
  })

describe('terminal record retention (memory adapter)', () => {
  it.effect('prunes records strictly older than the age cutoffs and leaves live records alone', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* addTerminalRecord('completed-old', 'completed', at(1))
      yield* addTerminalRecord('completed-at-cutoff', 'completed', at(2))
      yield* addTerminalRecord('failed-old', 'failed', at(1))
      // A queued and a running record must never be deleted.
      yield* storage.enqueueBatch({ records: [makeRecord('still-queued')] })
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
      yield* assertRetained('completed-at-cutoff', true)
      yield* assertRetained('still-queued', true)
      yield* assertRetained('completed-old', false)
      yield* assertRetained('failed-old', false)

      // Idempotent: a repeated pass (now also facing the re-inserted queued
      // probes) deletes nothing further.
      const secondPass = yield* storage.pruneTerminalRecords({
        completed: { before: at(2) },
        failed: { before: at(2) },
        batchLimit: 10,
        now: at(61),
      })
      assert.deepStrictEqual(secondPass, { deletedCompleted: 0, deletedFailed: 0 })
    }).pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('enforces the count backstop oldest-first across job names', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* addTerminalRecord('count-a', 'completed', at(1), { jobName: 'retention.a' })
      yield* addTerminalRecord('count-b', 'completed', at(2), { jobName: 'retention.b' })
      yield* addTerminalRecord('count-c', 'completed', at(3), { jobName: 'retention.c' })

      const result = yield* storage.pruneTerminalRecords({
        completed: { maxCount: 1 },
        failed: {},
        batchLimit: 10,
        now: at(60),
      })
      assert.deepStrictEqual(result, { deletedCompleted: 2, deletedFailed: 0 })

      // Eviction is global and oldest-first: the newest record survives even
      // though every record belongs to a different job name.
      yield* assertRetained('count-c', true)
      yield* assertRetained('count-a', false)
      yield* assertRetained('count-b', false)
    }).pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('caps deletions per state at the batch limit on each pass', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* addTerminalRecord('batch-1', 'completed', at(1))
      yield* addTerminalRecord('batch-2', 'completed', at(2))
      yield* addTerminalRecord('batch-3', 'completed', at(3))

      const request = { completed: { before: at(10) }, failed: {}, batchLimit: 2, now: at(60) }
      const first = yield* storage.pruneTerminalRecords(request)
      assert.deepStrictEqual(first, { deletedCompleted: 2, deletedFailed: 0 })
      const second = yield* storage.pruneTerminalRecords(request)
      assert.deepStrictEqual(second, { deletedCompleted: 1, deletedFailed: 0 })
    }).pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('shares the batch limit between the age bound and the count backstop', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* addTerminalRecord('mixed-1', 'completed', at(1))
      yield* addTerminalRecord('mixed-2', 'completed', at(2))
      yield* addTerminalRecord('mixed-3', 'completed', at(3))

      // Age deletes mixed-1 and consumes one of the two slots; the count
      // backstop (maxCount 1 against two survivors) gets the remaining slot.
      const result = yield* storage.pruneTerminalRecords({
        completed: { before: at(2), maxCount: 1 },
        failed: {},
        batchLimit: 2,
        now: at(60),
      })
      assert.deepStrictEqual(result, { deletedCompleted: 2, deletedFailed: 0 })
      yield* assertRetained('mixed-3', true)
    }).pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('releases idempotency keys when pruning deletes the terminal record', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* addTerminalRecord('idem-original', 'completed', at(1), { idempotencyKey: 'retention-key' })

      // While retained, the terminal record still deduplicates.
      const [whileRetained] = yield* storage.enqueueBatch({
        records: [makeRecord('idem-duplicate', { idempotencyKey: 'retention-key' })],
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
        records: [makeRecord('idem-fresh', { idempotencyKey: 'retention-key' })],
      })
      assert.deepStrictEqual(afterPrune, { jobId: 'idem-fresh', outcome: 'enqueued' })
    }).pipe(Effect.provide(QffectStorageMemory)),
  )
})

const RetentionQueue = defineQueue({ name: queueName, concurrency: 1 })
const Input = Schema.Struct({ value: Schema.String })
const RetentionJob = defineJob({ name: 'retention.worker-job', queue: RetentionQueue, input: Input })
const RetentionHandler = defineHandler(RetentionJob, () => Effect.void)

// provideMerge keeps the storage in the layer output, so tests can seed
// records through the same memoized adapter instance the runtime uses.
const runtimeLayer = Qffect.layer({ jobs: [RetentionJob], queues: [RetentionQueue] }).pipe(
  Layer.provideMerge(QffectStorageMemory),
)

const ageOnly = (maxAge: Duration.Duration | 'unbounded'): TerminalRetentionPolicy => ({
  completed: { maxAge, maxCount: 'unbounded' },
  failed: { maxAge, maxCount: 'unbounded' },
  pruneBatchLimit: 100,
})

const fixedEpochMillis = DateTime.toEpochMillis(base)

describe('terminal record retention (runtime)', () => {
  it.effect('emits worker.pruned with the deleted counts when the maintenance cadence elapses', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      const qffect = yield* Qffect
      yield* qffect.enqueue(RetentionJob, { value: 'pruned' })

      const completion = yield* qffect
        .processJobs({ concurrency: 1, handlers: [RetentionHandler] })
        .pipe(Stream.take(3), Stream.runCollect)
      assert.strictEqual(completion[2]?.type, 'job.completed')

      // One minute later, a zero-duration cadence makes the pass due on the
      // stream's first poll, and the completed record is older than the
      // one-second age bound.
      yield* TestClock.setTime(fixedEpochMillis + 60_000)
      const events = yield* qffect
        .processJobs({ concurrency: 1, handlers: [RetentionHandler] })
        .pipe(
          Stream.take(2),
          Stream.runCollect,
          Effect.provideService(QffectTerminalRetentionPolicy, ageOnly(Duration.seconds(1))),
          Effect.provideService(QffectRetentionMaintenanceInterval, Duration.zero),
        )

      const pruned = events[0]
      assertTrue(pruned?.type === 'worker.pruned')
      assert.strictEqual(pruned.deletedCompleted, 1)
      assert.strictEqual(pruned.deletedFailed, 0)
      assert.strictEqual(events[1]?.type, 'worker.idle')
    }).pipe(Effect.provide(runtimeLayer)),
  )

  it.effect('does not run maintenance before the first cadence interval elapses', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      const qffect = yield* Qffect
      yield* qffect.enqueue(RetentionJob, { value: 'kept' })

      yield* qffect.processJobs({ concurrency: 1, handlers: [RetentionHandler] }).pipe(Stream.take(3), Stream.runDrain)

      // Retention would delete the completed record, but the default cadence
      // has not elapsed since the stream started, so the poll is idle only.
      yield* TestClock.setTime(fixedEpochMillis + 30_000)
      const events = yield* qffect
        .processJobs({ concurrency: 1, handlers: [RetentionHandler] })
        .pipe(
          Stream.take(1),
          Stream.runCollect,
          Effect.provideService(QffectTerminalRetentionPolicy, ageOnly(Duration.seconds(1))),
        )
      assert.deepStrictEqual(events, [{ type: 'worker.idle', queueNames: [queueName] }])
    }).pipe(Effect.provide(runtimeLayer)),
  )

  it.effect('prunes through the Qffect service for external schedulers', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(DateTime.toEpochMillis(at(60)))
      yield* addTerminalRecord('service-old', 'completed', base)

      const qffect = yield* Qffect
      const result = yield* qffect.pruneTerminalRecords.pipe(
        Effect.provideService(QffectTerminalRetentionPolicy, ageOnly(Duration.minutes(1))),
      )
      assert.deepStrictEqual(result, { deletedCompleted: 1, deletedFailed: 0 })
    }).pipe(Effect.provide(runtimeLayer)),
  )

  it.effect('skips storage entirely when retention is fully disabled', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const result = yield* qffect.pruneTerminalRecords.pipe(
        Effect.provideService(QffectTerminalRetentionPolicy, ageOnly('unbounded')),
      )
      assert.deepStrictEqual(result, { deletedCompleted: 0, deletedFailed: 0 })
    }).pipe(
      Effect.provide(
        Qffect.layer({ jobs: [RetentionJob], queues: [RetentionQueue] }).pipe(
          Layer.provide(
            Layer.effect(
              QffectStorage,
              Effect.gen(function* () {
                const memory = yield* QffectStorage
                return QffectStorage.of({
                  ...memory,
                  pruneTerminalRecords: Effect.fn('DisabledRetentionStorage.pruneTerminalRecords')(() =>
                    Effect.die('retention is disabled: the storage port must not be called'),
                  ),
                })
              }).pipe(Effect.provide(QffectStorageMemory)),
            ),
          ),
        ),
      ),
    ),
  )

  it.effect('resolves QFFECT_RETENTION_* configuration into the retention references', () =>
    Effect.gen(function* () {
      const policy = yield* QffectTerminalRetentionPolicy
      const interval = yield* QffectRetentionMaintenanceInterval

      assertTrue(policy.completed.maxAge !== 'unbounded')
      assert.strictEqual(Duration.toMillis(policy.completed.maxAge), 60 * 60_000)
      assert.strictEqual(policy.completed.maxCount, 'unbounded')
      assert.strictEqual(policy.failed.maxAge, 'unbounded')
      assert.strictEqual(policy.failed.maxCount, 500)
      assert.strictEqual(policy.pruneBatchLimit, 250)
      assert.strictEqual(Duration.toMillis(interval), 30_000)
    }).pipe(
      Effect.provide(
        QffectRuntimePolicies.layerProvider(
          ConfigProvider.fromEnv({
            env: {
              QFFECT_RETENTION_COMPLETED_MAX_AGE: '1 hour',
              QFFECT_RETENTION_COMPLETED_MAX_COUNT: 'unbounded',
              QFFECT_RETENTION_FAILED_MAX_AGE: 'unbounded',
              QFFECT_RETENTION_FAILED_MAX_COUNT: '500',
              QFFECT_RETENTION_PRUNE_BATCH_LIMIT: '250',
              QFFECT_RETENTION_MAINTENANCE_INTERVAL: '30 seconds',
            },
          }),
        ),
      ),
    ),
  )

  it.effect('keeps bounded-by-default retention when nothing is configured', () =>
    Effect.gen(function* () {
      const policy = yield* QffectTerminalRetentionPolicy

      // ADR-0018: `forever` is not the default. Both states stay bounded by
      // age and count unless an operator explicitly opts out.
      assertTrue(policy.completed.maxAge !== 'unbounded')
      assertTrue(policy.completed.maxCount !== 'unbounded')
      assertTrue(policy.failed.maxAge !== 'unbounded')
      assertTrue(policy.failed.maxCount !== 'unbounded')
    }),
  )

  it.effect('rejects malformed retention configuration instead of falling back to defaults', () =>
    Effect.gen(function* () {
      const invalidEnvs: ReadonlyArray<Record<string, string>> = [
        { QFFECT_RETENTION_COMPLETED_MAX_AGE: '0 seconds' },
        { QFFECT_RETENTION_FAILED_MAX_COUNT: '0' },
        { QFFECT_RETENTION_COMPLETED_MAX_COUNT: 'forever' },
        { QFFECT_RETENTION_PRUNE_BATCH_LIMIT: 'unbounded' },
        { QFFECT_RETENTION_MAINTENANCE_INTERVAL: 'unbounded' },
      ]
      for (const env of invalidEnvs) {
        const error = yield* Effect.gen(function* () {
          yield* QffectTerminalRetentionPolicy
        }).pipe(Effect.provide(QffectRuntimePolicies.layerProvider(ConfigProvider.fromEnv({ env }))), Effect.flip)
        assert.instanceOf(error, Config.ConfigError)
      }
    }),
  )
})
