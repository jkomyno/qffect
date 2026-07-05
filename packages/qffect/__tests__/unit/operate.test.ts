import { assert, describe, it } from '@effect/vitest'
import { assertInstanceOf } from '@effect/vitest/utils'
import { DateTime, Effect } from 'effect'
import { TestClock } from 'effect/testing'
import { inspectQueues, pauseQueue, QffectStorage, QffectStorageError, resumeQueue, UnknownQueueNameError } from 'src'
import type { QffectQueueOperationError, QueueSnapshot, StoredJobRecord } from 'src'
import { QffectStorageMemory } from 'src/memory'

const queueName = 'operate-email'
const typoQueueName = 'operate-emial'
const jobName = 'operate.job'
const base = DateTime.makeUnsafe('2026-07-05T00:00:00.000Z')
const baseEpoch = DateTime.toEpochMillis(base)

type EffectError<T> = T extends Effect.Effect<unknown, infer E, unknown> ? E : never
type IsEqual<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
    ? (<T>() => T extends B ? 1 : 2) extends <T>() => T extends A ? 1 : 2
      ? true
      : false
    : false
type Assert<T extends true> = T
type _PauseQueueErrorChannel = Assert<IsEqual<EffectError<ReturnType<typeof pauseQueue>>, QffectQueueOperationError>>
type _ResumeQueueErrorChannel = Assert<IsEqual<EffectError<ReturnType<typeof resumeQueue>>, QffectQueueOperationError>>
type _InspectQueuesErrorChannel = Assert<IsEqual<EffectError<ReturnType<typeof inspectQueues>>, QffectStorageError>>

const storedRecord = (jobId: string, targetQueueName = queueName): StoredJobRecord => ({
  jobId,
  jobName,
  queueName: targetQueueName,
  input: { value: jobId },
  state: 'queued',
  attempt: 1,
  maxAttempts: 1,
  retryPolicy: { attempts: 1 },
  priority: 0,
  enqueuedAt: base,
  runAt: base,
})

const claim = (targetQueueName = queueName) =>
  Effect.gen(function* () {
    const storage = yield* QffectStorage
    return yield* storage.claimBatch({
      queues: [{ name: targetQueueName, concurrency: 1 }],
      workerId: 'operate-worker',
      leaseToken: `lease-${targetQueueName}`,
      now: base,
      leaseExpiresAt: DateTime.addDuration(base, '1 hour'),
      maxCount: 1,
    })
  })

const withMemory = <A, E, R>(effect: Effect.Effect<A, E, R>) => effect.pipe(Effect.provide(QffectStorageMemory))

describe('name-addressed queue operations', () => {
  it.effect('pauses a known queue by name using only the storage layer', () =>
    withMemory(
      Effect.gen(function* () {
        yield* TestClock.setTime(baseEpoch)
        const storage = yield* QffectStorage
        yield* storage.enqueueBatch({ records: [storedRecord('known-1')] })

        yield* pauseQueue(queueName)

        const snapshot = yield* inspectQueues({ queueNames: [queueName] })
        assert.deepStrictEqual(snapshot.pausedQueues.map(asEpochPausedQueue), [{ queueName, pausedAt: baseEpoch }])

        const claimed = yield* claim()
        assert.deepStrictEqual(claimed, [])
      }),
    ),
  )

  it.effect('fails with a typed error and writes no control state for an unknown queue without override', () =>
    withMemory(
      Effect.gen(function* () {
        yield* TestClock.setTime(baseEpoch)

        const error = yield* pauseQueue(typoQueueName).pipe(Effect.flip)
        assertInstanceOf(error, UnknownQueueNameError)
        assert.strictEqual(error.queueName, typoQueueName)

        const snapshot = yield* inspectQueues()
        assert.deepStrictEqual(snapshot.pausedQueues, [])
      }),
    ),
  )

  it.effect('allows pre-pausing a traceless queue when explicitly requested', () =>
    withMemory(
      Effect.gen(function* () {
        yield* TestClock.setTime(baseEpoch)
        const storage = yield* QffectStorage

        yield* pauseQueue(queueName, { allowUnknown: true })
        yield* storage.enqueueBatch({ records: [storedRecord('prepaused-1')] })

        const snapshot = yield* inspectQueues({ queueNames: [queueName] })
        assert.deepStrictEqual(snapshot.pausedQueues.map(asEpochPausedQueue), [{ queueName, pausedAt: baseEpoch }])
        const claimed = yield* claim()
        assert.deepStrictEqual(claimed, [])
      }),
    ),
  )

  it.effect('resumes paused-only queues by name and keeps override symmetry for traceless names', () =>
    withMemory(
      Effect.gen(function* () {
        yield* TestClock.setTime(baseEpoch)

        yield* pauseQueue(queueName, { allowUnknown: true })
        yield* resumeQueue(queueName)
        const resumed = yield* inspectQueues({ queueNames: [queueName] })
        assert.deepStrictEqual(resumed.pausedQueues, [])

        const error = yield* resumeQueue(typoQueueName).pipe(Effect.flip)
        assertInstanceOf(error, UnknownQueueNameError)
        assert.strictEqual(error.queueName, typoQueueName)

        yield* resumeQueue(typoQueueName, { allowUnknown: true })
        const afterOverride = yield* inspectQueues({ queueNames: [typoQueueName] })
        assert.deepStrictEqual(afterOverride.pausedQueues, [])
      }),
    ),
  )

  it.effect('rejects blank names even when allowUnknown is true', () =>
    withMemory(
      Effect.gen(function* () {
        const emptyError = yield* pauseQueue('', { allowUnknown: true }).pipe(Effect.flip)
        assertInstanceOf(emptyError, UnknownQueueNameError)
        assert.strictEqual(emptyError.queueName, '')

        const whitespaceError = yield* resumeQueue('  ', { allowUnknown: true }).pipe(Effect.flip)
        assertInstanceOf(whitespaceError, UnknownQueueNameError)
        assert.strictEqual(whitespaceError.queueName, '  ')
      }),
    ),
  )

  it.effect('repeated name-addressed pause succeeds and preserves pausedAt', () =>
    withMemory(
      Effect.gen(function* () {
        yield* TestClock.setTime(baseEpoch)
        yield* pauseQueue(queueName, { allowUnknown: true })
        yield* TestClock.setTime(baseEpoch + 60_000)
        yield* pauseQueue(queueName)

        const snapshot = yield* inspectQueues({ queueNames: [queueName] })
        assert.deepStrictEqual(snapshot.pausedQueues.map(asEpochPausedQueue), [{ queueName, pausedAt: baseEpoch }])
      }),
    ),
  )
})

const asEpochPausedQueue = (
  queue: QueueSnapshot['pausedQueues'][number],
): { readonly queueName: string; readonly pausedAt: number } => ({
  queueName: queue.queueName,
  pausedAt: DateTime.toEpochMillis(queue.pausedAt),
})
