import { assert, describe, it } from '@effect/vitest'
import { assertInstanceOf, assertTrue } from '@effect/vitest/utils'
import { DateTime, Deferred, Duration, Effect, Fiber, Layer, Option, Ref, Result, Schema, Stream } from 'effect'
import { TestClock } from 'effect/testing'
import {
  InvalidDefinitionError,
  JobTimeoutError,
  Qffect,
  QffectStorage,
  defineBatchHandler,
  defineHandler,
  defineJob,
  defineQueue,
} from 'src'
import type { StoredJobRecord, WorkerEvent } from 'src'
import { QffectStorageMemory } from 'src/memory'

const TimeoutQueue = defineQueue({
  name: 'timeout',
  concurrency: 10,
})

const Input = Schema.Struct({
  value: Schema.String,
})

const fixedEpochMillis = Date.UTC(2024, 0, 2, 3, 4, 5, 6)
const seedNow = DateTime.makeUnsafe('2024-01-02T03:04:05.006Z')

// provideMerge keeps the storage in the layer output, so tests can seed records
// and reclaim through the same memoized adapter instance the runtime uses.
const layerFor = (...jobs: Parameters<typeof Qffect.layer>[0]['jobs']) =>
  Qffect.layer({
    jobs,
    queues: [TimeoutQueue],
  }).pipe(Layer.provideMerge(QffectStorageMemory))

describe('Qffect handler execution timeouts', () => {
  it.effect('interrupts a handler that exceeds its timeout and retries under the policy snapshot', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      const interrupted = yield* Deferred.make<void>()
      const SlowJob = defineJob({
        name: 'timeout.retry',
        queue: TimeoutQueue,
        input: Input,
        retry: { attempts: 2, backoff: { strategy: 'fixed', delay: '5 minutes' } },
      })
      const SlowHandler = defineHandler(
        SlowJob,
        () => Effect.never.pipe(Effect.onInterrupt(() => Deferred.succeed(interrupted, void 0))),
        { timeout: '5 seconds' },
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(SlowJob, { value: 'slow' })

        const session = yield* qffect
          .processJobs({ concurrency: 1, handlers: [SlowHandler] })
          .pipe(Stream.take(3), Stream.runCollect, Effect.forkChild)
        yield* TestClock.adjust(Duration.seconds(5))
        const events = yield* Fiber.join(session)

        assert.deepStrictEqual(
          events.map((event) => event.type),
          ['job.claimed', 'job.started', 'job.retrying'],
        )
        const retrying = events[2]
        assertTrue(retrying?.type === 'job.retrying')
        assert.strictEqual(retrying.attempt, 1)
        // Failed at +5s (the timeout); the retry is due 5 minutes later, the
        // delay the persisted snapshot prescribes — not the lease, not a default.
        assert.strictEqual(DateTime.toEpochMillis(retrying.nextRunAt), fixedEpochMillis + 5_000 + 5 * 60_000)
        // The handler was interrupted on expiry, not left running.
        assertTrue(Option.isSome(yield* Deferred.poll(interrupted)))
      }).pipe(Effect.provide(layerFor(SlowJob)))
    }),
  )

  it.effect('fails terminally with the timeout error after exhausting attempts through repeated timeouts', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      const ExhaustJob = defineJob({
        name: 'timeout.exhaust',
        queue: TimeoutQueue,
        input: Input,
        retry: { attempts: 2, backoff: { strategy: 'fixed', delay: '5 minutes' } },
      })
      const ExhaustHandler = defineHandler(ExhaustJob, () => Effect.never, { timeout: '5 seconds' })

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(ExhaustJob, { value: 'slow' })

        const timeOutOnce = Effect.gen(function* () {
          const session = yield* qffect
            .processJobs({ concurrency: 1, handlers: [ExhaustHandler] })
            .pipe(Stream.take(3), Stream.runCollect, Effect.forkChild)
          yield* TestClock.adjust(Duration.seconds(5))
          const events = yield* Fiber.join(session)
          return events[2]
        })

        // Attempt 1 times out: retried, because the budget grants a second run.
        const first = yield* timeOutOnce
        assertTrue(first?.type === 'job.retrying')
        assert.strictEqual(first.attempt, 1)

        // Advance to the retry's due time; attempt 2 times out and spends the
        // budget. The terminal failure names the timeout, not an interruption.
        yield* TestClock.adjust(Duration.minutes(5))
        const second = yield* timeOutOnce
        assertTrue(second?.type === 'job.failed')
        assert.strictEqual(second.attempt, 2)
        assertTrue(second.failure.kind === 'expected')
        assertInstanceOf(second.failure.error, JobTimeoutError)
        assert.strictEqual(second.failure.error.jobName, 'timeout.exhaust')
        assert.strictEqual(second.failure.error.timeoutMillis, 5_000)
        assert.include(second.failure.message, 'exceeded its execution timeout')
      }).pipe(Effect.provide(layerFor(ExhaustJob)))
    }),
  )

  it.effect('settles every decoded record of a timed-out batch call independently per attempt counter', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      const calledWith = yield* Ref.make<readonly string[]>([])
      const BatchJob = defineJob({ name: 'timeout.batch', queue: TimeoutQueue, input: Input })
      const BatchHandler = defineBatchHandler(BatchJob, { maxSize: 8, timeout: '5 seconds' }, ({ items }) =>
        Ref.set(
          calledWith,
          items.map((item) => item.input.value),
        ).pipe(Effect.andThen(Effect.never)),
      )

      // One record retries (attempt 1 of 2), one fails terminally (attempt 2 of
      // 2), one never decodes — built directly so the three differ on exactly
      // the axes the timeout must respect.
      const seed = (overrides: Partial<StoredJobRecord> & Pick<StoredJobRecord, 'jobId'>): StoredJobRecord => ({
        jobName: BatchJob.name,
        queueName: TimeoutQueue.name,
        input: { value: overrides.jobId },
        state: 'queued',
        attempt: 1,
        maxAttempts: 2,
        retryPolicy: { attempts: 2 },
        priority: 0,
        enqueuedAt: seedNow,
        runAt: seedNow,
        ...overrides,
      })

      yield* Effect.gen(function* () {
        const storage = yield* QffectStorage
        yield* storage.enqueueBatch({
          records: [
            seed({
              jobId: 'a',
              retryPolicy: { attempts: 2, backoff: { strategy: 'fixed', delayMillis: 5 * 60_000, jitter: false } },
            }),
            seed({ jobId: 'b', attempt: 2 }),
            seed({
              jobId: 'c',
              attempt: 1,
              maxAttempts: 1,
              retryPolicy: { attempts: 1 },
              input: { wrong: 'no value' },
            }),
          ],
        })

        const qffect = yield* Qffect
        const session = yield* qffect
          .processJobs({ concurrency: 3, handlers: [BatchHandler] })
          .pipe(Stream.take(9), Stream.runCollect, Effect.forkChild)
        yield* TestClock.adjust(Duration.seconds(5))
        const events = yield* Fiber.join(session)

        // The undecodable record settled before the call and never reached the
        // handler; only the two decoded records did.
        assert.deepStrictEqual(yield* Ref.get(calledWith), ['a', 'b'])

        // 'c' failed during decode — an ordinary expected failure, not the
        // timeout — and is untouched by the call that timed out afterward.
        const failedC = events.find((event) => event.type === 'job.failed' && event.jobId === 'c')
        assertTrue(failedC?.type === 'job.failed')
        assert.strictEqual(failedC.attempt, 1)
        assertTrue(failedC.failure.kind === 'expected')
        assert.notInstanceOf(failedC.failure.error, JobTimeoutError)

        // 'a' (attempt 1 of 2) retries under its own snapshot; the timeout
        // drove it but the retry timing comes from the record, not the budget.
        const retryingA = events.find((event) => event.type === 'job.retrying' && event.jobId === 'a')
        assertTrue(retryingA?.type === 'job.retrying')
        assert.strictEqual(retryingA.attempt, 1)
        assert.strictEqual(DateTime.toEpochMillis(retryingA.nextRunAt), fixedEpochMillis + 5_000 + 5 * 60_000)

        // 'b' (attempt 2 of 2) exhausts its budget on the same timeout and
        // fails terminally with the timeout error.
        const failedB = events.find((event) => event.type === 'job.failed' && event.jobId === 'b')
        assertTrue(failedB?.type === 'job.failed')
        assert.strictEqual(failedB.attempt, 2)
        assertTrue(failedB.failure.kind === 'expected')
        assertInstanceOf(failedB.failure.error, JobTimeoutError)
        assert.strictEqual(failedB.failure.error.jobName, 'timeout.batch')
      }).pipe(Effect.provide(layerFor(BatchJob)))
    }),
  )

  it.effect('delays settlement until a masked handler exits, settling the timeout exactly once', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      const masked = yield* Deferred.make<void>()
      const release = yield* Deferred.make<void>()
      const MaskJob = defineJob({ name: 'timeout.mask', queue: TimeoutQueue, input: Input })
      const MaskHandler = defineHandler(
        MaskJob,
        // The handler holds an uninterruptible mask across the whole run, so
        // the timeout cannot preempt it until the test releases the mask.
        () => Effect.uninterruptible(Deferred.succeed(masked, void 0).pipe(Effect.andThen(Deferred.await(release)))),
        { timeout: '5 seconds' },
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(MaskJob, { value: 'mask' })

        const seen = yield* Ref.make<readonly WorkerEvent[]>([])
        const session = yield* qffect.processJobs({ concurrency: 1, handlers: [MaskHandler] }).pipe(
          Stream.tap((event) => Ref.update(seen, (events) => [...events, event])),
          Stream.take(3),
          Stream.runCollect,
          Effect.forkChild,
        )

        // The handler is inside its mask when the timeout fires.
        yield* Deferred.await(masked)
        yield* TestClock.adjust(Duration.seconds(5))

        // Cooperative interruption: the claim/start events are live, but
        // nothing settles while the mask holds, so no record becomes claimable
        // elsewhere with the handler still running.
        assert.deepStrictEqual(
          (yield* Ref.get(seen)).map((event) => event.type),
          ['job.claimed', 'job.started'],
        )

        // The mask ends; the record settles exactly once, as a timeout.
        yield* Deferred.succeed(release, void 0)
        const events = yield* Fiber.join(session)
        assert.deepStrictEqual(
          events.map((event) => event.type),
          ['job.claimed', 'job.started', 'job.failed'],
        )
        const failed = events[2]
        assertTrue(failed?.type === 'job.failed')
        assertTrue(failed.failure.kind === 'expected')
        assertInstanceOf(failed.failure.error, JobTimeoutError)
      }).pipe(Effect.provide(layerFor(MaskJob)))
    }),
  )

  it.effect('leaves a handler without a timeout unbounded, outliving the lease under heartbeats', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      const started = yield* Deferred.make<void>()
      const LongJob = defineJob({ name: 'timeout.unbounded', queue: TimeoutQueue, input: Input })
      // No timeout: the run is unbounded, exactly as before this feature.
      const LongHandler = defineHandler(LongJob, () =>
        Deferred.succeed(started, void 0).pipe(Effect.andThen(Effect.sleep(Duration.seconds(45)))),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(LongJob, { value: 'long' })

        const session = yield* qffect
          .processJobs({ concurrency: 1, handlers: [LongHandler] })
          .pipe(Stream.take(3), Stream.runCollect, Effect.forkChild)
        yield* Deferred.await(started)
        // 45s outlives the 30s lease; heartbeats (every 10s) keep it alive, and
        // with no timeout declared the run simply completes.
        yield* TestClock.adjust(Duration.seconds(45))
        const events = yield* Fiber.join(session)
        assert.deepStrictEqual(
          events.map((event) => event.type),
          ['job.claimed', 'job.started', 'job.completed'],
        )
      }).pipe(Effect.provide(layerFor(LongJob)))
    }),
  )

  it.effect('rejects a non-positive or non-finite handler timeout at worker startup', () =>
    Effect.gen(function* () {
      const RejectJob = defineJob({ name: 'timeout.reject', queue: TimeoutQueue, input: Input })
      const cases: ReadonlyArray<{ timeout: Duration.Input; reason: RegExp }> = [
        { timeout: 0, reason: /^timeout must be greater than zero$/ },
        { timeout: -1, reason: /^timeout must not be negative$/ },
        { timeout: 'Infinity', reason: /^timeout must be finite$/ },
        { timeout: '1 fortnight' as never, reason: /^timeout must be a valid duration/ },
      ]

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        for (const { timeout, reason } of cases) {
          const error = yield* qffect
            .processJobs({ concurrency: 1, handlers: [defineHandler(RejectJob, () => Effect.void, { timeout })] })
            .pipe(Stream.take(1), Stream.runCollect, Effect.flip)
          assert.instanceOf(error, InvalidDefinitionError)
          assert.strictEqual(error.subject, 'handler for job timeout.reject')
          assert.match(error.reason, reason)
        }

        // A batch handler's timeout is validated on the same path.
        const batchError = yield* qffect
          .processJobs({
            concurrency: 1,
            handlers: [
              defineBatchHandler(RejectJob, { maxSize: 2, timeout: 0 }, ({ items }) =>
                Effect.succeed(items.map((item) => ({ jobId: item.ctx.jobId, result: Result.void }))),
              ),
            ],
          })
          .pipe(Stream.take(1), Stream.runCollect, Effect.flip)
        assert.instanceOf(batchError, InvalidDefinitionError)
        assert.strictEqual(batchError.reason, 'timeout must be greater than zero')
      }).pipe(Effect.provide(layerFor(RejectJob)))
    }),
  )

  it.effect('releases a timed run without consuming an attempt when the worker is interrupted', () =>
    Effect.gen(function* () {
      const started = yield* Deferred.make<void>()
      const InterruptJob = defineJob({ name: 'timeout.interrupt', queue: TimeoutQueue, input: Input })
      const InterruptHandler = defineHandler(
        InterruptJob,
        () => Deferred.succeed(started, void 0).pipe(Effect.andThen(Effect.never)),
        { timeout: '30 seconds' },
      )
      const layer = Qffect.layer({ jobs: [InterruptJob], queues: [TimeoutQueue] }).pipe(
        Layer.provideMerge(QffectStorageMemory),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const enqueued = yield* qffect.enqueue(InterruptJob, { value: 'job' })

        const worker = yield* Effect.forkChild(qffect.runWorker({ concurrency: 1, handlers: [InterruptHandler] }))
        yield* Deferred.await(started)
        // Interrupt mid-run, before the 30s budget could fire: teardown must
        // release the claim, not consume an attempt — the timeout arm changes
        // nothing here.
        yield* Fiber.interrupt(worker)

        const storage = yield* QffectStorage
        const now = yield* DateTime.now
        const reclaimed = yield* storage.claimBatch({
          queues: [{ name: TimeoutQueue.name, concurrency: TimeoutQueue.concurrency }],
          now,
          workerId: 'worker-after-interrupt',
          leaseToken: 'lease-after-interrupt',
          leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
          maxCount: 1,
        })
        assert.deepStrictEqual(
          reclaimed.map((record) => record.jobId),
          [enqueued.jobId],
        )
        assert.strictEqual(reclaimed[0]?.attempt, 1)
      }).pipe(Effect.provide(layer))
    }),
  )
})
