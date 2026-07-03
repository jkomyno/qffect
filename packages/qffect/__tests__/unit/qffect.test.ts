import { assert, describe, it } from '@effect/vitest'
import { assertDefined, assertInstanceOf, assertTrue } from '@effect/vitest/utils'
import {
  Cause,
  Config,
  ConfigProvider,
  Context,
  DateTime,
  Deferred,
  Duration,
  Effect,
  Fiber,
  Layer,
  Metric,
  Option,
  Random,
  Ref,
  Schema,
  Stream,
} from 'effect'
import { TestClock } from 'effect/testing'
import {
  EnqueueInputError,
  InvalidDefinitionError,
  InvalidEnqueueOptionsError,
  InvalidRuntimePolicyError,
  InvalidWorkerOptionsError,
  Qffect,
  QffectDefaultJobRetryPolicy,
  QffectHeartbeatInterval,
  QffectIdGenerator,
  QffectLeaseDuration,
  QffectLostJobsTotal,
  QffectPollInterval,
  QffectPriorityStarvationThreshold,
  QffectRunningJobsGauge,
  QffectRuntimePolicies,
  QffectStorageError,
  QffectStorage,
  PermanentFailureTypeId,
  QffectStorageTransientRetryPolicy,
  defineHandler,
  defineJob,
  defineQueue,
  isPermanentFailure,
  makeQueueSnapshot,
} from 'src'
import type { ClaimedJobRecord, RetryBackoff, StoredJobRecord } from 'src'
import type { ReleaseStorageRequest } from 'src'
import { recordClaimMetrics } from 'src/metrics'
import { QffectStorageMemory } from 'src/memory'
import { releaseClaims } from 'src/runtime/execution'

const PdfQueue = defineQueue({
  name: 'test',
  concurrency: 2,
})

const Input = Schema.Struct({
  value: Schema.String,
})

const fixedEpochMillis = Date.UTC(2024, 0, 2, 3, 4, 5, 6)

class UnitJobFailed extends Schema.TaggedErrorClass<UnitJobFailed>()('UnitJobFailed', {
  reason: Schema.String,
}) {}

class UnitJobRejected extends Schema.TaggedErrorClass<UnitJobRejected>()('UnitJobRejected', {
  reason: Schema.String,
}) {
  readonly [PermanentFailureTypeId] = true
}

const SucceedJob = defineJob({
  name: 'test.succeed',
  queue: PdfQueue,
  input: Input,
})

const SucceedHandler = defineHandler(SucceedJob, () => Effect.succeed(undefined))

const FailingJob = defineJob({
  name: 'test.fail',
  queue: PdfQueue,
  input: Input,
})

const FailingHandler = defineHandler(FailingJob, () => Effect.fail(new UnitJobFailed({ reason: 'boom' })))

const MixedFailureJob = defineJob({
  name: 'test.mixed-failure',
  queue: PdfQueue,
  input: Input,
})

const MixedFailureHandler = defineHandler(MixedFailureJob, () =>
  Effect.failCause(
    Cause.fromReasons([
      Cause.makeFailReason(new UnitJobFailed({ reason: 'expected' })),
      Cause.makeDieReason(new Error('defect')),
    ]),
  ),
)

const layerFor = (...jobs: Parameters<typeof Qffect.layer>[0]['jobs']) =>
  Qffect.layer({
    jobs,
    queues: [PdfQueue],
  }).pipe(Layer.provide(QffectStorageMemory))

const makeStoredRecord = (jobId: string, now: DateTime.Utc, maxAttempts = 1): StoredJobRecord => ({
  jobId,
  jobName: SucceedJob.name,
  queueName: PdfQueue.name,
  input: { value: jobId },
  state: 'queued',
  attempt: 1,
  maxAttempts,
  retryPolicy: { attempts: maxAttempts },
  priority: 0,
  enqueuedAt: now,
  runAt: now,
})

describe('Qffect memory runtime', () => {
  it.effect('rejects invalid definitions when the layer is built', () =>
    Effect.gen(function* () {
      const layer = Qffect.layer({
        jobs: [],
        queues: [defineQueue({ name: 'paused', concurrency: 0 })],
      }).pipe(Layer.provide(QffectStorageMemory))

      const error = yield* Effect.gen(function* () {
        yield* Qffect
      }).pipe(Effect.provide(layer), Effect.flip)

      assert.instanceOf(error, InvalidDefinitionError)
      assert.strictEqual(error.subject, 'queue paused')
    }),
  )

  it.effect('rejects a job whose queue is not the registered queue object when the layer is built', () =>
    Effect.gen(function* () {
      const RegisteredQueue = defineQueue({ name: 'test.queue-identity', concurrency: 1 })
      const DivergentQueue = defineQueue({ name: RegisteredQueue.name, concurrency: 1 })
      const DivergentQueueJob = defineJob({
        name: 'test.queue-identity.job',
        queue: DivergentQueue,
        input: Input,
      })
      const layer = Qffect.layer({
        jobs: [DivergentQueueJob],
        queues: [RegisteredQueue],
      }).pipe(Layer.provide(QffectStorageMemory))

      const error = yield* Effect.gen(function* () {
        yield* Qffect
      }).pipe(Effect.provide(layer), Effect.flip)

      assertInstanceOf(error, InvalidDefinitionError)
      assert.strictEqual(error.subject, 'job test.queue-identity.job')
      assert.strictEqual(error.reason, 'queue test.queue-identity is not the registered queue definition')
    }),
  )

  it.effect('rejects retry backoff values that violate their strategy invariants when the layer is built', () =>
    Effect.gen(function* () {
      const cases: ReadonlyArray<{ backoff: RetryBackoff; reason: RegExp }> = [
        {
          backoff: { strategy: 'fixed', delay: '1 fortnight' as never },
          reason: /^retry\.backoff\.delay must be a valid duration/,
        },
        { backoff: { strategy: 'fixed', delay: 'Infinity' }, reason: /^retry\.backoff\.delay must be finite$/ },
        {
          backoff: { strategy: 'fixed', delay: Number.NEGATIVE_INFINITY },
          reason: /^retry\.backoff\.delay must be finite$/,
        },
        { backoff: { strategy: 'fixed', delay: -1 }, reason: /^retry\.backoff\.delay must not be negative$/ },
        {
          backoff: { strategy: 'exponential', baseDelay: '1 eon' as never },
          reason: /^retry\.backoff\.baseDelay must be a valid duration/,
        },
        {
          backoff: { strategy: 'exponential', baseDelay: 0 },
          reason: /^retry\.backoff\.baseDelay must be greater than zero$/,
        },
        {
          backoff: { strategy: 'exponential', baseDelay: 'Infinity' },
          reason: /^retry\.backoff\.baseDelay must be finite$/,
        },
        {
          backoff: { strategy: 'exponential', baseDelay: '1 second', factor: 0 },
          reason: /^retry\.backoff\.factor must be a finite number greater than zero, got 0$/,
        },
        {
          backoff: { strategy: 'exponential', baseDelay: '1 second', factor: Number.POSITIVE_INFINITY },
          reason: /^retry\.backoff\.factor must be a finite number greater than zero, got Infinity$/,
        },
        {
          backoff: { strategy: 'exponential', baseDelay: '1 second', maxDelay: 0 },
          reason: /^retry\.backoff\.maxDelay must be greater than zero$/,
        },
        {
          backoff: { strategy: 'exponential', baseDelay: '1 second', maxDelay: '500 millis' },
          reason: /^retry\.backoff\.maxDelay must not be less than baseDelay$/,
        },
        {
          backoff: { strategy: 'linear' } as never,
          reason: /^retry\.backoff\.strategy must be "fixed" or "exponential", got linear$/,
        },
      ]
      yield* Effect.forEach(cases, ({ backoff, reason }) =>
        Effect.gen(function* () {
          const queue = defineQueue({ name: 'delayed', concurrency: 1, retry: { attempts: 2, backoff } })
          const queueError = yield* Effect.gen(function* () {
            yield* Qffect
          }).pipe(
            Effect.provide(Qffect.layer({ jobs: [], queues: [queue] }).pipe(Layer.provide(QffectStorageMemory))),
            Effect.flip,
          )
          assert.instanceOf(queueError, InvalidDefinitionError)
          assert.strictEqual(queueError.subject, 'queue delayed')
          assert.match(queueError.reason, reason)

          const job = defineJob({
            name: 'test.delayed',
            queue: PdfQueue,
            input: Input,
            retry: { attempts: 2, backoff },
          })
          const jobError = yield* Effect.gen(function* () {
            yield* Qffect
          }).pipe(Effect.provide(layerFor(job)), Effect.flip)
          assert.instanceOf(jobError, InvalidDefinitionError)
          assert.strictEqual(jobError.subject, 'job test.delayed')
          assert.match(jobError.reason, reason)
        }),
      )
    }),
  )

  it.effect('rejects invalid enqueue delays with a typed error', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect

      const malformed = yield* qffect
        .enqueue(SucceedJob, { value: 'x' }, { delay: '1 fortnight' as never })
        .pipe(Effect.flip)
      assert.instanceOf(malformed, InvalidEnqueueOptionsError)
      assert.strictEqual(malformed.subject, 'delay')
      assert.match(malformed.reason, /^must be a valid duration/)

      const negative = yield* qffect.enqueue(SucceedJob, { value: 'x' }, { delay: '-5 seconds' }).pipe(Effect.flip)
      assert.instanceOf(negative, InvalidEnqueueOptionsError)
      assert.strictEqual(negative.subject, 'delay')
      assert.strictEqual(negative.reason, 'must not be negative')
    }).pipe(Effect.provide(layerFor(SucceedJob))),
  )

  it.effect('releases claimed jobs when a concurrent worker is interrupted mid-run', () =>
    Effect.gen(function* () {
      const bothStarted = yield* Deferred.make<void>()
      let runs = 0
      const SlowJob = defineJob({
        name: 'test.slow',
        queue: PdfQueue,
        input: Input,
      })
      const SlowHandler = defineHandler(SlowJob, () =>
        Effect.gen(function* () {
          runs += 1
          if (runs === 2) {
            yield* Deferred.succeed(bothStarted, void 0)
          }
          if (runs <= 2) {
            yield* Effect.never
          }
        }),
      )
      const layer = Qffect.layer({ jobs: [SlowJob], queues: [PdfQueue] }).pipe(Layer.provideMerge(QffectStorageMemory))

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const first = yield* qffect.enqueue(SlowJob, { value: 'slow-1' })
        const second = yield* qffect.enqueue(SlowJob, { value: 'slow-2' })

        const worker = yield* Effect.forkChild(qffect.runWorker({ concurrency: 2, handlers: [SlowHandler] }))
        yield* Deferred.await(bothStarted)
        yield* Fiber.interrupt(worker)

        // The interrupted claims went back to `queued` before interrupt
        // returned, without consuming attempts.
        const storage = yield* QffectStorage
        const now = yield* DateTime.now
        const reclaimed = yield* storage.claimBatch({
          queues: [{ name: PdfQueue.name, concurrency: PdfQueue.concurrency }],
          now,
          workerId: 'worker-after-interrupt',
          leaseToken: 'lease-after-interrupt',
          leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
          maxCount: 2,
        })
        assert.deepStrictEqual(
          reclaimed.map((record) => record.jobId).toSorted(),
          [first.jobId, second.jobId].toSorted(),
        )
        assert.deepStrictEqual(
          reclaimed.map((record) => record.attempt),
          [1, 1],
        )
      }).pipe(Effect.provide(layer))
    }),
  )

  it.effect('keeps the running jobs gauge balanced when an interrupted unit and worker teardown both release', () =>
    Effect.gen(function* () {
      const handlerStarted = yield* Deferred.make<void>()
      const releaseOutcomes: string[] = []
      let claimCount = 0
      const BlockingJob = defineJob({
        name: 'test.interrupted-gauge',
        queue: PdfQueue,
        input: Input,
      })
      const BlockingHandler = defineHandler(BlockingJob, () =>
        Effect.gen(function* () {
          yield* Deferred.succeed(handlerStarted, void 0)
          yield* Effect.never
        }),
      )
      const ReleaseTrackingMemoryStorage = Layer.effect(
        QffectStorage,
        Effect.gen(function* () {
          const memory = yield* QffectStorage
          return QffectStorage.of({
            ...memory,
            claimBatch: (request) =>
              Effect.gen(function* () {
                if (claimCount > 0) {
                  return []
                }
                const claimed = yield* memory.claimBatch(request)
                claimCount += claimed.length
                return claimed
              }),
            release: (request) =>
              memory
                .release(request)
                .pipe(Effect.tap((outcome) => Effect.sync(() => void releaseOutcomes.push(outcome)))),
          })
        }).pipe(Effect.provide(QffectStorageMemory)),
      )
      const layer = Qffect.layer({ jobs: [BlockingJob], queues: [PdfQueue] }).pipe(
        Layer.provideMerge(ReleaseTrackingMemoryStorage),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(BlockingJob, { value: 'blocked' })

        const worker = yield* Effect.forkChild(qffect.runWorker({ concurrency: 1, handlers: [BlockingHandler] }))
        yield* Deferred.await(handlerStarted)
        // The handler can signal before `forkUnit` has registered the unit
        // fiber; yield so teardown interrupts the registered unit first, then
        // sweeps the same active claim.
        yield* Effect.yieldNow
        yield* Fiber.interrupt(worker)

        assert.deepStrictEqual(releaseOutcomes, ['applied', 'stale'])
        const runningMetric = yield* Metric.value(
          Metric.withAttributes(QffectRunningJobsGauge, {
            'qffect.job.name': BlockingJob.name,
            'qffect.queue.name': PdfQueue.name,
          }),
        )
        assert.strictEqual(runningMetric.value, 0)
      }).pipe(Effect.provide(layer), Effect.provideService(Metric.MetricRegistry, new Map()))
    }),
  )

  it.effect('keeps the worker stream alive when a handler interrupts only its own unit', () =>
    Effect.gen(function* () {
      let invocations = 0
      const SelfInterruptJob = defineJob({
        name: 'test.self-interrupt',
        queue: PdfQueue,
        input: Input,
      })
      const SelfInterruptHandler = defineHandler(SelfInterruptJob, () =>
        Effect.gen(function* () {
          invocations += 1
          if (invocations === 1) {
            return yield* Effect.interrupt
          }
        }),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const enqueued = yield* qffect.enqueue(SelfInterruptJob, { value: 'once' })

        const events = yield* qffect
          .processJobs({ concurrency: 1, handlers: [SelfInterruptHandler] })
          .pipe(Stream.take(5), Stream.runCollect)

        assert.deepStrictEqual(
          events.map((event) => event.type),
          ['job.claimed', 'job.started', 'job.claimed', 'job.started', 'job.completed'],
        )
        assert.strictEqual(invocations, 2)

        const firstStarted = events[1]
        assertTrue(firstStarted?.type === 'job.started')
        assert.strictEqual(firstStarted.jobId, enqueued.jobId)
        assert.strictEqual(firstStarted.attempt, 1)

        const secondStarted = events[3]
        assertTrue(secondStarted?.type === 'job.started')
        assert.strictEqual(secondStarted.jobId, enqueued.jobId)
        assert.strictEqual(secondStarted.attempt, 1)

        const completed = events[4]
        assertTrue(completed?.type === 'job.completed')
        assert.strictEqual(completed.jobId, enqueued.jobId)
        assert.strictEqual(completed.attempt, 1)
      }).pipe(Effect.provide(layerFor(SelfInterruptJob)))
    }),
  )

  it.effect('does not decrement the running jobs gauge for stale release outcomes', () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe('2024-01-02T03:04:05.006Z')
      const record: ClaimedJobRecord = {
        jobId: 'release-stale-gauge',
        jobName: 'test.release-stale-gauge',
        queueName: PdfQueue.name,
        input: { value: 'release-stale-gauge' },
        state: 'running',
        attempt: 1,
        maxAttempts: 1,
        retryPolicy: { attempts: 1 },
        priority: 0,
        enqueuedAt: now,
        runAt: now,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
        lastHeartbeatAt: now,
      }
      const releaseOutcomes = ['applied', 'stale'] as const
      let releaseIndex = 0
      const storage = QffectStorage.of({
        enqueueBatch: Effect.fn('ReleaseGaugeStorage.enqueueBatch')(() => Effect.die('not used')),
        claimBatch: Effect.fn('ReleaseGaugeStorage.claimBatch')(() => Effect.die('not used')),
        heartbeat: Effect.fn('ReleaseGaugeStorage.heartbeat')(() => Effect.die('not used')),
        updateProgress: Effect.fn('ReleaseGaugeStorage.updateProgress')(() => Effect.die('not used')),
        complete: Effect.fn('ReleaseGaugeStorage.complete')(() => Effect.die('not used')),
        retry: Effect.fn('ReleaseGaugeStorage.retry')(() => Effect.die('not used')),
        fail: Effect.fn('ReleaseGaugeStorage.fail')(() => Effect.die('not used')),
        release: Effect.fn('ReleaseGaugeStorage.release')(() =>
          Effect.sync(() => releaseOutcomes[releaseIndex++] ?? 'stale'),
        ),
        pruneTerminalRecords: Effect.fn('ReleaseGaugeStorage.pruneTerminalRecords')(() => Effect.die('not used')),
        inspectQueues: Effect.fn('ReleaseGaugeStorage.inspectQueues')(() => Effect.die('not used')),
        setQueuePaused: Effect.fn('ReleaseGaugeStorage.setQueuePaused')(() => Effect.die('not used')),
      })

      yield* recordClaimMetrics([record])
      yield* releaseClaims(storage, [record])
      yield* releaseClaims(storage, [record])

      const runningMetric = yield* Metric.value(
        Metric.withAttributes(QffectRunningJobsGauge, {
          'qffect.job.name': record.jobName,
          'qffect.queue.name': record.queueName,
        }),
      )
      assert.strictEqual(releaseIndex, 2)
      assert.strictEqual(runningMetric.value, 0)
    }).pipe(Effect.provideService(Metric.MetricRegistry, new Map())),
  )

  it.effect('drains in-flight claims when a finite consumer closes the worker stream mid-poll', () =>
    Effect.gen(function* () {
      const slowStarted = yield* Deferred.make<void>()
      const FastJob = defineJob({
        name: 'test.finite-fast',
        queue: PdfQueue,
        input: Input,
      })
      const SlowJob = defineJob({
        name: 'test.finite-slow',
        queue: PdfQueue,
        input: Input,
      })
      const FastHandler = defineHandler(FastJob, () => Effect.void)
      const SlowHandler = defineHandler(SlowJob, () =>
        Effect.gen(function* () {
          yield* Deferred.succeed(slowStarted, void 0)
          yield* Effect.never
        }),
      )
      const layer = Qffect.layer({ jobs: [FastJob, SlowJob], queues: [PdfQueue] }).pipe(
        Layer.provideMerge(QffectStorageMemory),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(FastJob, { value: 'fast' })
        const slow = yield* qffect.enqueue(SlowJob, { value: 'slow' })

        const consumer = yield* qffect
          .processJobs({ concurrency: 2, handlers: [FastHandler, SlowHandler] })
          .pipe(Stream.take(1), Stream.runCollect, Effect.forkChild)
        yield* Deferred.await(slowStarted)
        const events = yield* Fiber.join(consumer)
        assert.lengthOf(events, 1)

        const storage = yield* QffectStorage
        const now = yield* DateTime.now
        const reclaimed = yield* storage.claimBatch({
          queues: [{ name: PdfQueue.name, concurrency: PdfQueue.concurrency }],
          now,
          workerId: 'worker-after-finite-consumer',
          leaseToken: 'lease-after-finite-consumer',
          leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
          maxCount: 2,
        })
        assert.deepStrictEqual(
          reclaimed.map((record) => record.jobId),
          [slow.jobId],
        )
        assert.strictEqual(reclaimed[0]?.attempt, 1)
      }).pipe(Effect.provide(layer))
    }),
  )

  it.effect('releases claimed jobs when interruption lands after claimBatch returns to storage', () =>
    Effect.gen(function* () {
      const claimBlocked = yield* Deferred.make<void>()
      const claimMayReturn = yield* Deferred.make<void>()
      const interruptReturned = yield* Deferred.make<void>()
      const SlowJob = defineJob({
        name: 'test.claim-window',
        queue: PdfQueue,
        input: Input,
      })
      const SlowHandler = defineHandler(SlowJob, () => Effect.never)
      const BlockingClaimStorage = Layer.effect(
        QffectStorage,
        Effect.gen(function* () {
          const memory = yield* QffectStorage
          return QffectStorage.of({
            ...memory,
            claimBatch: (request) =>
              memory.claimBatch(request).pipe(
                Effect.tap(() => Deferred.succeed(claimBlocked, void 0)),
                Effect.tap(() => Deferred.await(claimMayReturn)),
              ),
          })
        }).pipe(Effect.provide(QffectStorageMemory)),
      )
      const layer = Qffect.layer({ jobs: [SlowJob], queues: [PdfQueue] }).pipe(Layer.provideMerge(BlockingClaimStorage))

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const first = yield* qffect.enqueue(SlowJob, { value: 'blocked-1' })
        const second = yield* qffect.enqueue(SlowJob, { value: 'blocked-2' })

        const worker = yield* Effect.forkChild(qffect.runWorker({ concurrency: 2, handlers: [SlowHandler] }))
        yield* Deferred.await(claimBlocked)
        const interrupt = yield* Fiber.interrupt(worker).pipe(
          Effect.tap(() => Deferred.succeed(interruptReturned, void 0)),
          Effect.forkChild,
        )
        const returnedBeforeClaimFinished = yield* Deferred.poll(interruptReturned)
        assertTrue(Option.isNone(returnedBeforeClaimFinished))
        yield* Deferred.succeed(claimMayReturn, void 0)
        yield* Fiber.join(interrupt)

        const storage = yield* QffectStorage
        const now = yield* DateTime.now
        const reclaimed = yield* storage.claimBatch({
          queues: [{ name: PdfQueue.name, concurrency: PdfQueue.concurrency }],
          now,
          workerId: 'worker-after-claim-window',
          leaseToken: 'lease-after-claim-window',
          leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
          maxCount: 2,
        })
        assert.deepStrictEqual(
          reclaimed.map((record) => record.jobId).toSorted(),
          [first.jobId, second.jobId].toSorted(),
        )
        assert.deepStrictEqual(
          reclaimed.map((record) => record.attempt),
          [1, 1],
        )
      }).pipe(Effect.provide(layer))
    }),
  )

  it.effect('fails the worker stream when a heartbeat storage error exhausts retries', () =>
    Effect.gen(function* () {
      const handlerStarted = yield* Deferred.make<void>()
      const handlerInterrupted = yield* Ref.make(false)
      const HeartbeatJob = defineJob({
        name: 'test.heartbeat-storage-failure',
        queue: PdfQueue,
        input: Input,
      })
      const HeartbeatHandler = defineHandler(HeartbeatJob, () =>
        Deferred.succeed(handlerStarted, void 0).pipe(
          Effect.andThen(Effect.never),
          Effect.onInterrupt(() => Ref.set(handlerInterrupted, true)),
        ),
      )
      const HeartbeatFailingStorage = Layer.effect(
        QffectStorage,
        Effect.gen(function* () {
          const memory = yield* QffectStorage
          return QffectStorage.of({
            ...memory,
            heartbeat: Effect.fn('HeartbeatFailingStorage.heartbeat')(() =>
              Effect.fail(new QffectStorageError({ operation: 'heartbeat', message: 'heartbeat storage failed' })),
            ),
          })
        }).pipe(Effect.provide(QffectStorageMemory)),
      )
      const layer = Qffect.layer({ jobs: [HeartbeatJob], queues: [PdfQueue] }).pipe(
        Layer.provideMerge(HeartbeatFailingStorage),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const enqueued = yield* qffect.enqueue(HeartbeatJob, { value: 'blocked' })
        const worker = yield* Effect.forkChild(
          qffect.runWorker({ concurrency: 1, workerId: 'worker-heartbeat-failure', handlers: [HeartbeatHandler] }),
        )

        yield* Deferred.await(handlerStarted)
        const heartbeatInterval = yield* QffectHeartbeatInterval
        yield* TestClock.adjust(heartbeatInterval)

        const error = yield* Fiber.join(worker).pipe(Effect.flip)
        assertInstanceOf(error, QffectStorageError)
        assert.strictEqual(error.operation, 'heartbeat')

        assertTrue(yield* Ref.get(handlerInterrupted))

        const storage = yield* QffectStorage
        const now = yield* DateTime.now
        const reclaimed = yield* storage.claimBatch({
          queues: [{ name: PdfQueue.name, concurrency: PdfQueue.concurrency }],
          now,
          workerId: 'worker-after-heartbeat-failure',
          leaseToken: 'lease-after-heartbeat-failure',
          leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
          maxCount: 1,
        })
        const reclaimedRecord = reclaimed[0]
        assertDefined(reclaimedRecord)
        assert.strictEqual(reclaimedRecord.jobId, enqueued.jobId)
        assert.strictEqual(reclaimedRecord.attempt, 1)
      }).pipe(Effect.provide(layer))
    }),
  )

  it.effect('rejects invalid enqueue input with a typed error', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const error = yield* qffect
        .enqueue(SucceedJob, { value: 1 } as never)
        .pipe(Effect.catchTag('EnqueueInputError', (cause) => Effect.succeed(cause)))

      assert.instanceOf(error, EnqueueInputError)
      assert.strictEqual(error.jobName, 'test.succeed')
      assert.isAtLeast(error.issues.length, 1)
    }).pipe(Effect.provide(layerFor(SucceedJob))),
  )

  it.effect('exposes an opaque execution id that changes when a job is claimed again', () =>
    Effect.gen(function* () {
      const observed: { readonly attempt: number; readonly executionId: string; readonly jobId: string }[] = []
      const ExecutionJob = defineJob({
        name: 'test.execution-id',
        queue: PdfQueue,
        input: Input,
        retry: { attempts: 2 },
      })
      const ExecutionHandler = defineHandler(ExecutionJob, ({ ctx }) =>
        Effect.gen(function* () {
          observed.push({ attempt: ctx.attempt, executionId: ctx.executionId, jobId: ctx.jobId })
          if (ctx.attempt === 1) {
            return yield* new UnitJobFailed({ reason: 'retry once' })
          }
        }),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const enqueued = yield* qffect.enqueue(ExecutionJob, { value: 'record' })

        const firstRun = yield* qffect
          .processJobs({ concurrency: 1, workerId: 'worker-execution-id', handlers: [ExecutionHandler] })
          .pipe(Stream.take(3), Stream.runCollect)
        assertTrue(firstRun[2]?.type === 'job.retrying')

        const secondRun = yield* qffect
          .processJobs({ concurrency: 1, workerId: 'worker-execution-id', handlers: [ExecutionHandler] })
          .pipe(Stream.take(3), Stream.runCollect)
        assertTrue(secondRun[2]?.type === 'job.completed')
        assert.lengthOf(observed, 2)

        const first = observed[0]
        const second = observed[1]
        assertDefined(first)
        assertDefined(second)
        assert.strictEqual(first.jobId, enqueued.jobId)
        assert.strictEqual(second.jobId, enqueued.jobId)
        assert.deepStrictEqual(
          observed.map((entry) => entry.attempt),
          [1, 2],
        )
        assert.notStrictEqual(first.executionId, second.executionId)
        assert.isNotEmpty(first.executionId)
        assert.isNotEmpty(second.executionId)
      }).pipe(Effect.provide(layerFor(ExecutionJob)))
    }),
  )

  it.effect('rejects heartbeat intervals that are not shorter than the lease duration', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const error = yield* qffect
        .processJobs({ concurrency: 1, handlers: [SucceedHandler] })
        .pipe(
          Stream.take(1),
          Stream.runCollect,
          Effect.provideService(QffectHeartbeatInterval, Duration.seconds(30)),
          Effect.provideService(QffectLeaseDuration, Duration.seconds(30)),
          Effect.flip,
        )

      assert.instanceOf(error, InvalidWorkerOptionsError)
      assert.strictEqual(error.subject, 'heartbeat interval')
    }).pipe(Effect.provide(layerFor(SucceedJob))),
  )

  it.effect('rejects programmatic storage retry budgets that exceed the heartbeat lease envelope', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const error = yield* qffect.processJobs({ concurrency: 1, handlers: [SucceedHandler] }).pipe(
        Stream.take(1),
        Stream.runCollect,
        Effect.provideService(QffectHeartbeatInterval, Duration.seconds(1)),
        Effect.provideService(QffectLeaseDuration, Duration.seconds(2)),
        Effect.provideService(QffectStorageTransientRetryPolicy, {
          times: 3,
          baseDelay: Duration.seconds(1),
          jitter: false,
        }),
        Effect.flip,
      )

      assertInstanceOf(error, InvalidWorkerOptionsError)
      assert.strictEqual(error.subject, 'storage transient retry budget')
      assert.strictEqual(error.reason, 'must stay below leaseDuration minus heartbeatInterval')
    }).pipe(Effect.provide(layerFor(SucceedJob))),
  )

  it.effect('rejects worker concurrency that is not a positive integer', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      yield* Effect.forEach([0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY], (concurrency) =>
        Effect.gen(function* () {
          const error = yield* qffect
            .processJobs({ concurrency, handlers: [SucceedHandler] })
            .pipe(Stream.take(1), Stream.runCollect, Effect.flip)

          assert.instanceOf(error, InvalidWorkerOptionsError)
          assert.strictEqual(error.subject, 'concurrency')
          assert.strictEqual(error.reason, `must be a positive integer, got ${concurrency}`)
        }),
      )
    }).pipe(Effect.provide(layerFor(SucceedJob))),
  )

  it.effect('loads runtime policy references from QFFECT environment config', () =>
    Effect.gen(function* () {
      const defaultRetry = yield* QffectDefaultJobRetryPolicy
      const storageRetry = yield* QffectStorageTransientRetryPolicy
      const pollInterval = yield* QffectPollInterval
      const leaseDuration = yield* QffectLeaseDuration
      const heartbeatInterval = yield* QffectHeartbeatInterval
      const starvationThreshold = yield* QffectPriorityStarvationThreshold

      assert.deepStrictEqual(defaultRetry, {
        attempts: 4,
        backoff: { strategy: 'fixed', delayMillis: 250, jitter: false },
      })
      assert.strictEqual(storageRetry.times, 2)
      assert.strictEqual(Duration.toMillis(storageRetry.baseDelay), 500)
      assert.isFalse(storageRetry.jitter)
      assert.strictEqual(Duration.toMillis(pollInterval), 1_500)
      assert.strictEqual(Duration.toMillis(leaseDuration), 10_000)
      assert.strictEqual(Duration.toMillis(heartbeatInterval), 2_000)
      assertTrue(starvationThreshold !== 'unbounded')
      assert.strictEqual(Duration.toMillis(starvationThreshold), 120_000)
    }).pipe(
      Effect.provide(
        QffectRuntimePolicies.layerProvider(
          ConfigProvider.fromEnv({
            env: {
              QFFECT_DEFAULT_JOB_RETRY_ATTEMPTS: '4',
              QFFECT_DEFAULT_JOB_RETRY_BACKOFF: '{"strategy":"fixed","delay":"250 millis"}',
              QFFECT_STORAGE_TRANSIENT_RETRY_TIMES: '2',
              QFFECT_STORAGE_TRANSIENT_RETRY_BASE_DELAY: '500 millis',
              QFFECT_STORAGE_TRANSIENT_RETRY_JITTER: 'false',
              QFFECT_POLL_INTERVAL: '1500 millis',
              QFFECT_LEASE_DURATION: '10 seconds',
              QFFECT_HEARTBEAT_INTERVAL: '2 seconds',
              QFFECT_PRIORITY_STARVATION_THRESHOLD: '2 minutes',
            },
          }),
        ),
      ),
    ),
  )

  it.effect('resolves the priority starvation threshold, including the unbounded opt-out', () =>
    Effect.gen(function* () {
      const fromConfig = yield* QffectPriorityStarvationThreshold.pipe(
        Effect.provide(
          QffectRuntimePolicies.layerProvider(
            ConfigProvider.fromEnv({ env: { QFFECT_PRIORITY_STARVATION_THRESHOLD: 'unbounded' } }),
          ),
        ),
      )
      assert.strictEqual(fromConfig, 'unbounded')

      const fromDefault = yield* QffectPriorityStarvationThreshold.pipe(
        Effect.provide(QffectRuntimePolicies.layerProvider(ConfigProvider.fromEnv({ env: {} }))),
      )
      assertTrue(fromDefault !== 'unbounded')
      assert.strictEqual(Duration.toMillis(fromDefault), 300_000)
    }),
  )

  it.effect('rejects invalid runtime policy config while building the policy layer', () =>
    Effect.gen(function* () {
      const provider = ConfigProvider.fromEnv({
        env: {
          QFFECT_HEARTBEAT_INTERVAL: '30 seconds',
          QFFECT_LEASE_DURATION: '30 seconds',
        },
      })
      const error = yield* Effect.gen(function* () {
        yield* QffectPollInterval
      }).pipe(Effect.provide(QffectRuntimePolicies.layerProvider(provider)), Effect.flip)

      assert.instanceOf(error, InvalidRuntimePolicyError)
      assert.strictEqual(error.subject, 'heartbeatInterval')
    }),
  )

  it.effect('does not fall back to defaults for malformed runtime policy config', () =>
    Effect.gen(function* () {
      const provider = ConfigProvider.fromEnv({
        env: {
          QFFECT_DEFAULT_JOB_RETRY_ATTEMPTS: 'not-an-int',
        },
      })
      const error = yield* Effect.gen(function* () {
        yield* QffectDefaultJobRetryPolicy
      }).pipe(Effect.provide(QffectRuntimePolicies.layerProvider(provider)), Effect.flip)

      assert.instanceOf(error, Config.ConfigError)
    }),
  )

  it.effect('rejects out-of-range runtime policy config through Schema-backed config validation', () =>
    Effect.gen(function* () {
      const provider = ConfigProvider.fromEnv({
        env: {
          QFFECT_DEFAULT_JOB_RETRY_ATTEMPTS: '0',
        },
      })
      const error = yield* Effect.gen(function* () {
        yield* QffectDefaultJobRetryPolicy
      }).pipe(Effect.provide(QffectRuntimePolicies.layerProvider(provider)), Effect.flip)

      assert.instanceOf(error, Config.ConfigError)
    }),
  )

  it.effect('rejects storage retry budgets that exceed the heartbeat lease envelope', () =>
    Effect.gen(function* () {
      // 10s base * (2^3 - 1) * 1.2 jitter = 84s worst case, far beyond the
      // default 30s lease minus 10s heartbeat envelope.
      const provider = ConfigProvider.fromEnv({
        env: {
          QFFECT_STORAGE_TRANSIENT_RETRY_BASE_DELAY: '10 seconds',
        },
      })
      const error = yield* Effect.gen(function* () {
        yield* QffectStorageTransientRetryPolicy
      }).pipe(Effect.provide(QffectRuntimePolicies.layerProvider(provider)), Effect.flip)

      assert.instanceOf(error, InvalidRuntimePolicyError)
      assert.strictEqual(error.subject, 'storageTransientRetryBudget')
    }),
  )

  it.effect('falls back to built-in policy defaults when nothing is provided', () =>
    Effect.gen(function* () {
      const defaultRetry = yield* QffectDefaultJobRetryPolicy
      const pollInterval = yield* QffectPollInterval

      assert.strictEqual(defaultRetry.attempts, QffectRuntimePolicies.defaults.defaultJobRetryAttempts)
      assert.strictEqual(Duration.toMillis(pollInterval), 1_000)
    }),
  )

  it.effect('lets programmatic overrides win over config-derived policy values', () =>
    Effect.gen(function* () {
      const pollInterval = yield* QffectPollInterval
      assert.strictEqual(Duration.toMillis(pollInterval), 3_000)
    }).pipe(
      // Innermost provision wins: the value provided closest to the read
      // beats the config-derived layer wrapped around it.
      Effect.provideService(QffectPollInterval, Duration.seconds(3)),
      Effect.provide(
        QffectRuntimePolicies.layerProvider(ConfigProvider.fromEnv({ env: { QFFECT_POLL_INTERVAL: '30 seconds' } })),
      ),
    ),
  )

  it.effect('rejects zero, negative, and non-finite policy durations', () =>
    Effect.gen(function* () {
      const invalidEnvs: ReadonlyArray<Record<string, string>> = [
        { QFFECT_POLL_INTERVAL: '0 seconds' },
        { QFFECT_LEASE_DURATION: '-1 seconds' },
        { QFFECT_STORAGE_TRANSIENT_RETRY_BASE_DELAY: 'Infinity' },
      ]
      for (const env of invalidEnvs) {
        const error = yield* Effect.gen(function* () {
          yield* QffectPollInterval
        }).pipe(Effect.provide(QffectRuntimePolicies.layerProvider(ConfigProvider.fromEnv({ env }))), Effect.flip)

        assert.instanceOf(error, Config.ConfigError)
      }
    }),
  )

  it.effect('accepts a zero fixed retry delay and sub-millisecond retry base delays', () =>
    Effect.gen(function* () {
      const defaultRetry = yield* QffectDefaultJobRetryPolicy
      const storageRetry = yield* QffectStorageTransientRetryPolicy

      // Zero is meaningful for a fixed retry delay (retry immediately), and a
      // nanos-backed base delay must pass the budget check, not crash it.
      assertTrue(defaultRetry.backoff?.strategy === 'fixed')
      assert.strictEqual(defaultRetry.backoff.delayMillis, 0)
      assert.strictEqual(Duration.toMillis(storageRetry.baseDelay), 0.5)
    }).pipe(
      Effect.provide(
        QffectRuntimePolicies.layerProvider(
          ConfigProvider.fromEnv({
            env: {
              QFFECT_DEFAULT_JOB_RETRY_BACKOFF: '{"strategy":"fixed","delay":0}',
              QFFECT_STORAGE_TRANSIENT_RETRY_BASE_DELAY: '500 micros',
            },
          }),
        ),
      ),
    ),
  )

  it.effect('rejects default retry backoff config that is malformed or outside the closed variants', () =>
    Effect.gen(function* () {
      const invalidEnvs: ReadonlyArray<Record<string, string>> = [
        // Not JSON at all: the old plain-duration spelling must not decode.
        { QFFECT_DEFAULT_JOB_RETRY_BACKOFF: '250 millis' },
        // A strategy outside the closed set is rejected, never interpreted.
        { QFFECT_DEFAULT_JOB_RETRY_BACKOFF: '{"strategy":"linear","delay":"1 second"}' },
        // Schedule-shaped escape hatches do not exist.
        { QFFECT_DEFAULT_JOB_RETRY_BACKOFF: '{"schedule":"exponential"}' },
        // Variant decodes, but the strategy invariants fail.
        {
          QFFECT_DEFAULT_JOB_RETRY_BACKOFF: '{"strategy":"exponential","baseDelay":"1 second","maxDelay":"500 millis"}',
        },
        { QFFECT_DEFAULT_JOB_RETRY_BACKOFF: '{"strategy":"exponential","baseDelay":"1 second","factor":0}' },
        { QFFECT_DEFAULT_JOB_RETRY_BACKOFF: '{"strategy":"fixed","delay":"-1 seconds"}' },
      ]
      for (const env of invalidEnvs) {
        const error = yield* Effect.gen(function* () {
          yield* QffectDefaultJobRetryPolicy
        }).pipe(Effect.provide(QffectRuntimePolicies.layerProvider(ConfigProvider.fromEnv({ env }))), Effect.flip)

        assert.instanceOf(error, Config.ConfigError)
      }
    }),
  )

  it.effect('rejects the removed QFFECT_DEFAULT_JOB_RETRY_DELAY variable instead of silently ignoring it', () =>
    Effect.gen(function* () {
      const provider = ConfigProvider.fromEnv({
        env: {
          QFFECT_DEFAULT_JOB_RETRY_DELAY: '250 millis',
        },
      })
      const error = yield* Effect.gen(function* () {
        yield* QffectDefaultJobRetryPolicy
      }).pipe(Effect.provide(QffectRuntimePolicies.layerProvider(provider)), Effect.flip)

      assert.instanceOf(error, InvalidRuntimePolicyError)
      assert.strictEqual(error.subject, 'defaultJobRetryDelay')
      assert.include(error.reason, 'QFFECT_DEFAULT_JOB_RETRY_BACKOFF')
    }),
  )

  it.effect('resolves QFFECT config through the policy layer that Qffect.layer installs', () =>
    Effect.gen(function* () {
      let attempts = 0
      const ConfiguredRetryJob = defineJob({
        name: 'test.layer-config-retry',
        queue: PdfQueue,
        input: Input,
      })
      const ConfiguredRetryHandler = defineHandler(ConfiguredRetryJob, () =>
        Effect.suspend(() => {
          attempts += 1
          return attempts === 1 ? Effect.fail(new UnitJobFailed({ reason: 'first attempt' })) : Effect.void
        }),
      )
      // No explicit policy layer on purpose: the env-derived attempts must
      // flow through the config layer `Qffect.layer` itself installs.
      const layer = Qffect.layer({ jobs: [ConfiguredRetryJob], queues: [PdfQueue] }).pipe(
        Layer.provide(QffectStorageMemory),
        Layer.provide(
          Layer.succeed(
            ConfigProvider.ConfigProvider,
            ConfigProvider.fromEnv({ env: { QFFECT_DEFAULT_JOB_RETRY_ATTEMPTS: '2' } }),
          ),
        ),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(ConfiguredRetryJob, { value: 'retry' })
        const events = yield* qffect
          .processJobs({ concurrency: 1, handlers: [ConfiguredRetryHandler] })
          .pipe(Stream.take(3), Stream.runCollect)
        // With the built-in default of a single attempt this would be `job.failed`.
        assert.strictEqual(events[2]?.type, 'job.retrying')
      }).pipe(Effect.provide(layer))
    }),
  )

  it.effect('generates a distinct default worker id for each worker stream', () =>
    Effect.gen(function* () {
      const workerIds: string[] = []
      const observingStorage = QffectStorage.of({
        enqueueBatch: Effect.fn('ObservingWorkerStorage.enqueueBatch')(() =>
          Effect.succeed([{ jobId: 'observed', outcome: 'enqueued' }] as const),
        ),
        claimBatch: Effect.fn('ObservingWorkerStorage.claimBatch')((request) =>
          Effect.sync(() => {
            workerIds.push(request.workerId)
            return []
          }),
        ),
        heartbeat: Effect.fn('ObservingWorkerStorage.heartbeat')(() => Effect.succeed('stale' as const)),
        updateProgress: Effect.fn('ObservingWorkerStorage.updateProgress')(() => Effect.succeed('stale' as const)),
        complete: Effect.fn('ObservingWorkerStorage.complete')(() => Effect.succeed('stale' as const)),
        retry: Effect.fn('ObservingWorkerStorage.retry')(() => Effect.succeed('stale' as const)),
        fail: Effect.fn('ObservingWorkerStorage.fail')(() => Effect.succeed('stale' as const)),
        release: Effect.fn('ObservingWorkerStorage.release')(() => Effect.succeed('stale' as const)),
        pruneTerminalRecords: Effect.fn('ObservingWorkerStorage.pruneTerminalRecords')(() =>
          Effect.succeed({ deletedCompleted: 0, deletedFailed: 0 }),
        ),
        inspectQueues: Effect.fn('ObservingWorkerStorage.inspectQueues')((request) =>
          Effect.succeed(makeQueueSnapshot(request.now, [])),
        ),
        setQueuePaused: Effect.fn('ObservingWorkerStorage.setQueuePaused')(() => Effect.void),
      })
      const layer = Qffect.layer({
        jobs: [SucceedJob],
        queues: [PdfQueue],
      }).pipe(Layer.provide(Layer.succeed(QffectStorage, observingStorage)))

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.processJobs({ concurrency: 1, handlers: [SucceedHandler] }).pipe(Stream.take(1), Stream.runDrain)
        yield* qffect.processJobs({ concurrency: 1, handlers: [SucceedHandler] }).pipe(Stream.take(1), Stream.runDrain)
      }).pipe(Effect.provide(layer))

      assert.lengthOf(workerIds, 2)
      assert.notStrictEqual(workerIds[0], 'qffect-worker')
      assert.notStrictEqual(workerIds[0], workerIds[1])
    }),
  )

  it.effect('returns an idempotent result for duplicate keys', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const first = yield* qffect.enqueue(SucceedJob, { value: 'one' }, { idempotency: { key: 'same-natural-key' } })
      const second = yield* qffect.enqueue(SucceedJob, { value: 'one' }, { idempotency: { key: 'same-natural-key' } })

      assert.strictEqual(first.outcome, 'enqueued')
      assert.strictEqual(second.outcome, 'idempotent')
      assert.strictEqual(second.jobId, first.jobId)
    }).pipe(Effect.provide(layerFor(SucceedJob))),
  )

  it.effect('rejects enqueue with a same-name job object that is not the registered contract', () =>
    Effect.gen(function* () {
      const DivergentJob = defineJob({
        name: SucceedJob.name,
        queue: PdfQueue,
        input: Schema.Struct({ count: Schema.Number }),
      })
      const qffect = yield* Qffect

      const error = yield* qffect.enqueue(DivergentJob, { count: 1 }).pipe(Effect.flip)

      assertInstanceOf(error, InvalidDefinitionError)
      assert.strictEqual(error.subject, 'job test.succeed')
      assert.strictEqual(error.reason, 'job is not the registered contract')
    }).pipe(Effect.provide(layerFor(SucceedJob))),
  )

  it.effect('rejects duplicate job ids in memory storage', () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe('2026-06-11T00:00:00.000Z')
      const storage = yield* QffectStorage
      const record = makeStoredRecord('duplicate-id', now)

      yield* storage.enqueueBatch({ records: [record] })
      const error = yield* storage.enqueueBatch({ records: [record] }).pipe(Effect.flip)

      assert.instanceOf(error, QffectStorageError)
      assert.strictEqual(error.operation, 'enqueueBatch')
    }).pipe(Effect.provide(QffectStorageMemory)),
  )

  it('omits storage error causes from Schema encoding', () => {
    const cause = new Error('database params: secret-token')
    const error = new QffectStorageError({
      cause,
      operation: 'enqueue',
      message: 'PostgreSQL storage operation failed: enqueue',
    })

    assert.strictEqual(error.cause, cause)

    const encoded = Schema.encodeSync(QffectStorageError)(error)
    assert.deepStrictEqual(encoded, {
      _tag: 'QffectStorageError',
      message: 'PostgreSQL storage operation failed: enqueue',
      operation: 'enqueue',
    })
    assert.notInclude(JSON.stringify(encoded), 'secret-token')
  })

  it.effect('uses runtime-provided release due time in memory storage', () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe('2026-06-11T00:00:00.000Z')
      const dueAgainAt = DateTime.addDuration(now, '5 minutes')
      const storage = yield* QffectStorage
      yield* storage.enqueueBatch({ records: [makeStoredRecord('memory-release-deferred', now)] })

      const [first] = yield* storage.claimBatch({
        queues: [{ name: PdfQueue.name, concurrency: 1 }],
        now,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
        maxCount: 1,
      })
      assertDefined(first)

      const release = yield* storage.release({
        jobId: 'memory-release-deferred',
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        releasedAt: now,
        runAt: dueAgainAt,
      })
      assert.strictEqual(release, 'applied')

      const [beforeDue] = yield* storage.claimBatch({
        queues: [{ name: PdfQueue.name, concurrency: 1 }],
        now: DateTime.addDuration(now, '4 minutes'),
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(now, '6 minutes'),
        maxCount: 1,
      })
      assert.isUndefined(beforeDue)

      const [afterDue] = yield* storage.claimBatch({
        queues: [{ name: PdfQueue.name, concurrency: 1 }],
        now: dueAgainAt,
        workerId: 'worker-c',
        leaseToken: 'lease-c',
        leaseExpiresAt: DateTime.addDuration(now, '7 minutes'),
        maxCount: 1,
      })
      assertDefined(afterDue)
      assert.strictEqual(afterDue.jobId, 'memory-release-deferred')
    }).pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('releases an expired but unstolen memory claim without consuming an attempt', () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe('2026-06-11T00:00:00.000Z')
      const later = DateTime.addDuration(now, '2 minutes')
      const storage = yield* QffectStorage
      yield* storage.enqueueBatch({ records: [makeStoredRecord('memory-release-expired', now, 2)] })

      const [first] = yield* storage.claimBatch({
        queues: [{ name: PdfQueue.name, concurrency: 1 }],
        now,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
        maxCount: 1,
      })
      assertDefined(first)

      const release = yield* storage.release({
        jobId: 'memory-release-expired',
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        releasedAt: later,
        runAt: later,
      })
      assert.strictEqual(release, 'applied')

      const [reclaimed] = yield* storage.claimBatch({
        queues: [{ name: PdfQueue.name, concurrency: 1 }],
        now: later,
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(later, '1 minute'),
        maxCount: 1,
      })
      assertDefined(reclaimed)
      assert.strictEqual(reclaimed.jobId, 'memory-release-expired')
      assert.strictEqual(reclaimed.attempt, 1)
    }).pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('consumes attempts when memory storage reclaims expired leases', () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe('2026-06-11T00:00:00.000Z')
      const later = DateTime.addDuration(now, '2 minutes')
      const storage = yield* QffectStorage
      yield* storage.enqueueBatch({ records: [makeStoredRecord('memory-reclaim', now, 2)] })

      const [first] = yield* storage.claimBatch({
        queues: [{ name: PdfQueue.name, concurrency: 1 }],
        now,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
        maxCount: 1,
      })
      assertDefined(first)
      assert.strictEqual(first.attempt, 1)

      const [reclaimed] = yield* storage.claimBatch({
        queues: [{ name: PdfQueue.name, concurrency: 1 }],
        now: later,
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(later, '1 minute'),
        maxCount: 1,
      })
      assertDefined(reclaimed)
      assert.strictEqual(reclaimed.attempt, 2)

      const [exhausted] = yield* storage.claimBatch({
        queues: [{ name: PdfQueue.name, concurrency: 1 }],
        now: DateTime.addDuration(later, '2 minutes'),
        workerId: 'worker-c',
        leaseToken: 'lease-c',
        leaseExpiresAt: DateTime.addDuration(later, '3 minutes'),
        maxCount: 1,
      })
      assert.isUndefined(exhausted)
    }).pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('uses the ID generator provided around the enqueue call', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      const qffect = yield* Qffect
      const result = yield* qffect.enqueue(SucceedJob, { value: 'custom-id' }).pipe(
        Effect.provideService(
          QffectIdGenerator,
          Effect.fn('TestQffectIdGenerator.make')(function* () {
            const now = yield* DateTime.now
            return `test-id-${DateTime.toEpochMillis(now)}`
          }),
        ),
      )

      assert.strictEqual(result.jobId, `test-id-${fixedEpochMillis}`)
    }).pipe(Effect.provide(layerFor(SucceedJob))),
  )

  it.effect('does not claim delayed jobs before they are due', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      yield* qffect.enqueue(SucceedJob, { value: 'later' }, { delay: '1 hour' })

      const events = yield* qffect
        .processJobs({
          queues: [PdfQueue],
          concurrency: 1,
          handlers: [SucceedHandler],
        })
        .pipe(Stream.take(1), Stream.runCollect)

      assert.deepStrictEqual(events, [
        {
          type: 'worker.idle',
          queueNames: ['test'],
        },
      ])
    }).pipe(Effect.provide(layerFor(SucceedJob))),
  )

  it.effect('emits claim, start, and completion events in order', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const result = yield* qffect.enqueue(SucceedJob, { value: 'ok' })

      const events = yield* qffect
        .processJobs({
          queues: [PdfQueue],
          concurrency: 1,
          handlers: [SucceedHandler],
        })
        .pipe(Stream.take(3), Stream.runCollect)

      assert.deepStrictEqual(
        events.map((event) => event.type),
        ['job.claimed', 'job.started', 'job.completed'],
      )
      const claimed = events.find((event) => event.type === 'job.claimed')
      assert.strictEqual(claimed?.jobId, result.jobId)
    }).pipe(Effect.provide(layerFor(SucceedJob))),
  )

  it.effect('keeps the job successful when progress persistence defects', () =>
    Effect.gen(function* () {
      const ProgressJob = defineJob({
        name: 'test.progress-defect',
        queue: PdfQueue,
        input: Input,
      })
      const ProgressHandler = defineHandler(ProgressJob, ({ ctx }) =>
        ctx.updateProgress({ message: 'halfway' }).pipe(Effect.andThen(Effect.void)),
      )
      const DefectingProgressStorage = Layer.effect(
        QffectStorage,
        Effect.gen(function* () {
          const memory = yield* QffectStorage
          return QffectStorage.of({
            ...memory,
            updateProgress: Effect.fn('DefectingProgressStorage.updateProgress')(() =>
              Effect.die(new Error('progress persistence exploded')),
            ),
          })
        }).pipe(Effect.provide(QffectStorageMemory)),
      )
      const layer = Qffect.layer({ jobs: [ProgressJob], queues: [PdfQueue] }).pipe(
        Layer.provideMerge(DefectingProgressStorage),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const result = yield* qffect.enqueue(ProgressJob, { value: 'ok' })
        const events = yield* qffect
          .processJobs({ concurrency: 1, handlers: [ProgressHandler] })
          .pipe(Stream.take(3), Stream.runCollect)
        const completed = events[2]
        assertTrue(completed?.type === 'job.completed')
        assert.strictEqual(completed.jobId, result.jobId)

        const snapshot = yield* qffect.inspectQueues({ jobNames: [ProgressJob.name] })
        const progressGroup = snapshot.groups.find((group) => group.jobName === ProgressJob.name)
        assertDefined(progressGroup)
        assert.strictEqual(progressGroup.counts.completed, 1)
        assert.strictEqual(progressGroup.counts.failed, 0)
      }).pipe(Effect.provide(layer))
    }),
  )

  it.effect('emits job.lost and keeps polling when settlement finds a stale claim', () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe('2026-06-11T00:00:00.000Z')
      const record: ClaimedJobRecord = {
        jobId: 'job-lost',
        jobName: SucceedJob.name,
        queueName: PdfQueue.name,
        input: { value: 'lost' },
        state: 'running',
        attempt: 1,
        maxAttempts: 1,
        retryPolicy: { attempts: 1 },
        priority: 0,
        enqueuedAt: now,
        runAt: now,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
        lastHeartbeatAt: now,
      }
      let claimed = false
      const staleStorage = QffectStorage.of({
        enqueueBatch: Effect.fn('StaleSettlementStorage.enqueueBatch')(() =>
          Effect.succeed([{ jobId: record.jobId, outcome: 'enqueued' as const }] as const),
        ),
        claimBatch: Effect.fn('StaleSettlementStorage.claimBatch')(() =>
          Effect.sync(() => {
            if (claimed) {
              return []
            }
            claimed = true
            return [record]
          }),
        ),
        heartbeat: Effect.fn('StaleSettlementStorage.heartbeat')(() => Effect.succeed('applied' as const)),
        updateProgress: Effect.fn('StaleSettlementStorage.updateProgress')(() => Effect.succeed('stale' as const)),
        complete: Effect.fn('StaleSettlementStorage.complete')(() => Effect.succeed('stale' as const)),
        retry: Effect.fn('StaleSettlementStorage.retry')(() => Effect.succeed('stale' as const)),
        fail: Effect.fn('StaleSettlementStorage.fail')(() => Effect.succeed('stale' as const)),
        release: Effect.fn('StaleSettlementStorage.release')(() => Effect.succeed('stale' as const)),
        pruneTerminalRecords: Effect.fn('StaleSettlementStorage.pruneTerminalRecords')(() =>
          Effect.succeed({ deletedCompleted: 0, deletedFailed: 0 }),
        ),
        inspectQueues: Effect.fn('StaleSettlementStorage.inspectQueues')((request) =>
          Effect.succeed(makeQueueSnapshot(request.now, [])),
        ),
        setQueuePaused: Effect.fn('StaleSettlementStorage.setQueuePaused')(() => Effect.void),
      })

      const layer = Qffect.layer({
        jobs: [SucceedJob],
        queues: [PdfQueue],
      }).pipe(Layer.provide(Layer.succeed(QffectStorage, staleStorage)))

      const events = yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        return yield* qffect
          .processJobs({ concurrency: 1, workerId: 'worker-a', handlers: [SucceedHandler] })
          .pipe(Stream.take(4), Stream.runCollect)
      }).pipe(Effect.provide(layer))

      assert.deepStrictEqual(
        events.map((event) => event.type),
        ['job.claimed', 'job.started', 'job.lost', 'worker.idle'],
      )
      const lost = events[2]
      assertTrue(lost?.type === 'job.lost')
      assert.strictEqual(lost.reason, 'stale-claim')
      assert.strictEqual(lost.jobId, record.jobId)
    }),
  )

  it.effect('releases unknown jobs instead of failing them permanently', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      const now = DateTime.makeUnsafe('2024-01-02T03:04:05.006Z')
      const record: ClaimedJobRecord = {
        jobId: 'unknown-job',
        jobName: 'test.unknown',
        queueName: PdfQueue.name,
        input: { value: 'unknown' },
        state: 'running',
        attempt: 1,
        maxAttempts: 1,
        retryPolicy: { attempts: 1 },
        priority: 0,
        enqueuedAt: now,
        runAt: now,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
        lastHeartbeatAt: now,
      }
      let claimed = false
      let releaseRequest: ReleaseStorageRequest | undefined
      const partialRegistryStorage = QffectStorage.of({
        enqueueBatch: Effect.fn('PartialRegistryStorage.enqueueBatch')(() =>
          Effect.succeed([{ jobId: record.jobId, outcome: 'enqueued' as const }] as const),
        ),
        claimBatch: Effect.fn('PartialRegistryStorage.claimBatch')(() =>
          Effect.sync(() => {
            if (claimed) {
              return []
            }
            claimed = true
            return [record]
          }),
        ),
        heartbeat: Effect.fn('PartialRegistryStorage.heartbeat')(() => Effect.succeed('applied' as const)),
        updateProgress: Effect.fn('PartialRegistryStorage.updateProgress')(() => Effect.succeed('stale' as const)),
        complete: Effect.fn('PartialRegistryStorage.complete')(() => Effect.die('unknown job should not complete')),
        retry: Effect.fn('PartialRegistryStorage.retry')(() => Effect.die('unknown job should not retry')),
        fail: Effect.fn('PartialRegistryStorage.fail')(() => Effect.die('unknown job should not fail')),
        release: Effect.fn('PartialRegistryStorage.release')((request) =>
          Effect.sync(() => {
            releaseRequest = request
            return 'applied' as const
          }),
        ),
        pruneTerminalRecords: Effect.fn('PartialRegistryStorage.pruneTerminalRecords')(() =>
          Effect.succeed({ deletedCompleted: 0, deletedFailed: 0 }),
        ),
        inspectQueues: Effect.fn('PartialRegistryStorage.inspectQueues')((request) =>
          Effect.succeed(makeQueueSnapshot(request.now, [])),
        ),
        setQueuePaused: Effect.fn('PartialRegistryStorage.setQueuePaused')(() => Effect.void),
      })
      const layer = Qffect.layer({
        jobs: [SucceedJob],
        queues: [PdfQueue],
      }).pipe(Layer.provide(Layer.succeed(QffectStorage, partialRegistryStorage)))

      const events = yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        return yield* qffect
          .processJobs({ concurrency: 1, workerId: 'worker-a', handlers: [SucceedHandler] })
          .pipe(Stream.take(1), Stream.runCollect, Effect.provideService(QffectPollInterval, Duration.seconds(3)))
      }).pipe(Effect.provide(layer))

      const lost = events[0]
      assertTrue(lost?.type === 'job.lost')
      assert.strictEqual(lost.reason, 'unknown-job')
      assert.strictEqual(lost.jobId, record.jobId)
      assertDefined(releaseRequest)
      assert.strictEqual(DateTime.toEpochMillis(releaseRequest.releasedAt), fixedEpochMillis)
      assert.strictEqual(DateTime.toEpochMillis(releaseRequest.runAt), fixedEpochMillis + 3_000)
      const lostMetric = yield* Metric.value(
        Metric.withAttributes(QffectLostJobsTotal, {
          'qffect.job.name': 'test.unknown',
          'qffect.queue.name': PdfQueue.name,
          'qffect.lost.reason': 'unknown-job',
        }),
      )
      const runningMetric = yield* Metric.value(
        Metric.withAttributes(QffectRunningJobsGauge, {
          'qffect.job.name': 'test.unknown',
          'qffect.queue.name': PdfQueue.name,
        }),
      )
      assert.strictEqual(lostMetric.count, 1)
      assert.strictEqual(runningMetric.value, 0)
    }).pipe(Effect.provideService(Metric.MetricRegistry, new Map())),
  )

  it.effect('emits typed failure events without failing the stream', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      yield* qffect.enqueue(FailingJob, { value: 'bad' })

      const events = yield* qffect
        .processJobs({
          queues: [PdfQueue],
          concurrency: 1,
          handlers: [FailingHandler],
        })
        .pipe(Stream.take(3), Stream.runCollect)
      const failed = events[2]

      assertTrue(failed?.type === 'job.failed')
      assert.strictEqual(failed.failure.kind, 'expected')
      assert.include(failed.failure.message, 'UnitJobFailed')
      assert.include(failed.failure.message, 'boom')
      assert.include(failed.failure.message, '"_tag":"UnitJobFailed"')
    }).pipe(Effect.provide(layerFor(FailingJob))),
  )

  it.effect('retries failed jobs after the configured retry delay', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      let attempts = 0
      const RetryJob = defineJob({
        name: 'test.retry',
        queue: PdfQueue,
        input: Input,
        retry: { attempts: 2, backoff: { strategy: 'fixed', delay: '5 minutes' } },
      })
      const RetryHandler = defineHandler(RetryJob, () =>
        Effect.suspend(() => {
          attempts += 1
          return attempts === 1 ? Effect.fail(new UnitJobFailed({ reason: 'first attempt' })) : Effect.void
        }),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(RetryJob, { value: 'retry' })

        const firstRun = yield* qffect
          .processJobs({ concurrency: 1, handlers: [RetryHandler] })
          .pipe(Stream.take(3), Stream.runCollect)
        const retrying = firstRun[2]
        assertTrue(retrying?.type === 'job.retrying')
        assert.strictEqual(DateTime.toEpochMillis(retrying.nextRunAt), fixedEpochMillis + 5 * 60_000)

        // The retry is not due yet, so the next poll comes up idle.
        const beforeDue = yield* qffect
          .processJobs({ concurrency: 1, handlers: [RetryHandler] })
          .pipe(Stream.take(1), Stream.runCollect)
        assert.strictEqual(beforeDue[0]?.type, 'worker.idle')

        yield* TestClock.setTime(fixedEpochMillis + 5 * 60_000)
        const secondRun = yield* qffect
          .processJobs({ concurrency: 1, handlers: [RetryHandler] })
          .pipe(Stream.take(3), Stream.runCollect)
        const completed = secondRun[2]
        assertTrue(completed?.type === 'job.completed')
        assert.strictEqual(completed.attempt, 2)
      }).pipe(Effect.provide(layerFor(RetryJob)))
    }),
  )

  it.effect('schedules exponential backoff from the attempt that just failed, capped by maxDelay', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      const ExponentialJob = defineJob({
        name: 'test.exponential',
        queue: PdfQueue,
        input: Input,
        retry: {
          attempts: 4,
          backoff: { strategy: 'exponential', baseDelay: '1 minute', factor: 3, maxDelay: '5 minutes' },
        },
      })
      const ExponentialHandler = defineHandler(ExponentialJob, () =>
        Effect.fail(new UnitJobFailed({ reason: 'always' })),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(ExponentialJob, { value: 'exp' })

        const failAttempt = Effect.gen(function* () {
          const events = yield* qffect
            .processJobs({ concurrency: 1, handlers: [ExponentialHandler] })
            .pipe(Stream.take(3), Stream.runCollect)
          return events[2]
        })

        // Attempt 1 fails: 1 minute * 3^0.
        let now = fixedEpochMillis
        const first = yield* failAttempt
        assertTrue(first?.type === 'job.retrying')
        assert.strictEqual(DateTime.toEpochMillis(first.nextRunAt), now + 60_000)

        // Attempt 2 fails: 1 minute * 3^1.
        now += 60_000
        yield* TestClock.setTime(now)
        const second = yield* failAttempt
        assertTrue(second?.type === 'job.retrying')
        assert.strictEqual(DateTime.toEpochMillis(second.nextRunAt), now + 3 * 60_000)

        // Attempt 3 fails: 1 minute * 3^2 = 9 minutes, capped at 5 minutes.
        now += 3 * 60_000
        yield* TestClock.setTime(now)
        const third = yield* failAttempt
        assertTrue(third?.type === 'job.retrying')
        assert.strictEqual(DateTime.toEpochMillis(third.nextRunAt), now + 5 * 60_000)

        // Attempt 4 spends the budget: the job settles terminally.
        now += 5 * 60_000
        yield* TestClock.setTime(now)
        const fourth = yield* failAttempt
        assertTrue(fourth?.type === 'job.failed')
        assert.strictEqual(fourth.attempt, 4)
      }).pipe(Effect.provide(layerFor(ExponentialJob)))
    }),
  )

  it.effect('applies bounded proportional jitter and persists the jittered due time it emits', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      let attempts = 0
      const JitterJob = defineJob({
        name: 'test.jitter',
        queue: PdfQueue,
        input: Input,
        retry: { attempts: 2, backoff: { strategy: 'fixed', delay: '10 minutes', jitter: true } },
      })
      const JitterHandler = defineHandler(JitterJob, () =>
        Effect.suspend(() => {
          attempts += 1
          return attempts === 1 ? Effect.fail(new UnitJobFailed({ reason: 'first attempt' })) : Effect.void
        }),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(JitterJob, { value: 'jitter' })

        const firstRun = yield* qffect
          .processJobs({ concurrency: 1, handlers: [JitterHandler] })
          .pipe(Stream.take(3), Stream.runCollect)
        const retrying = firstRun[2]
        assertTrue(retrying?.type === 'job.retrying')

        // The jitter factor is bounded and proportional: in [0.8, 1.2) of the
        // configured 10 minutes.
        const delayMillis = DateTime.toEpochMillis(retrying.nextRunAt) - fixedEpochMillis
        assert.isAtLeast(delayMillis, 0.8 * 600_000)
        assert.isBelow(delayMillis, 1.2 * 600_000)

        // The persisted due time is the same jittered instant the event
        // carried: one millisecond earlier the job is not claimable, at the
        // emitted instant it is.
        yield* TestClock.setTime(DateTime.toEpochMillis(retrying.nextRunAt) - 1)
        const beforeDue = yield* qffect
          .processJobs({ concurrency: 1, handlers: [JitterHandler] })
          .pipe(Stream.take(1), Stream.runCollect)
        assert.strictEqual(beforeDue[0]?.type, 'worker.idle')

        yield* TestClock.setTime(DateTime.toEpochMillis(retrying.nextRunAt))
        const secondRun = yield* qffect
          .processJobs({ concurrency: 1, handlers: [JitterHandler] })
          .pipe(Stream.take(3), Stream.runCollect)
        const completed = secondRun[2]
        assertTrue(completed?.type === 'job.completed')
        assert.strictEqual(completed.attempt, 2)
      }).pipe(Effect.provide(layerFor(JitterJob)), Random.withSeed('qffect-jitter-test'))
    }),
  )

  it.effect('pins the resolved retry policy at enqueue time, ignoring policy changes at failure time', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      const SnapshotJob = defineJob({
        name: 'test.snapshot',
        queue: PdfQueue,
        input: Input,
      })
      const SnapshotHandler = defineHandler(SnapshotJob, () => Effect.fail(new UnitJobFailed({ reason: 'always' })))
      const producerPolicy = QffectRuntimePolicies.layerProvider(
        ConfigProvider.fromEnv({
          env: {
            QFFECT_DEFAULT_JOB_RETRY_ATTEMPTS: '2',
            QFFECT_DEFAULT_JOB_RETRY_BACKOFF: '{"strategy":"fixed","delay":"7 minutes"}',
          },
        }),
      )
      const workerPolicy = QffectRuntimePolicies.layerProvider(
        ConfigProvider.fromEnv({
          env: {
            QFFECT_DEFAULT_JOB_RETRY_ATTEMPTS: '5',
            QFFECT_DEFAULT_JOB_RETRY_BACKOFF: '{"strategy":"fixed","delay":"1 second"}',
          },
        }),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        // The producer's environment decides the whole policy at enqueue time…
        yield* qffect.enqueue(SnapshotJob, { value: 'pinned' }).pipe(Effect.provide(producerPolicy))

        // …so a worker running under a different global default schedules the
        // retry from the persisted snapshot, not from its own policy layer.
        const firstRun = yield* qffect
          .processJobs({ concurrency: 1, handlers: [SnapshotHandler] })
          .pipe(Stream.take(3), Stream.runCollect, Effect.provide(workerPolicy))
        const retrying = firstRun[2]
        assertTrue(retrying?.type === 'job.retrying')
        assert.strictEqual(DateTime.toEpochMillis(retrying.nextRunAt), fixedEpochMillis + 7 * 60_000)

        // The attempt budget was pinned by the same snapshot: the second
        // failure settles the job even though the worker's default grants 5.
        yield* TestClock.setTime(fixedEpochMillis + 7 * 60_000)
        const secondRun = yield* qffect
          .processJobs({ concurrency: 1, handlers: [SnapshotHandler] })
          .pipe(Stream.take(3), Stream.runCollect, Effect.provide(workerPolicy))
        const failed = secondRun[2]
        assertTrue(failed?.type === 'job.failed')
        assert.strictEqual(failed.attempt, 2)
      }).pipe(Effect.provide(layerFor(SnapshotJob)))
    }),
  )

  it.effect('uses the global runtime retry policy when job and queue omit retry', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      let attempts = 0
      const DefaultRetryJob = defineJob({
        name: 'test.default-retry',
        queue: PdfQueue,
        input: Input,
      })
      const DefaultRetryHandler = defineHandler(DefaultRetryJob, () =>
        Effect.suspend(() => {
          attempts += 1
          return attempts === 1 ? Effect.fail(new UnitJobFailed({ reason: 'first default attempt' })) : Effect.void
        }),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const policyLayer = QffectRuntimePolicies.layerProvider(
          ConfigProvider.fromEnv({
            env: {
              QFFECT_DEFAULT_JOB_RETRY_ATTEMPTS: '2',
              QFFECT_DEFAULT_JOB_RETRY_BACKOFF: '{"strategy":"fixed","delay":"2 seconds"}',
            },
          }),
        )

        yield* Effect.gen(function* () {
          yield* qffect.enqueue(DefaultRetryJob, { value: 'retry' })

          const firstRun = yield* qffect
            .processJobs({ concurrency: 1, handlers: [DefaultRetryHandler] })
            .pipe(Stream.take(3), Stream.runCollect)
          const retrying = firstRun[2]
          assertTrue(retrying?.type === 'job.retrying')
          assert.strictEqual(DateTime.toEpochMillis(retrying.nextRunAt), fixedEpochMillis + 2_000)

          yield* TestClock.setTime(fixedEpochMillis + 2_000)
          const secondRun = yield* qffect
            .processJobs({ concurrency: 1, handlers: [DefaultRetryHandler] })
            .pipe(Stream.take(3), Stream.runCollect)
          const completed = secondRun[2]
          assertTrue(completed?.type === 'job.completed')
          assert.strictEqual(completed.attempt, 2)
        }).pipe(Effect.provide(policyLayer))
      }).pipe(Effect.provide(layerFor(DefaultRetryJob)))
    }),
  )

  it.effect('prefers a queue retry policy over the global default when the job omits retry', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      const RetryQueue = defineQueue({
        name: 'test.queue-retry',
        concurrency: 1,
        retry: { attempts: 2, backoff: { strategy: 'fixed', delay: '4 seconds' } },
      })
      const QueuePolicyJob = defineJob({
        name: 'test.queue-policy',
        queue: RetryQueue,
        input: Input,
      })
      const QueuePolicyHandler = defineHandler(QueuePolicyJob, () =>
        Effect.fail(new UnitJobFailed({ reason: 'always' })),
      )
      const layer = Qffect.layer({ jobs: [QueuePolicyJob], queues: [RetryQueue] }).pipe(
        Layer.provide(QffectStorageMemory),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(QueuePolicyJob, { value: 'queue' })
        const events = yield* qffect
          .processJobs({ concurrency: 1, handlers: [QueuePolicyHandler] })
          .pipe(Stream.take(3), Stream.runCollect)
        // The global default grants a single attempt; the queue policy grants
        // a second one and schedules it with the queue's delay.
        const retrying = events[2]
        assertTrue(retrying?.type === 'job.retrying')
        assert.strictEqual(DateTime.toEpochMillis(retrying.nextRunAt), fixedEpochMillis + 4_000)
      }).pipe(Effect.provide(layer))
    }),
  )

  it.effect('does not inherit the queue retry delay when the job declares its own retry policy', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      const DelayedQueue = defineQueue({
        name: 'test.delayed-queue',
        concurrency: 1,
        retry: { attempts: 3, backoff: { strategy: 'fixed', delay: '5 seconds' } },
      })
      const JobPolicyJob = defineJob({
        name: 'test.job-policy',
        queue: DelayedQueue,
        input: Input,
        retry: { attempts: 2 },
      })
      const JobPolicyHandler = defineHandler(JobPolicyJob, () => Effect.fail(new UnitJobFailed({ reason: 'always' })))
      const layer = Qffect.layer({ jobs: [JobPolicyJob], queues: [DelayedQueue] }).pipe(
        Layer.provide(QffectStorageMemory),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(JobPolicyJob, { value: 'job' })
        const events = yield* qffect
          .processJobs({ concurrency: 1, handlers: [JobPolicyHandler] })
          .pipe(Stream.take(3), Stream.runCollect)
        // A retry policy is overridden whole, never merged field by field:
        // the job's `retry` has no `backoff`, so the retry is immediate — the
        // queue's 5 second fixed delay does not leak through.
        const retrying = events[2]
        assertTrue(retrying?.type === 'job.retrying')
        assert.strictEqual(DateTime.toEpochMillis(retrying.nextRunAt), fixedEpochMillis)
      }).pipe(Effect.provide(layer))
    }),
  )

  it.effect('fails defects immediately without consuming retries', () =>
    Effect.gen(function* () {
      const DefectJob = defineJob({
        name: 'test.defect',
        queue: PdfQueue,
        input: Input,
        retry: { attempts: 3, backoff: { strategy: 'fixed', delay: '5 minutes' } },
      })
      const DefectHandler = defineHandler(DefectJob, () => Effect.die(new Error('bug')))

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(DefectJob, { value: 'bad' })

        // Effect doctrine: only expected errors are retried. Despite the
        // retry policy, a defect must fail the job on its first attempt.
        const events = yield* qffect
          .processJobs({ concurrency: 1, handlers: [DefectHandler] })
          .pipe(Stream.take(3), Stream.runCollect)
        const failed = events[2]
        assertTrue(failed?.type === 'job.failed')
        assert.strictEqual(failed.failure.kind, 'defect')
        assert.strictEqual(failed.attempt, 1)

        // The job is settled: the next poll has nothing left to claim.
        const afterFailure = yield* qffect
          .processJobs({ concurrency: 1, handlers: [DefectHandler] })
          .pipe(Stream.take(1), Stream.runCollect)
        assert.strictEqual(afterFailure[0]?.type, 'worker.idle')
      }).pipe(Effect.provide(layerFor(DefectJob)))
    }),
  )

  it.effect('fails permanent expected errors immediately without consuming retries', () =>
    Effect.gen(function* () {
      const PermanentJob = defineJob({
        name: 'test.permanent',
        queue: PdfQueue,
        input: Input,
        retry: { attempts: 3, backoff: { strategy: 'fixed', delay: '5 minutes' } },
      })
      const PermanentHandler = defineHandler(PermanentJob, () =>
        Effect.fail(new UnitJobRejected({ reason: 'not retryable' })),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(PermanentJob, { value: 'bad' })

        // The error is expected — not a defect — yet the `PermanentFailure`
        // marker settles the job on its first attempt despite the retry policy.
        const events = yield* qffect
          .processJobs({ concurrency: 1, handlers: [PermanentHandler] })
          .pipe(Stream.take(3), Stream.runCollect)
        const failed = events[2]
        assertTrue(failed?.type === 'job.failed')
        assertTrue(failed.failure.kind === 'expected')
        assert.strictEqual(failed.attempt, 1)
        assertTrue(isPermanentFailure(failed.failure.error))

        // The job is settled: the next poll has nothing left to claim.
        const afterFailure = yield* qffect
          .processJobs({ concurrency: 1, handlers: [PermanentHandler] })
          .pipe(Stream.take(1), Stream.runCollect)
        assert.strictEqual(afterFailure[0]?.type, 'worker.idle')
      }).pipe(Effect.provide(layerFor(PermanentJob)))
    }),
  )

  it.effect('lets an error instance decide permanence per occurrence', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      class UnitUpstreamFailure extends Schema.TaggedErrorClass<UnitUpstreamFailure>()('UnitUpstreamFailure', {
        status: Schema.Number,
      }) {
        get [PermanentFailureTypeId](): boolean {
          return this.status >= 400 && this.status < 500
        }
      }
      let attempts = 0
      const UpstreamJob = defineJob({
        name: 'test.upstream',
        queue: PdfQueue,
        input: Input,
        retry: { attempts: 3, backoff: { strategy: 'fixed', delay: '5 minutes' } },
      })
      const UpstreamHandler = defineHandler(UpstreamJob, () =>
        Effect.suspend(() => {
          attempts += 1
          return Effect.fail(new UnitUpstreamFailure({ status: attempts === 1 ? 503 : 404 }))
        }),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(UpstreamJob, { value: 'flaky' })

        // The 503 computes the marker as `false`, so the first attempt retries.
        const firstRun = yield* qffect
          .processJobs({ concurrency: 1, handlers: [UpstreamHandler] })
          .pipe(Stream.take(3), Stream.runCollect)
        assertTrue(firstRun[2]?.type === 'job.retrying')

        // The 404 computes it as `true`, so the second attempt settles the
        // job even though one attempt remains.
        yield* TestClock.setTime(fixedEpochMillis + 5 * 60_000)
        const secondRun = yield* qffect
          .processJobs({ concurrency: 1, handlers: [UpstreamHandler] })
          .pipe(Stream.take(3), Stream.runCollect)
        const failed = secondRun[2]
        assertTrue(failed?.type === 'job.failed')
        assert.strictEqual(failed.attempt, 2)
        assertTrue(failed.failure.kind === 'expected')
        assertTrue(isPermanentFailure(failed.failure.error))
      }).pipe(Effect.provide(layerFor(UpstreamJob)))
    }),
  )

  it.effect('records the permanent error when concurrent expected failures disagree', () =>
    Effect.gen(function* () {
      const ConcurrentJob = defineJob({
        name: 'test.concurrent-permanent',
        queue: PdfQueue,
        input: Input,
        retry: { attempts: 3 },
      })
      const ConcurrentHandler = defineHandler(ConcurrentJob, () =>
        Effect.failCause(
          Cause.fromReasons<UnitJobFailed | UnitJobRejected>([
            Cause.makeFailReason(new UnitJobFailed({ reason: 'transient' })),
            Cause.makeFailReason(new UnitJobRejected({ reason: 'permanent' })),
          ]),
        ),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(ConcurrentJob, { value: 'bad' })

        // One concurrent branch declared the outcome unretryable, so retrying
        // cannot lead to success; the recorded error is the one that decided.
        const events = yield* qffect
          .processJobs({ concurrency: 1, handlers: [ConcurrentHandler] })
          .pipe(Stream.take(3), Stream.runCollect)
        const failed = events[2]
        assertTrue(failed?.type === 'job.failed')
        assert.strictEqual(failed.attempt, 1)
        assertTrue(failed.failure.kind === 'expected')
        assertInstanceOf(failed.failure.error, UnitJobRejected)
      }).pipe(Effect.provide(layerFor(ConcurrentJob)))
    }),
  )

  it.effect('classifies mixed expected failures and defects as defects', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      yield* qffect.enqueue(MixedFailureJob, { value: 'bad' })

      const events = yield* qffect
        .processJobs({
          queues: [PdfQueue],
          concurrency: 1,
          handlers: [MixedFailureHandler],
        })
        .pipe(Stream.take(3), Stream.runCollect)
      const failed = events[2]

      assertTrue(failed?.type === 'job.failed')
      assert.strictEqual(failed.failure.kind, 'defect')
      assert.include(failed.failure.message, 'defect')
    }).pipe(Effect.provide(layerFor(MixedFailureJob))),
  )

  it.effect('honors local concurrency while processing jobs', () =>
    Effect.gen(function* () {
      const bothActive = yield* Deferred.make<void>()
      const release = yield* Deferred.make<void>()
      let active = 0
      let maxActive = 0
      const ConcurrentJob = defineJob({
        name: 'test.concurrent',
        queue: PdfQueue,
        input: Input,
      })
      const ConcurrentHandler = defineHandler(ConcurrentJob, () =>
        Effect.gen(function* () {
          yield* Effect.sync(() => {
            active += 1
            maxActive = Math.max(maxActive, active)
          })
          if (active === 2) {
            yield* Deferred.succeed(bothActive, void 0)
          }
          yield* Deferred.await(release)
          yield* Effect.sync(() => {
            active -= 1
          })
        }),
      )

      const layer = layerFor(ConcurrentJob)
      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(ConcurrentJob, { value: 'a' })
        yield* qffect.enqueue(ConcurrentJob, { value: 'b' })

        const worker = yield* qffect
          .processJobs({
            queues: [PdfQueue],
            concurrency: 2,
            handlers: [ConcurrentHandler],
          })
          .pipe(Stream.take(6), Stream.runDrain, Effect.forkChild)
        yield* Deferred.await(bothActive)
        yield* Deferred.succeed(release, void 0)
        yield* Fiber.join(worker)
      }).pipe(Effect.provide(layer))

      assert.strictEqual(maxActive, 2)
    }),
  )

  it.effect('resolves handler requirements from the consuming fiber at call time', () =>
    Effect.gen(function* () {
      class UnitMailer extends Context.Service<UnitMailer, { readonly send: (to: string) => Effect.Effect<void> }>()(
        'UnitMailer',
      ) {}

      const sent: string[] = []
      const MailerJob = defineJob({
        name: 'test.mailer',
        queue: PdfQueue,
        input: Input,
      })
      const MailerHandler = defineHandler(MailerJob, ({ input }) =>
        Effect.gen(function* () {
          const mailer = yield* UnitMailer
          yield* mailer.send(input.value)
        }),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(MailerJob, { value: 'user@example.com' })

        // The handler's requirement surfaces on the stream's `R`; providing
        // the service around the consuming effect satisfies it, with no
        // factory or layer threaded through the job definition.
        const events = yield* qffect
          .processJobs({ concurrency: 1, handlers: [MailerHandler] })
          .pipe(
            Stream.take(3),
            Stream.runCollect,
            Effect.provideService(UnitMailer, { send: (to) => Effect.sync(() => sent.push(to)) }),
          )

        assert.strictEqual(events[2]?.type, 'job.completed')
        assert.deepStrictEqual(sent, ['user@example.com'])
      }).pipe(Effect.provide(layerFor(MailerJob)))
    }),
  )

  it.effect('refuses to start a worker when a job on a polled queue has no handler', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect

      // Claiming is queue-scoped: this worker would claim `test.fail` jobs it
      // cannot run, so it must refuse to start before the first poll.
      const error = yield* qffect
        .processJobs({ concurrency: 1, queues: [PdfQueue], handlers: [SucceedHandler] })
        .pipe(Stream.take(1), Stream.runCollect, Effect.flip)

      assert.instanceOf(error, InvalidDefinitionError)
      assert.strictEqual(error.subject, 'worker handlers')
      assert.strictEqual(error.reason, 'job test.fail on polled queue test has no handler')
    }).pipe(Effect.provide(layerFor(SucceedJob, FailingJob))),
  )

  it.effect('refuses to start a worker with a handler for an unregistered job', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect

      const error = yield* qffect
        .processJobs({ concurrency: 1, handlers: [SucceedHandler, FailingHandler] })
        .pipe(Stream.take(1), Stream.runCollect, Effect.flip)

      assert.instanceOf(error, InvalidDefinitionError)
      assert.strictEqual(error.subject, 'handler for job test.fail')
      assert.strictEqual(error.reason, 'job is not registered')
    }).pipe(Effect.provide(layerFor(SucceedJob))),
  )

  it.effect('refuses to start a worker whose handler binds a contract that is not the registered one', () =>
    Effect.gen(function* () {
      const OtherQueue = defineQueue({ name: 'other', concurrency: 1 })
      const RogueQueueJob = defineJob({ name: SucceedJob.name, queue: OtherQueue, input: Input })
      const RogueQueueHandler = defineHandler(RogueQueueJob, () => Effect.void)
      const RogueTwinJob = defineJob({ name: SucceedJob.name, queue: PdfQueue, input: Input })
      const RogueTwinHandler = defineHandler(RogueTwinJob, () => Effect.void)

      const qffect = yield* Qffect

      const queueMismatch = yield* qffect
        .processJobs({ concurrency: 1, queues: [PdfQueue], handlers: [RogueQueueHandler] })
        .pipe(Stream.take(1), Stream.runCollect, Effect.flip)
      assert.instanceOf(queueMismatch, InvalidDefinitionError)
      assert.strictEqual(queueMismatch.subject, 'handler for job test.succeed')
      assert.strictEqual(queueMismatch.reason, 'job names queue other but is registered on queue test')

      const twinContract = yield* qffect
        .processJobs({ concurrency: 1, handlers: [RogueTwinHandler] })
        .pipe(Stream.take(1), Stream.runCollect, Effect.flip)
      assert.instanceOf(twinContract, InvalidDefinitionError)
      assert.strictEqual(twinContract.subject, 'handler for job test.succeed')
      assert.strictEqual(twinContract.reason, 'job is not the registered contract')
    }).pipe(Effect.provide(layerFor(SucceedJob))),
  )

  it.effect('refuses to start a worker with duplicate handlers for one job', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect

      const error = yield* qffect
        .processJobs({ concurrency: 1, handlers: [SucceedHandler, defineHandler(SucceedJob, () => Effect.void)] })
        .pipe(Stream.take(1), Stream.runCollect, Effect.flip)

      assert.instanceOf(error, InvalidDefinitionError)
      assert.strictEqual(error.subject, 'handler for job test.succeed')
      assert.strictEqual(error.reason, 'duplicate handler for the job')
    }).pipe(Effect.provide(layerFor(SucceedJob))),
  )

  it.effect('defaults the polled queues to the queues of the provided handlers', () =>
    Effect.gen(function* () {
      const OtherQueue = defineQueue({ name: 'test.other-queue', concurrency: 1 })
      const OtherJob = defineJob({ name: 'test.other-job', queue: OtherQueue, input: Input })
      const layer = Qffect.layer({
        jobs: [SucceedJob, OtherJob],
        queues: [PdfQueue, OtherQueue],
      }).pipe(Layer.provide(QffectStorageMemory))

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect

        // `OtherJob` has no handler here, but its queue is not polled either:
        // handler coverage is scoped to the selected queues, which default to
        // the handlers' queues rather than every registered queue.
        const events = yield* qffect
          .processJobs({ concurrency: 1, handlers: [SucceedHandler] })
          .pipe(Stream.take(1), Stream.runCollect)

        assert.deepStrictEqual(events, [{ type: 'worker.idle', queueNames: [PdfQueue.name] }])
      }).pipe(Effect.provide(layer))
    }),
  )
})
