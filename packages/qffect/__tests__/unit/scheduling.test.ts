import { assert, describe, it } from '@effect/vitest'
import { assertDefined, assertTrue } from '@effect/vitest/utils'
import { DateTime, Deferred, Duration, Effect, Fiber, Layer, Metric, Option, Result, Schema, Stream } from 'effect'
import { TestClock } from 'effect/testing'
import {
  Qffect,
  QffectHeartbeatInterval,
  QffectLeaseDuration,
  QffectPollInterval,
  QffectQueueLatency,
  QffectRetentionMaintenanceInterval,
  QffectStorage,
  QffectStorageError,
  QffectStorageTransientRetryPolicy,
  QffectTerminalRetentionPolicy,
  defineBatchHandler,
  defineHandler,
  defineJob,
  defineQueue,
  makeQueueSnapshot,
} from 'src'
import type { TerminalRetentionPolicy, WorkerEvent } from 'src'
import { QffectStorageMemory } from 'src/memory'

const SchedulingQueue = defineQueue({
  name: 'scheduling',
  concurrency: 10,
})

const Input = Schema.Struct({
  value: Schema.String,
})

const fixedEpochMillis = Date.UTC(2026, 5, 13, 0, 0, 0, 0)

// provideMerge keeps the storage in the layer output, so tests can seed and
// inspect records through the same memoized adapter instance the runtime uses.
const layerFor = (...jobs: Parameters<typeof Qffect.layer>[0]['jobs']) =>
  Qffect.layer({
    jobs,
    queues: [SchedulingQueue],
  }).pipe(Layer.provideMerge(QffectStorageMemory))

const completeAll = (items: ReadonlyArray<{ readonly ctx: { readonly jobId: string } }>) =>
  items.map((item) => ({ jobId: item.ctx.jobId, result: Result.void }))

const eventsOfType = <Type extends WorkerEvent['type']>(events: readonly WorkerEvent[], type: Type) =>
  events.filter((event): event is Extract<WorkerEvent, { type: Type }> => event.type === type)

/** Memory storage that counts how many records `claimBatch` has handed out. */
const makeCountingStorage = () => {
  let claimedRecords = 0
  const layer = Layer.effect(
    QffectStorage,
    Effect.gen(function* () {
      const memory = yield* QffectStorage
      return QffectStorage.of({
        ...memory,
        claimBatch: (request) =>
          memory.claimBatch(request).pipe(
            Effect.tap((claimed) =>
              Effect.sync(() => {
                claimedRecords += claimed.length
              }),
            ),
          ),
      })
    }).pipe(Effect.provide(QffectStorageMemory)),
  )
  return { layer, claimedRecords: () => claimedRecords }
}

describe('Qffect continuous claiming (ADR-0022)', () => {
  it.effect('does not start a handler when stream backpressure stalls past a stolen lease', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      let invocations = 0
      const StalledJob = defineJob({
        name: 'scheduling.stalled-stolen',
        queue: SchedulingQueue,
        input: Input,
        retry: { attempts: 2 },
      })
      const StalledHandler = defineHandler(StalledJob, () =>
        Effect.sync(() => {
          invocations += 1
        }),
      )
      const layer = Qffect.layer({ jobs: [StalledJob], queues: [SchedulingQueue] }).pipe(
        Layer.provideMerge(QffectStorageMemory),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const storage = yield* QffectStorage
        const resumeConsumer = yield* Deferred.make<void>()
        const firstIdleSeen = yield* Deferred.make<void>()
        const sixEventsSeen = yield* Deferred.make<void>()
        const events: WorkerEvent[] = []
        const consumer = yield* qffect
          .processJobs({ concurrency: 1, workerId: 'worker-stalled', handlers: [StalledHandler] })
          .pipe(
            Stream.runForEach((event) =>
              Effect.gen(function* () {
                events.push(event)
                if (events.length === 1) {
                  yield* Deferred.succeed(firstIdleSeen, void 0)
                  yield* Deferred.await(resumeConsumer)
                }
                if (events.length >= 6) {
                  yield* Deferred.succeed(sixEventsSeen, void 0)
                }
              }),
            ),
            Effect.provideService(QffectPollInterval, Duration.seconds(1)),
            Effect.provideService(QffectLeaseDuration, Duration.seconds(1)),
            Effect.provideService(QffectHeartbeatInterval, Duration.millis(500)),
            Effect.provideService(QffectStorageTransientRetryPolicy, {
              times: 1,
              baseDelay: Duration.millis(100),
              jitter: false,
            }),
            Effect.forkChild,
          )
        yield* Deferred.await(firstIdleSeen)
        const initialIdle = events.slice(0, 1)
        assert.deepStrictEqual(
          initialIdle.map((event) => event.type),
          ['worker.idle'],
        )
        yield* TestClock.adjust(Duration.seconds(1))
        yield* Effect.yieldNow

        const enqueued = yield* qffect.enqueue(StalledJob, { value: 'stolen' })
        yield* TestClock.adjust(Duration.seconds(1))
        yield* Effect.yieldNow
        yield* TestClock.adjust(Duration.seconds(1))
        yield* Effect.yieldNow

        const stolenAt = yield* DateTime.now
        const stolen = yield* storage.claimBatch({
          queues: [{ name: SchedulingQueue.name, concurrency: SchedulingQueue.concurrency }],
          now: stolenAt,
          workerId: 'worker-thief',
          leaseToken: 'lease-thief',
          leaseExpiresAt: DateTime.addDuration(stolenAt, Duration.minutes(1)),
          maxCount: 1,
        })
        assert.lengthOf(stolen, 1)
        const stolenRecord = stolen[0]
        assertDefined(stolenRecord)
        assert.strictEqual(stolenRecord.jobId, enqueued.jobId)
        assert.strictEqual(stolenRecord.workerId, 'worker-thief')
        assert.strictEqual(stolenRecord.attempt, 2)

        yield* Deferred.succeed(resumeConsumer, void 0)
        yield* Deferred.await(sixEventsSeen)

        assert.deepStrictEqual(
          events.slice(1, 6).map((event) => event.type),
          ['worker.idle', 'job.claimed', 'job.started', 'job.lost', 'worker.idle'],
        )
        const lost = events[4]
        assertTrue(lost?.type === 'job.lost')
        assert.strictEqual(lost.jobId, enqueued.jobId)
        assert.strictEqual(lost.reason, 'stale-claim')
        assert.strictEqual(invocations, 0)

        const afterReleaseAt = yield* DateTime.now
        const afterStalledRelease = yield* storage.claimBatch({
          queues: [{ name: SchedulingQueue.name, concurrency: SchedulingQueue.concurrency }],
          now: afterReleaseAt,
          workerId: 'worker-after-stalled-release',
          leaseToken: 'lease-after-stalled-release',
          leaseExpiresAt: DateTime.addDuration(afterReleaseAt, Duration.minutes(1)),
          maxCount: 1,
        })
        assert.deepStrictEqual(afterStalledRelease, [])
        yield* Fiber.interrupt(consumer)
      }).pipe(Effect.provide(layer))
    }),
  )

  it.effect('does not start a batch handler when the unit lease is expired before dispatch', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      let claimCalls = 0
      let invocations = 0
      const BatchJob = defineJob({ name: 'scheduling.expired-batch-start', queue: SchedulingQueue, input: Input })
      const BatchHandler = defineBatchHandler(BatchJob, { maxSize: 2 }, ({ items }) =>
        Effect.sync(() => {
          invocations += 1
          return completeAll(items)
        }),
      )
      const ExpiredFirstClaimStorage = Layer.effect(
        QffectStorage,
        Effect.gen(function* () {
          const memory = yield* QffectStorage
          return QffectStorage.of({
            ...memory,
            claimBatch: (request) =>
              Effect.gen(function* () {
                if (claimCalls > 0) {
                  return []
                }
                claimCalls += 1
                const claimed = yield* memory.claimBatch(request)
                return claimed.map((record) => ({
                  ...record,
                  leaseExpiresAt: DateTime.subtractDuration(request.now, Duration.millis(1)),
                }))
              }),
          })
        }).pipe(Effect.provide(QffectStorageMemory)),
      )
      const layer = Qffect.layer({ jobs: [BatchJob], queues: [SchedulingQueue] }).pipe(
        Layer.provideMerge(ExpiredFirstClaimStorage),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const first = yield* qffect.enqueue(BatchJob, { value: 'first' })
        yield* TestClock.adjust(Duration.millis(1))
        const second = yield* qffect.enqueue(BatchJob, { value: 'second' })

        const events = yield* qffect
          .processJobs({ concurrency: 2, handlers: [BatchHandler] })
          .pipe(Stream.take(7), Stream.runCollect)

        assert.deepStrictEqual(
          events.map((event) => event.type),
          ['job.claimed', 'job.started', 'job.claimed', 'job.started', 'job.lost', 'job.lost', 'worker.idle'],
        )
        assert.deepStrictEqual(
          eventsOfType(events, 'job.lost')
            .map((event) => event.jobId)
            .toSorted(),
          [first.jobId, second.jobId].toSorted(),
        )
        assert.strictEqual(invocations, 0)

        const queueLatency = yield* Metric.value(
          Metric.withAttributes(QffectQueueLatency, {
            'qffect.job.name': BatchJob.name,
            'qffect.queue.name': SchedulingQueue.name,
          }),
        )
        assert.strictEqual(queueLatency.count, 0)
      }).pipe(Effect.provide(layer), Effect.provideService(Metric.MetricRegistry, new Map()))
    }),
  )

  it.effect('keeps claiming and settling fast jobs on free slots while a slow job runs', () =>
    Effect.gen(function* () {
      const slowGate = yield* Deferred.make<void>()
      let slowFinished = false
      const SlowJob = defineJob({ name: 'scheduling.slow', queue: SchedulingQueue, input: Input })
      const FastJob = defineJob({ name: 'scheduling.fast', queue: SchedulingQueue, input: Input })
      const SlowHandler = defineHandler(SlowJob, () =>
        Effect.gen(function* () {
          yield* Deferred.await(slowGate)
          slowFinished = true
        }),
      )
      const FastHandler = defineHandler(FastJob, () => Effect.void)

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(SlowJob, { value: 'slow' })
        const fast = yield* Effect.forEach(['fast-1', 'fast-2', 'fast-3'], (value) =>
          qffect.enqueue(FastJob, { value }),
        )

        // Concurrency 2: the first claim takes the slow job plus one fast
        // job. Under poll-discrete claiming the remaining fast jobs would
        // wait for the slow job to settle; continuous claiming refills the
        // freed slot after each fast settlement, with no clock advance.
        const events = yield* qffect
          .processJobs({ concurrency: 2, handlers: [SlowHandler, FastHandler] })
          .pipe(Stream.take(11), Stream.runCollect)

        // The slow job is visible as claimed/started while it runs, but it has
        // not settled; continuous claiming still drains the fast jobs.
        assert.lengthOf(
          events.filter((event) => 'jobName' in event && event.jobName === SlowJob.name),
          2,
        )
        assert.isUndefined(events.find((event) => event.type === 'job.completed' && event.jobName === SlowJob.name))
        const completed = eventsOfType(events, 'job.completed')
        assert.deepStrictEqual(
          completed.map((event) => event.jobId).toSorted(),
          fast.map((result) => result.jobId).toSorted(),
        )
        assert.isFalse(slowFinished)
      }).pipe(Effect.provide(layerFor(SlowJob, FastJob)))
    }),
  )

  it.effect('bounds records in flight across refills, counted in records with a batch handler', () =>
    Effect.gen(function* () {
      const slowGate = yield* Deferred.make<void>()
      let slowFinished = false
      let activeRecords = 0
      let maxActiveRecords = 0
      const calls: string[][] = []
      const SlowJob = defineJob({ name: 'scheduling.weighted-slow', queue: SchedulingQueue, input: Input })
      const BatchJob = defineJob({ name: 'scheduling.weighted-batch', queue: SchedulingQueue, input: Input })
      const SlowHandler = defineHandler(SlowJob, () =>
        Effect.gen(function* () {
          activeRecords += 1
          maxActiveRecords = Math.max(maxActiveRecords, activeRecords)
          yield* Deferred.await(slowGate)
          slowFinished = true
        }),
      )
      const BatchHandler = defineBatchHandler(BatchJob, { maxSize: 10 }, ({ items }) =>
        Effect.sync(() => {
          activeRecords += items.length
          maxActiveRecords = Math.max(maxActiveRecords, activeRecords)
          calls.push(items.map((item) => item.input.value))
          activeRecords -= items.length
          return completeAll(items)
        }),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        // Stepped so the claim order is the enqueue order, not the random
        // job id tail of same-instant enqueues.
        yield* qffect.enqueue(SlowJob, { value: 'slow' })
        yield* TestClock.adjust(Duration.millis(1))
        yield* Effect.forEach(['b1', 'b2', 'b3', 'b4', 'b5', 'b6'], (value) =>
          qffect.enqueue(BatchJob, { value }).pipe(Effect.tap(() => TestClock.adjust(Duration.millis(1)))),
        )

        // Concurrency 3 with one slot pinned by the slow job: every claim —
        // initial and refill — has two free slots, so `maxSize: 10` never
        // produces a call larger than the slot budget allows. Slots are
        // counted in records, not handler calls: if a batch call held one
        // slot, the refills would see three free slots and fatter calls.
        yield* qffect
          .processJobs({ concurrency: 3, handlers: [SlowHandler, BatchHandler] })
          .pipe(Stream.take(18), Stream.runDrain)

        assert.deepStrictEqual(calls, [
          ['b1', 'b2'],
          ['b3', 'b4'],
          ['b5', 'b6'],
        ])
        assert.isAtMost(maxActiveRecords, 3)
        assert.isFalse(slowFinished)
      }).pipe(Effect.provide(layerFor(SlowJob, BatchJob)))
    }),
  )

  // The worker publishes live events into a suspend-strategy buffer sized at
  // `concurrency * 2` (worker.ts). Every claimed unit emits its `job.claimed`
  // event before anything else, so once a consumer stalls, claiming can run
  // at most `bufferSize` units ahead of the `concurrency` slots already in
  // flight: `concurrency + concurrency * 2` claimed records total. The due
  // backlog is sized far above that bound so the buffer — not the backlog —
  // is what provably stops the claiming.
  const backpressureConcurrency = 2
  const backpressureEventBufferSize = backpressureConcurrency * 2
  const maxClaimedWhileStalled = backpressureConcurrency + backpressureEventBufferSize
  const backpressureBacklog = 20

  it.effect('halts refill within the event buffer when the consumer stops pulling', () =>
    Effect.gen(function* () {
      const counting = makeCountingStorage()
      const FastJob = defineJob({ name: 'scheduling.stalled', queue: SchedulingQueue, input: Input })
      const FastHandler = defineHandler(FastJob, () => Effect.void)
      const layer = Qffect.layer({ jobs: [FastJob], queues: [SchedulingQueue] }).pipe(
        Layer.provideMerge(counting.layer),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* Effect.forEach(
          Array.from({ length: backpressureBacklog }, (_, index) => `job-${index}`),
          (value) => qffect.enqueue(FastJob, { value }),
        )

        const firstEvent = yield* Deferred.make<void>()
        const consumer = yield* qffect
          .processJobs({ concurrency: backpressureConcurrency, handlers: [FastHandler] })
          .pipe(
            Stream.runForEach(() => Deferred.succeed(firstEvent, void 0).pipe(Effect.andThen(Effect.never))),
            Effect.forkChild,
          )
        yield* Deferred.await(firstEvent)
        // Give the worker every chance to keep going: poll-interval wakes
        // change nothing because undelivered events keep the slots held.
        yield* TestClock.adjust(Duration.seconds(10))

        // The in-flight slots plus the units whose live start events drained
        // into the buffer before it filled: far below the due backlog.
        assert.isAtLeast(counting.claimedRecords(), backpressureConcurrency)
        assert.isAtMost(counting.claimedRecords(), maxClaimedWhileStalled)
        yield* Fiber.interrupt(consumer)
      }).pipe(Effect.provide(layer))
    }),
  )

  it.effect('claims a bounded amount of work for a finite consumer and stops at close', () =>
    Effect.gen(function* () {
      const counting = makeCountingStorage()
      const FastJob = defineJob({ name: 'scheduling.finite', queue: SchedulingQueue, input: Input })
      const FastHandler = defineHandler(FastJob, () => Effect.void)
      const layer = Qffect.layer({ jobs: [FastJob], queues: [SchedulingQueue] }).pipe(
        Layer.provideMerge(counting.layer),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* Effect.forEach(
          Array.from({ length: backpressureBacklog }, (_, index) => `job-${index}`),
          (value) => qffect.enqueue(FastJob, { value }),
        )

        const events = yield* qffect
          .processJobs({ concurrency: backpressureConcurrency, handlers: [FastHandler] })
          .pipe(Stream.take(3), Stream.runCollect)
        assert.lengthOf(events, 3)

        const claimedAtClose = counting.claimedRecords()
        assert.isAtMost(claimedAtClose, maxClaimedWhileStalled)

        // The stream is closed: poll-interval wakes claim nothing further.
        yield* TestClock.adjust(Duration.seconds(10))
        assert.strictEqual(counting.claimedRecords(), claimedAtClose)
      }).pipe(Effect.provide(layer))
    }),
  )

  it.effect('drains records claimed by a refill that raced the interruption', () =>
    Effect.gen(function* () {
      const refillEntered = yield* Deferred.make<void>()
      const refillMayReturn = yield* Deferred.make<void>()
      const interruptReturned = yield* Deferred.make<void>()
      let claims = 0
      const FastJob = defineJob({ name: 'scheduling.race-fast', queue: SchedulingQueue, input: Input })
      const SlowJob = defineJob({ name: 'scheduling.race-slow', queue: SchedulingQueue, input: Input })
      const FastHandler = defineHandler(FastJob, () => Effect.void)
      const SlowHandler = defineHandler(SlowJob, () => Effect.never)
      // Blocks the second claim — the refill triggered by the fast job's
      // settlement — after storage has already leased its records.
      const BlockingRefillStorage = Layer.effect(
        QffectStorage,
        Effect.gen(function* () {
          const memory = yield* QffectStorage
          return QffectStorage.of({
            ...memory,
            claimBatch: (request) =>
              memory.claimBatch(request).pipe(
                Effect.tap(() =>
                  Effect.suspend(() => {
                    claims += 1
                    return claims === 2
                      ? Deferred.succeed(refillEntered, void 0).pipe(Effect.andThen(Deferred.await(refillMayReturn)))
                      : Effect.void
                  }),
                ),
              ),
          })
        }).pipe(Effect.provide(QffectStorageMemory)),
      )
      const layer = Qffect.layer({ jobs: [FastJob, SlowJob], queues: [SchedulingQueue] }).pipe(
        Layer.provideMerge(BlockingRefillStorage),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        // Stepped so the first claim deterministically takes the fast and
        // slow records, leaving the extra one to the refill this test pins.
        const fast = yield* qffect.enqueue(FastJob, { value: 'fast' })
        yield* TestClock.adjust(Duration.millis(1))
        const slow = yield* qffect.enqueue(SlowJob, { value: 'slow' })
        yield* TestClock.adjust(Duration.millis(1))
        const extra = yield* qffect.enqueue(SlowJob, { value: 'extra' })

        const worker = yield* Effect.forkChild(
          qffect.runWorker({ concurrency: 2, handlers: [FastHandler, SlowHandler] }),
        )
        yield* Deferred.await(refillEntered)
        const interrupt = yield* Fiber.interrupt(worker).pipe(
          Effect.tap(() => Deferred.succeed(interruptReturned, void 0)),
          Effect.forkChild,
        )
        // The interruption must wait for the in-flight refill claim: its
        // records already carry this worker's lease in storage.
        const returnedBeforeRefillFinished = yield* Deferred.poll(interruptReturned)
        assertTrue(Option.isNone(returnedBeforeRefillFinished))
        yield* Deferred.succeed(refillMayReturn, void 0)
        yield* Fiber.join(interrupt)

        // Both the first claim's slow record and the refill's record were
        // released without consuming attempts; the completed fast record
        // stays settled.
        const storage = yield* QffectStorage
        const now = yield* DateTime.now
        const reclaimed = yield* storage.claimBatch({
          queues: [{ name: SchedulingQueue.name, concurrency: SchedulingQueue.concurrency }],
          now,
          workerId: 'worker-after-refill-race',
          leaseToken: 'lease-after-refill-race',
          leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
          maxCount: 3,
        })
        assert.deepStrictEqual(reclaimed.map((record) => record.jobId).toSorted(), [slow.jobId, extra.jobId].toSorted())
        assert.deepStrictEqual(
          reclaimed.map((record) => record.attempt),
          [1, 1],
        )
        assert.notInclude(
          reclaimed.map((record) => record.jobId),
          fast.jobId,
        )
      }).pipe(Effect.provide(layer))
    }),
  )

  it.effect('emits no worker.idle for an empty claim while units are in flight', () =>
    Effect.gen(function* () {
      const slowStarted = yield* Deferred.make<void>()
      const emptyClaimSeen = yield* Deferred.make<void>()
      const SlowJob = defineJob({ name: 'scheduling.busy-slow', queue: SchedulingQueue, input: Input })
      const FastJob = defineJob({ name: 'scheduling.busy-fast', queue: SchedulingQueue, input: Input })
      const SlowHandler = defineHandler(SlowJob, () =>
        Deferred.succeed(slowStarted, void 0).pipe(Effect.andThen(Effect.never)),
      )
      const FastHandler = defineHandler(FastJob, () => Effect.void)
      const ObservingStorage = Layer.effect(
        QffectStorage,
        Effect.gen(function* () {
          const memory = yield* QffectStorage
          return QffectStorage.of({
            ...memory,
            claimBatch: (request) =>
              memory
                .claimBatch(request)
                .pipe(
                  Effect.tap((claimed) =>
                    claimed.length === 0 ? Deferred.succeed(emptyClaimSeen, void 0) : Effect.void,
                  ),
                ),
          })
        }).pipe(Effect.provide(QffectStorageMemory)),
      )
      const layer = Qffect.layer({ jobs: [SlowJob, FastJob], queues: [SchedulingQueue] }).pipe(
        Layer.provideMerge(ObservingStorage),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(SlowJob, { value: 'slow' })

        const consumer = yield* qffect
          .processJobs({ concurrency: 2, handlers: [SlowHandler, FastHandler] })
          .pipe(Stream.take(5), Stream.runCollect, Effect.forkChild)
        yield* Deferred.await(slowStarted)
        // The worker has one free slot and storage has nothing due: the
        // empty claim emits nothing, because the worker is busy, not idle.
        yield* Deferred.await(emptyClaimSeen)

        // Nothing settles — the slow job still runs — so the next claim is
        // woken by the poll interval and picks up the late enqueue.
        const fast = yield* qffect.enqueue(FastJob, { value: 'fast' })
        yield* TestClock.adjust(Duration.seconds(1))

        const events = yield* Fiber.join(consumer)
        assert.deepStrictEqual(
          events.map((event) => event.type),
          ['job.claimed', 'job.started', 'job.claimed', 'job.started', 'job.completed'],
        )
        assert.isUndefined(events.find((event) => event.type === 'worker.idle'))
        const completed = eventsOfType(events, 'job.completed')
        assert.deepStrictEqual(
          completed.map((event) => event.jobId),
          [fast.jobId],
        )
      }).pipe(Effect.provide(layer))
    }),
  )

  it.effect('emits worker.idle once per empty claim with every slot free, paced by the poll interval', () =>
    Effect.gen(function* () {
      const IdleJob = defineJob({ name: 'scheduling.idle', queue: SchedulingQueue, input: Input })
      const IdleHandler = defineHandler(IdleJob, () => Effect.void)

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const seen: WorkerEvent[] = []
        const firstIdle = yield* Deferred.make<void>()
        const secondIdle = yield* Deferred.make<void>()
        const consumer = yield* qffect.processJobs({ concurrency: 2, handlers: [IdleHandler] }).pipe(
          Stream.runForEach((event) =>
            Effect.suspend(() => {
              seen.push(event)
              switch (seen.length) {
                case 1:
                  return Deferred.succeed(firstIdle, void 0)
                case 2:
                  return Deferred.succeed(secondIdle, void 0)
                default:
                  return Effect.void
              }
            }),
          ),
          Effect.forkChild,
        )

        // The first idle event needs no clock advance: the idle sleep runs
        // at the start of the next claim attempt, after the emission.
        yield* Deferred.await(firstIdle)
        assert.deepStrictEqual(seen, [{ type: 'worker.idle', queueNames: [SchedulingQueue.name] }])

        // Just short of the poll interval nothing new is emitted: one empty
        // claim emits exactly one idle event.
        yield* TestClock.adjust(Duration.millis(999))
        assert.lengthOf(seen, 1)

        // Completing the interval wakes the next claim attempt, which is
        // empty again with every slot free: the second idle event.
        yield* TestClock.adjust(Duration.millis(1))
        yield* Deferred.await(secondIdle)
        assert.deepStrictEqual(
          seen.map((event) => event.type),
          ['worker.idle', 'worker.idle'],
        )
        yield* Fiber.interrupt(consumer)
      }).pipe(Effect.provide(layerFor(IdleJob)))
    }),
  )

  it.effect('groups refill claims by job name without merging records from earlier claims', () =>
    Effect.gen(function* () {
      const firstCallStarted = yield* Deferred.make<void>()
      const firstCallGate = yield* Deferred.make<void>()
      const calls: string[][] = []
      const GroupJob = defineJob({ name: 'scheduling.group', queue: SchedulingQueue, input: Input })
      const GroupHandler = defineBatchHandler(GroupJob, { maxSize: 10 }, ({ items }) =>
        Effect.gen(function* () {
          calls.push(items.map((item) => item.input.value))
          if (calls.length === 1) {
            yield* Deferred.succeed(firstCallStarted, void 0)
            yield* Deferred.await(firstCallGate)
          }
          return completeAll(items)
        }),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(GroupJob, { value: 'b1' })
        yield* qffect.enqueue(GroupJob, { value: 'b2' })

        const consumer = yield* qffect
          .processJobs({ concurrency: 4, handlers: [GroupHandler] })
          .pipe(Stream.take(12), Stream.runCollect, Effect.forkChild)
        yield* Deferred.await(firstCallStarted)

        // Two more records become due while the first call is still running
        // and `maxSize` could fit all four: the refill claim still groups
        // only its own records into a second call.
        yield* qffect.enqueue(GroupJob, { value: 'b3' })
        yield* qffect.enqueue(GroupJob, { value: 'b4' })
        yield* TestClock.adjust(Duration.seconds(1))

        yield* Deferred.succeed(firstCallGate, void 0)
        const events = yield* Fiber.join(consumer)
        // Same-instant enqueues tie claim order up to the random job id
        // tail, so each call's membership is asserted sorted; the split into
        // two calls is what this test pins down.
        assert.deepStrictEqual(
          calls.map((call) => call.toSorted()),
          [
            ['b1', 'b2'],
            ['b3', 'b4'],
          ],
        )
        assert.lengthOf(eventsOfType(events, 'job.completed'), 4)
      }).pipe(Effect.provide(layerFor(GroupJob)))
    }),
  )

  it.effect('keeps the maintenance cadence independent of claim frequency', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      const MaintJob = defineJob({ name: 'scheduling.maintenance', queue: SchedulingQueue, input: Input })
      const MaintHandler = defineHandler(MaintJob, () => Effect.void)
      const retention: TerminalRetentionPolicy = {
        completed: { maxAge: Duration.seconds(1), maxCount: 'unbounded' },
        failed: { maxAge: Duration.seconds(1), maxCount: 'unbounded' },
        pruneBatchLimit: 100,
      }

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* Effect.forEach(['a', 'b', 'c', 'd', 'e'], (value) => qffect.enqueue(MaintJob, { value }))

        // Idle events are dropped before counting: advancing the clock makes
        // the worker claim once per poll interval, and each of those claim
        // attempts is exactly the claim frequency the cadence must ignore.
        const seen: WorkerEvent[] = []
        const stormDrained = yield* Deferred.make<void>()
        const maintenanceRan = yield* Deferred.make<void>()
        const consumer = yield* qffect.processJobs({ concurrency: 1, handlers: [MaintHandler] }).pipe(
          Stream.filter((event) => event.type !== 'worker.idle'),
          Stream.take(16),
          Stream.runForEach((event) =>
            Effect.suspend(() => {
              seen.push(event)
              switch (seen.length) {
                case 15:
                  return Deferred.succeed(stormDrained, void 0)
                case 16:
                  return Deferred.succeed(maintenanceRan, void 0)
                default:
                  return Effect.void
              }
            }),
          ),
          Effect.provideService(QffectTerminalRetentionPolicy, retention),
          Effect.provideService(QffectRetentionMaintenanceInterval, Duration.minutes(1)),
          Effect.forkChild,
        )

        // Five settle-driven claims ran back to back inside one cadence
        // window: many claim attempts, no maintenance pass.
        yield* Deferred.await(stormDrained)
        assert.lengthOf(eventsOfType(seen, 'job.completed'), 5)
        assert.lengthOf(eventsOfType(seen, 'worker.pruned'), 0)

        // The next minute adds ~60 more poll-interval claim attempts; the
        // cadence still runs exactly one pass, which prunes the records the
        // storm settled.
        yield* TestClock.adjust(Duration.seconds(61))
        yield* Deferred.await(maintenanceRan)
        const pruned = seen[15]
        assertTrue(pruned?.type === 'worker.pruned')
        assert.strictEqual(pruned.deletedCompleted, 5)
        assert.strictEqual(pruned.deletedFailed, 0)
        assert.lengthOf(eventsOfType(seen, 'worker.pruned'), 1)
        yield* Fiber.join(consumer)
      }).pipe(Effect.provide(layerFor(MaintJob)))
    }),
  )

  it.effect('fails the worker stream with the typed storage error when claiming fails', () =>
    Effect.gen(function* () {
      const ClaimJob = defineJob({ name: 'scheduling.claim-failure', queue: SchedulingQueue, input: Input })
      const ClaimHandler = defineHandler(ClaimJob, () => Effect.void)
      const failingStorage = QffectStorage.of({
        enqueueBatch: Effect.fn('FailingClaimStorage.enqueueBatch')(() =>
          Effect.succeed([{ jobId: 'unused', outcome: 'enqueued' }] as const),
        ),
        claimBatch: Effect.fn('FailingClaimStorage.claimBatch')(() =>
          Effect.fail(new QffectStorageError({ operation: 'claimBatch', message: 'claim storage failed' })),
        ),
        heartbeat: Effect.fn('FailingClaimStorage.heartbeat')(() => Effect.succeed('stale' as const)),
        updateProgress: Effect.fn('FailingClaimStorage.updateProgress')(() => Effect.succeed('stale' as const)),
        complete: Effect.fn('FailingClaimStorage.complete')(() => Effect.succeed('stale' as const)),
        retry: Effect.fn('FailingClaimStorage.retry')(() => Effect.succeed('stale' as const)),
        fail: Effect.fn('FailingClaimStorage.fail')(() => Effect.succeed('stale' as const)),
        release: Effect.fn('FailingClaimStorage.release')(() => Effect.succeed('stale' as const)),
        pruneTerminalRecords: Effect.fn('FailingClaimStorage.pruneTerminalRecords')(() =>
          Effect.succeed({ deletedCompleted: 0, deletedFailed: 0 }),
        ),
        inspectQueues: Effect.fn('FailingClaimStorage.inspectQueues')((request) =>
          Effect.succeed(makeQueueSnapshot(request.now, [])),
        ),
        setQueuePaused: Effect.fn('FailingClaimStorage.setQueuePaused')(() => Effect.void),
      })
      const layer = Qffect.layer({ jobs: [ClaimJob], queues: [SchedulingQueue] }).pipe(
        Layer.provide(Layer.succeed(QffectStorage, failingStorage)),
      )

      const error = yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        return yield* qffect
          .processJobs({ concurrency: 1, handlers: [ClaimHandler] })
          .pipe(Stream.take(1), Stream.runCollect, Effect.flip)
      }).pipe(Effect.provide(layer))

      assert.instanceOf(error, QffectStorageError)
      assert.strictEqual(error.operation, 'claimBatch')
    }),
  )
})
