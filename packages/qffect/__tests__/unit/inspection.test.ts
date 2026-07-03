import { assert, describe, it } from '@effect/vitest'
import { assertDefined, assertInstanceOf } from '@effect/vitest/utils'
import { DateTime, Deferred, Duration, Effect, Fiber, Layer, Metric, Ref, Schema, Stream } from 'effect'
import { TestClock } from 'effect/testing'
import {
  InvalidInspectionOptionsError,
  Qffect,
  QffectSnapshotJobsGauge,
  QffectStorage,
  deriveQueueSnapshotCounts,
  defineHandler,
  defineJob,
  defineQueue,
} from 'src'
import type { StoredJobRecord, WorkerEvent } from 'src'
import { QffectStorageMemory } from 'src/memory'
import {
  expiredReclaimClearsProgressBeforeNextRun,
  releaseClearsProgressBeforeNextClaim,
  retryClearsProgressBeforeNextClaim,
} from '../progress-contract'

const InspectQueue = defineQueue({
  name: 'inspect',
  concurrency: 1,
})

const Input = Schema.Struct({
  value: Schema.String,
})

const RunningJob = defineJob({
  name: 'inspect.running',
  queue: InspectQueue,
  input: Input,
})

const DueJob = defineJob({
  name: 'inspect.due',
  queue: InspectQueue,
  input: Input,
})

const DelayedJob = defineJob({
  name: 'inspect.delayed',
  queue: InspectQueue,
  input: Input,
})

const DueHandler = defineHandler(DueJob, () => Effect.void)
const DelayedHandler = defineHandler(DelayedJob, () => Effect.void)

const layer = Qffect.layer({ jobs: [RunningJob, DueJob, DelayedJob], queues: [InspectQueue] }).pipe(
  Layer.provide(QffectStorageMemory),
)

const base = DateTime.makeUnsafe('2026-06-14T00:00:00.000Z')

describe('Qffect queue inspection', () => {
  it('derives complete snapshot counts from base partitions', () => {
    const counts = deriveQueueSnapshotCounts({
      due: 2,
      delayed: 3,
      activeRunning: 5,
      expiredRunning: 7,
      completed: 11,
      failed: 13,
    })

    assert.deepStrictEqual(counts, {
      due: 2,
      delayed: 3,
      queued: 5,
      activeRunning: 5,
      expiredRunning: 7,
      running: 12,
      completed: 11,
      failed: 13,
      terminal: 24,
      backlog: 12,
      total: 41,
    })
  })

  it.effect('orders memory inspection groups and running jobs by code units', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      const record = (queueName: string, jobId: string): StoredJobRecord => ({
        jobId,
        jobName: 'inspection.code-unit',
        queueName,
        input: { value: jobId },
        state: 'queued',
        attempt: 1,
        maxAttempts: 1,
        retryPolicy: { attempts: 1 },
        priority: 0,
        enqueuedAt: base,
        runAt: base,
      })

      yield* storage.enqueueBatch({
        records: [
          record('inspection-code-unit-running', 'a-first'),
          record('inspection-code-unit-running', 'B-second'),
        ],
      })
      const claimed = yield* storage.claimBatch({
        queues: [{ name: 'inspection-code-unit-running', concurrency: 2 }],
        now: base,
        workerId: 'code-unit-worker',
        leaseToken: 'code-unit-lease',
        leaseExpiresAt: DateTime.addDuration(base, '1 minute'),
        maxCount: 2,
      })
      assert.deepStrictEqual(
        claimed.map((job) => job.jobId),
        ['B-second', 'a-first'],
      )

      const runningSnapshot = yield* storage.inspectQueues({
        now: base,
        queueNames: ['inspection-code-unit-running'],
      })
      const [runningGroup] = runningSnapshot.groups
      assertDefined(runningGroup)
      assert.deepStrictEqual(
        runningGroup.runningJobs.map((job) => job.jobId),
        ['B-second', 'a-first'],
      )

      yield* storage.enqueueBatch({
        records: [record('a-queue', 'group-a'), record('B-queue', 'group-B')],
      })
      const groupSnapshot = yield* storage.inspectQueues({ now: base, queueNames: ['a-queue', 'B-queue'] })
      assert.deepStrictEqual(
        groupSnapshot.groups.map((group) => group.queueName),
        ['B-queue', 'a-queue'],
      )
    }).pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('returns storage-backed counts and the latest running-job progress', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(DateTime.toEpochMillis(base))
      const releaseRunning = yield* Deferred.make<void>()
      const progressWritten = yield* Deferred.make<void>()
      const RunningHandler = defineHandler(RunningJob, ({ ctx }) =>
        ctx
          .updateProgress({ message: 'halfway', current: 1, total: 2, percent: 50 })
          .pipe(
            Effect.andThen(Deferred.succeed(progressWritten, void 0)),
            Effect.andThen(Deferred.await(releaseRunning)),
          ),
      )

      const qffect = yield* Qffect
      yield* qffect.enqueue(RunningJob, { value: 'running' }, { priority: -1 })
      yield* qffect.enqueue(DueJob, { value: 'due' })
      yield* qffect.enqueue(DelayedJob, { value: 'delayed' }, { delay: Duration.hours(1) })

      const seen = yield* Ref.make<readonly WorkerEvent[]>([])
      const consumer = yield* qffect
        .processJobs({
          concurrency: 1,
          workerId: 'inspect-worker',
          handlers: [RunningHandler, DueHandler, DelayedHandler],
        })
        .pipe(
          Stream.runForEach((event) => Ref.update(seen, (events) => [...events, event])),
          Effect.forkChild,
        )
      yield* Deferred.await(progressWritten)

      const snapshot = yield* qffect.inspectQueues()
      const running = snapshot.groups.find((group) => group.jobName === RunningJob.name)
      const due = snapshot.groups.find((group) => group.jobName === DueJob.name)
      const delayed = snapshot.groups.find((group) => group.jobName === DelayedJob.name)
      assertDefined(running)
      assertDefined(due)
      assertDefined(delayed)

      assert.strictEqual(snapshot.totals.backlog, 2)
      assert.strictEqual(snapshot.totals.activeRunning, 1)
      assert.strictEqual(running.counts.running, 1)
      assert.strictEqual(running.counts.activeRunning, 1)
      assert.strictEqual(due.counts.due, 1)
      assert.strictEqual(delayed.counts.delayed, 1)

      const [runningJob] = running.runningJobs
      assertDefined(runningJob)
      assert.strictEqual(runningJob.workerId, 'inspect-worker')
      assert.strictEqual(runningJob.progress?.message, 'halfway')
      assert.strictEqual(runningJob.progress?.percent, 50)

      const backlogGauge = yield* Metric.value(
        Metric.withAttributes(QffectSnapshotJobsGauge, {
          'qffect.queue.name': InspectQueue.name,
          'qffect.job.name': DueJob.name,
          'qffect.snapshot.state': 'backlog',
        }),
      )
      assert.strictEqual(backlogGauge.value, 1)

      yield* Deferred.succeed(releaseRunning, void 0)
      yield* Fiber.interrupt(consumer)
    }).pipe(Effect.provide(layer), Effect.provideService(Metric.MetricRegistry, new Map())),
  )

  it.effect('clears memory progress on retry before the next claim', () =>
    retryClearsProgressBeforeNextClaim.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('clears memory progress on release before the next claim', () =>
    releaseClearsProgressBeforeNextClaim.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('clears memory progress on expired-lease reclaim', () =>
    expiredReclaimClearsProgressBeforeNextRun.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('streams scheduled queue snapshots without consuming worker events', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(DateTime.toEpochMillis(base))
      const qffect = yield* Qffect
      const consumer = yield* qffect
        .streamQueueSnapshots({ interval: Duration.seconds(1) })
        .pipe(Stream.take(2), Stream.runCollect, Effect.forkChild)
      yield* TestClock.adjust(Duration.seconds(1))
      const snapshots = yield* Fiber.join(consumer)

      assert.lengthOf(snapshots, 2)
      assert.strictEqual(snapshots[0]?.totals.total, 0)
      assert.deepStrictEqual(
        snapshots[0]?.groups.map((group) => group.jobName).toSorted(),
        [DelayedJob.name, DueJob.name, RunningJob.name].toSorted(),
      )
    }).pipe(Effect.provide(layer), Effect.provideService(Metric.MetricRegistry, new Map())),
  )

  it.effect('rejects invalid snapshot stream intervals through the typed error channel', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const malformedInterval = 'not-a-duration' as unknown as Duration.Input
      const malformed = yield* qffect
        .streamQueueSnapshots({ interval: malformedInterval })
        .pipe(Stream.take(1), Stream.runCollect, Effect.flip)
      assertInstanceOf(malformed, InvalidInspectionOptionsError)
      assert.strictEqual(malformed.subject, 'interval')
      assert.strictEqual(malformed.reason, 'must be a valid duration, got not-a-duration')

      const zero = yield* qffect
        .streamQueueSnapshots({ interval: Duration.zero })
        .pipe(Stream.take(1), Stream.runCollect, Effect.flip)
      assertInstanceOf(zero, InvalidInspectionOptionsError)
      assert.strictEqual(zero.subject, 'interval')
      assert.strictEqual(zero.reason, 'must be greater than zero')
    }).pipe(Effect.provide(layer), Effect.provideService(Metric.MetricRegistry, new Map())),
  )
})
