import { assert, describe, it } from '@effect/vitest'
import { assertInstanceOf } from '@effect/vitest/utils'
import { Effect, Layer, Metric } from 'effect'
import { InvalidDefinitionError, Qffect, UnknownQueueError, defineQueue } from 'src'
import { QffectStorageMemory } from 'src/memory'
import {
  inspectQueuesReportsPausedQueues,
  inspectQueuesSortsPausedQueuesByName,
  pausedQueueAdmitsNothingWhileActiveQueuesClaim,
  pausedQueueDefersExpiredLeaseRecovery,
  pausedQueueExcludedFromAgedAndPriorityPhases,
  pausedQueueSettlesInflightWork,
  pausedQueueStillPrunesTerminalRecords,
  repausingPausedQueuePreservesPausedAt,
} from '../pause-contract'

const EmailQueue = defineQueue({ name: 'pause-email', concurrency: 5 })
const ReportQueue = defineQueue({ name: 'pause-report', concurrency: 5 })
// Never registered, so the runtime rejects pausing or resuming it.
const UnregisteredQueue = defineQueue({ name: 'pause-unregistered', concurrency: 5 })

// provideMerge keeps the storage in the layer output, so the runtime and any
// direct storage inspection share the one memoized adapter instance.
const layer = Qffect.layer({ jobs: [], queues: [EmailQueue, ReportQueue] }).pipe(
  Layer.provideMerge(QffectStorageMemory),
)

describe('Qffect queue pause storage contract (ADR-0028)', () => {
  it.effect('a paused queue admits nothing while active queues claim in the same batch', () =>
    pausedQueueAdmitsNothingWhileActiveQueuesClaim.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('a paused queue keeps its leases and settles in-flight work, deferring queued work to resume', () =>
    pausedQueueSettlesInflightWork.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('a paused queue does not reclaim expired-lease records until resume', () =>
    pausedQueueDefersExpiredLeaseRecovery.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('terminal-retention pruning runs for a paused queue', () =>
    pausedQueueStillPrunesTerminalRecords.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('a paused queue is excluded from both the aged and priority claim phases', () =>
    pausedQueueExcludedFromAgedAndPriorityPhases.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('inspectQueues reports a paused queue, including a fully drained one with no job groups', () =>
    inspectQueuesReportsPausedQueues.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('re-pausing an already-paused queue preserves the original pausedAt timestamp', () =>
    repausingPausedQueuePreservesPausedAt.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('reports paused queues sorted by queue name', () =>
    inspectQueuesSortsPausedQueuesByName.pipe(Effect.provide(QffectStorageMemory)),
  )
})

describe('Qffect.pauseQueue / Qffect.resumeQueue (ADR-0028)', () => {
  it.effect('pauses and resumes idempotently, observable through inspectQueues', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      yield* qffect.pauseQueue(EmailQueue)
      // Pausing an already-paused queue succeeds as a no-op.
      yield* qffect.pauseQueue(EmailQueue)
      const paused = yield* qffect.inspectQueues()
      assert.deepStrictEqual(
        paused.pausedQueues.map((queue) => queue.queueName),
        [EmailQueue.name],
      )

      yield* qffect.resumeQueue(EmailQueue)
      // Resuming an already-active queue succeeds as a no-op.
      yield* qffect.resumeQueue(EmailQueue)
      const resumed = yield* qffect.inspectQueues()
      assert.deepStrictEqual(resumed.pausedQueues, [])
    }).pipe(Effect.provide(layer), Effect.provideService(Metric.MetricRegistry, new Map())),
  )

  it.effect('fails with UnknownQueueError for an unregistered queue', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const pauseError = yield* qffect.pauseQueue(UnregisteredQueue).pipe(Effect.flip)
      assertInstanceOf(pauseError, UnknownQueueError)
      assert.strictEqual(pauseError.queueName, UnregisteredQueue.name)

      const resumeError = yield* qffect.resumeQueue(UnregisteredQueue).pipe(Effect.flip)
      assertInstanceOf(resumeError, UnknownQueueError)
      assert.strictEqual(resumeError.queueName, UnregisteredQueue.name)
    }).pipe(Effect.provide(layer)),
  )

  it.effect('rejects a same-name queue object that is not the registered contract', () =>
    Effect.gen(function* () {
      const DivergentEmailQueue = defineQueue({ name: EmailQueue.name, concurrency: 5 })
      const qffect = yield* Qffect

      const error = yield* qffect.pauseQueue(DivergentEmailQueue).pipe(Effect.flip)

      assertInstanceOf(error, InvalidDefinitionError)
      assert.strictEqual(error.subject, 'queue pause-email')
      assert.strictEqual(error.reason, 'queue is not the registered contract')
    }).pipe(Effect.provide(layer)),
  )

  it.effect('the memory paused-queue membership matches the issued operations after every transition', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const check = (expected: readonly string[]) =>
        Effect.gen(function* () {
          const snapshot = yield* qffect.inspectQueues()
          assert.deepStrictEqual(
            snapshot.pausedQueues.map((queue) => queue.queueName),
            [...expected].toSorted((left, right) => left.localeCompare(right)),
          )
        })

      yield* check([])
      yield* qffect.pauseQueue(EmailQueue)
      yield* check([EmailQueue.name])
      yield* qffect.pauseQueue(ReportQueue)
      yield* check([EmailQueue.name, ReportQueue.name])
      // Re-pausing changes no membership.
      yield* qffect.pauseQueue(EmailQueue)
      yield* check([EmailQueue.name, ReportQueue.name])
      yield* qffect.resumeQueue(EmailQueue)
      yield* check([ReportQueue.name])
      yield* qffect.resumeQueue(ReportQueue)
      yield* check([])
      // Re-resuming changes no membership.
      yield* qffect.resumeQueue(ReportQueue)
      yield* check([])
    }).pipe(Effect.provide(layer), Effect.provideService(Metric.MetricRegistry, new Map())),
  )
})
