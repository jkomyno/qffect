import { assert, describe, it } from '@effect/vitest'
import { assertInstanceOf, assertTrue } from '@effect/vitest/utils'
import { Effect, Layer, Schema, Stream } from 'effect'
import {
  EnqueueInputError,
  InvalidDefinitionError,
  InvalidEnqueueOptionsError,
  Qffect,
  defineHandler,
  defineJob,
  defineQueue,
} from 'src'
import { QffectStorageMemory } from 'src/memory'
import {
  enqueueBatchIsAtomic,
  enqueueBatchIsPositionalAndDeduplicates,
  enqueueBatchRejectsDuplicateIdBeforeDedup,
} from '../enqueue-batch-contract'

const BatchQueue = defineQueue({ name: 'enqueue-all', concurrency: 5 })

const Input = Schema.Struct({ value: Schema.String })

const Job = defineJob({ name: 'enqueue-all.job', queue: BatchQueue, input: Input })
const Handler = defineHandler(Job, () => Effect.void)

const layer = Qffect.layer({ jobs: [Job], queues: [BatchQueue] }).pipe(Layer.provide(QffectStorageMemory))

describe('batch enqueue (ADR-0024)', () => {
  it.effect('enqueueBatch returns positional results and deduplicates per name (memory adapter)', () =>
    enqueueBatchIsPositionalAndDeduplicates.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('enqueueBatch is all-or-nothing: a duplicate job id writes nothing (memory adapter)', () =>
    enqueueBatchIsAtomic.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('enqueueBatch rejects duplicate job ids before idempotency deduplication (memory adapter)', () =>
    enqueueBatchRejectsDuplicateIdBeforeDedup.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('enqueueAll resolves each entry positionally, including within-batch duplicate keys', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const results = yield* qffect.enqueueAll(Job, [
        { input: { value: 'a' }, options: { idempotency: { key: 'dup' } } },
        { input: { value: 'b' }, options: { idempotency: { key: 'dup' } } },
        { input: { value: 'c' } },
      ])

      // The first occurrence inserts; the later one reports its job id, exactly
      // as two sequential enqueues would resolve.
      assert.strictEqual(results[0].outcome, 'enqueued')
      assertTrue(results[1].outcome === 'idempotent')
      assert.strictEqual(results[1].jobId, results[0].jobId)
      assert.strictEqual(results[2].outcome, 'enqueued')
      assert.notStrictEqual(results[2].jobId, results[0].jobId)
    }).pipe(Effect.provide(layer)),
  )

  it.effect('enqueueAll deduplicates against a record an earlier call enqueued', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const first = yield* qffect.enqueue(Job, { value: 'x' }, { idempotency: { key: 'existing' } })

      const results = yield* qffect.enqueueAll(Job, [
        { input: { value: 'y' }, options: { idempotency: { key: 'existing' } } },
        { input: { value: 'z' } },
      ])
      assert.deepStrictEqual(results[0], { jobId: first.jobId, outcome: 'idempotent' })
      assert.strictEqual(results[1].outcome, 'enqueued')
    }).pipe(Effect.provide(layer)),
  )

  it.effect('enqueueAll fails before any write when an entry input is invalid, naming the entry position', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const error = yield* qffect
        .enqueueAll(Job, [{ input: { value: 'ok' } }, { input: { value: 1 } as never }])
        .pipe(Effect.flip)

      assertInstanceOf(error, EnqueueInputError)
      assertTrue(error.issues.some((issue) => issue.startsWith('entries[1]')))

      // The valid entry was not written either: the worker has nothing to claim.
      const events = yield* qffect
        .processJobs({ concurrency: 1, handlers: [Handler] })
        .pipe(Stream.take(1), Stream.runCollect)
      assert.strictEqual(events[0]?.type, 'worker.idle')
    }).pipe(Effect.provide(layer)),
  )

  it.effect('enqueueAll fails before any write when an entry option is invalid, naming the entry position', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const error = yield* qffect
        .enqueueAll(Job, [{ input: { value: 'ok' } }, { input: { value: 'bad' }, options: { delay: '-5 seconds' } }])
        .pipe(Effect.flip)

      assertInstanceOf(error, InvalidEnqueueOptionsError)
      assert.strictEqual(error.subject, 'entries[1].delay')

      const events = yield* qffect
        .processJobs({ concurrency: 1, handlers: [Handler] })
        .pipe(Stream.take(1), Stream.runCollect)
      assert.strictEqual(events[0]?.type, 'worker.idle')
    }).pipe(Effect.provide(layer)),
  )

  it.effect('enqueueAll rejects a same-name job object that is not the registered contract', () =>
    Effect.gen(function* () {
      const DivergentJob = defineJob({
        name: Job.name,
        queue: BatchQueue,
        input: Schema.Struct({ count: Schema.Number }),
      })
      const qffect = yield* Qffect

      const error = yield* qffect.enqueueAll(DivergentJob, [{ input: { count: 1 } }]).pipe(Effect.flip)

      assertInstanceOf(error, InvalidDefinitionError)
      assert.strictEqual(error.subject, 'job enqueue-all.job')
      assert.strictEqual(error.reason, 'job is not the registered contract')
    }).pipe(Effect.provide(layer)),
  )

  it.effect('records a batch inserts are indistinguishable from sequentially enqueued ones', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const enqueued = yield* qffect.enqueueAll(Job, [
        { input: { value: 'a' } },
        { input: { value: 'b' } },
        { input: { value: 'c' } },
      ])

      // Each record carries its own lifecycle, settles independently, and
      // completes — the worker treats them like any other queued records.
      const events = yield* qffect
        .processJobs({ concurrency: 3, handlers: [Handler] })
        .pipe(Stream.take(9), Stream.runCollect)
      const completed = events.filter((event) => event.type === 'job.completed')
      assert.deepStrictEqual(
        completed.map((event) => event.jobId).toSorted(),
        enqueued.map((result) => result.jobId).toSorted(),
      )
    }).pipe(Effect.provide(layer)),
  )
})
