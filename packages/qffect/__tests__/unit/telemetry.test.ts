import { assert, describe, it } from '@effect/vitest'
import { Effect, Layer, Schema, Stream, Tracer } from 'effect'
import { Qffect, defineHandler, defineJob, defineQueue } from 'src'
import { QffectStorageMemory } from 'src/memory'

const TelemetryQueue = defineQueue({
  name: 'telemetry',
  concurrency: 1,
})

const Input = Schema.Struct({
  value: Schema.String,
})

class TracedJobFailed extends Schema.TaggedErrorClass<TracedJobFailed>()('TracedJobFailed', {
  reason: Schema.String,
}) {}

const SucceedJob = defineJob({
  name: 'telemetry.succeed',
  queue: TelemetryQueue,
  input: Input,
})

const SucceedHandler = defineHandler(SucceedJob, () => Effect.void)

const FailJob = defineJob({
  name: 'telemetry.fail',
  queue: TelemetryQueue,
  input: Input,
  retry: { attempts: 2 },
})

const FailHandler = defineHandler(FailJob, () => Effect.fail(new TracedJobFailed({ reason: 'boom' })))

const layerFor = (...jobs: Parameters<typeof Qffect.layer>[0]['jobs']) =>
  Qffect.layer({
    jobs,
    queues: [TelemetryQueue],
  }).pipe(Layer.provide(QffectStorageMemory))

/** Records every span the runtime opens, while preserving native span behavior. */
const makeRecordingTracer = () => {
  const spans: Tracer.NativeSpan[] = []
  const tracer = Tracer.make({
    span(options) {
      const span = new Tracer.NativeSpan(options)
      spans.push(span)
      return span
    },
  })
  return { spans, tracer }
}

describe('Qffect telemetry', () => {
  it.effect('collects spans across the enqueue, claim, run, and complete lifecycle', () =>
    Effect.gen(function* () {
      const { spans, tracer } = makeRecordingTracer()

      const enqueued = yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const result = yield* qffect.enqueue(SucceedJob, { value: 'traced' })
        yield* qffect.processJobs({ concurrency: 1, handlers: [SucceedHandler] }).pipe(Stream.take(3), Stream.runDrain)
        return result
      }).pipe(Effect.provide(layerFor(SucceedJob)), Effect.withTracer(tracer))

      const names = spans.map((span) => span.name)
      for (const expected of [
        // enqueue path
        'Qffect.enqueue',
        'QffectStorageMemory.enqueueBatch',
        // worker path
        'Qffect.claimDueJobs',
        'QffectStorageMemory.claimBatch',
        'Qffect.runClaimedJob',
        'qffect run telemetry.succeed',
        'Qffect.recordCompletion',
        'QffectStorageMemory.complete',
      ]) {
        assert.include(names, expected)
      }

      const enqueueSpan = spans.find((span) => span.name === 'Qffect.enqueue')
      assert.strictEqual(enqueueSpan?.attributes.get('qffect.job.id'), enqueued.jobId)
      assert.strictEqual(enqueueSpan?.attributes.get('qffect.job.name'), 'telemetry.succeed')
      assert.strictEqual(enqueueSpan?.attributes.get('qffect.enqueue.outcome'), 'enqueued')

      const runSpan = spans.find((span) => span.name === 'qffect run telemetry.succeed')
      assert.strictEqual(runSpan?.attributes.get('qffect.job.id'), enqueued.jobId)
      assert.strictEqual(runSpan?.attributes.get('qffect.job.name'), 'telemetry.succeed')
      assert.strictEqual(runSpan?.attributes.get('qffect.queue.name'), 'telemetry')
      assert.strictEqual(runSpan?.attributes.get('qffect.job.attempt'), 1)
      assert.strictEqual(runSpan?.attributes.get('qffect.job.priority'), 0)

      // No span leaks: everything opened during the run was also closed.
      for (const span of spans) {
        assert.strictEqual(span.status._tag, 'Ended')
      }
    }),
  )

  it.effect('collects retry and failure spans for failing jobs', () =>
    Effect.gen(function* () {
      const { spans, tracer } = makeRecordingTracer()

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(FailJob, { value: 'traced' })
        // attempt 1 fails and retries immediately (no delay); attempt 2 fails for good
        yield* qffect.processJobs({ concurrency: 1, handlers: [FailHandler] }).pipe(Stream.take(6), Stream.runDrain)
      }).pipe(Effect.provide(layerFor(FailJob)), Effect.withTracer(tracer))

      const names = spans.map((span) => span.name)
      assert.include(names, 'Qffect.recordFailure')
      assert.include(names, 'QffectStorageMemory.retry')
      assert.include(names, 'QffectStorageMemory.fail')

      // one run span per attempt
      const runSpans = spans.filter((span) => span.name === 'qffect run telemetry.fail')
      assert.lengthOf(runSpans, 2)
      assert.strictEqual(runSpans[0]?.attributes.get('qffect.job.attempt'), 1)
      assert.strictEqual(runSpans[1]?.attributes.get('qffect.job.attempt'), 2)
    }),
  )
})
