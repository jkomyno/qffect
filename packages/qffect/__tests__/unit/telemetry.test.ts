import { assert, describe, it } from '@effect/vitest'
import { Effect, Layer, Metric, Schema, Stream, Tracer } from 'effect'
import {
  Qffect,
  QffectClaimDuration,
  QffectClaimedJobsTotal,
  QffectCompletedJobsTotal,
  QffectEnqueueResultsTotal,
  QffectEnqueuedJobsTotal,
  QffectFailedJobsTotal,
  QffectPrunedJobsTotal,
  QffectQueueLatency,
  QffectRetryingJobsTotal,
  QffectRunDuration,
  QffectRunningJobsGauge,
  QffectTerminalRetentionPolicy,
  defineHandler,
  defineJob,
  defineQueue,
} from 'src'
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

const successfulJobAttributes = {
  'qffect.job.name': 'telemetry.succeed',
  'qffect.queue.name': 'telemetry',
}

const failingJobAttributes = {
  'qffect.job.name': 'telemetry.fail',
  'qffect.queue.name': 'telemetry',
}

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

  it.effect('records enqueue, claim, queue-latency, run-duration, and completion metrics', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect

      yield* qffect.enqueue(SucceedJob, { value: 'metrics' })
      yield* qffect.processJobs({ concurrency: 1, handlers: [SucceedHandler] }).pipe(Stream.take(3), Stream.runDrain)

      const enqueueResults = yield* Metric.value(
        Metric.withAttributes(QffectEnqueueResultsTotal, {
          ...successfulJobAttributes,
          'qffect.enqueue.outcome': 'enqueued',
        }),
      )
      const enqueued = yield* Metric.value(Metric.withAttributes(QffectEnqueuedJobsTotal, successfulJobAttributes))
      const claimed = yield* Metric.value(Metric.withAttributes(QffectClaimedJobsTotal, successfulJobAttributes))
      const completed = yield* Metric.value(Metric.withAttributes(QffectCompletedJobsTotal, successfulJobAttributes))
      const running = yield* Metric.value(Metric.withAttributes(QffectRunningJobsGauge, successfulJobAttributes))
      const queueLatency = yield* Metric.value(Metric.withAttributes(QffectQueueLatency, successfulJobAttributes))
      const runDuration = yield* Metric.value(
        Metric.withAttributes(QffectRunDuration, {
          ...successfulJobAttributes,
          'qffect.execution.shape': 'single',
        }),
      )
      const claimDuration = yield* Metric.value(QffectClaimDuration)

      assert.strictEqual(enqueueResults.count, 1)
      assert.strictEqual(enqueued.count, 1)
      assert.strictEqual(claimed.count, 1)
      assert.strictEqual(completed.count, 1)
      assert.strictEqual(running.value, 0)
      assert.strictEqual(queueLatency.count, 1)
      assert.strictEqual(runDuration.count, 1)
      assert.isAtLeast(claimDuration.count, 1)
    }).pipe(Effect.provide(layerFor(SucceedJob)), Effect.provideService(Metric.MetricRegistry, new Map())),
  )

  it.effect('records retry and terminal-failure metrics per attempt', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect

      yield* qffect.enqueue(FailJob, { value: 'metrics' })
      yield* qffect.processJobs({ concurrency: 1, handlers: [FailHandler] }).pipe(Stream.take(6), Stream.runDrain)

      const claimed = yield* Metric.value(Metric.withAttributes(QffectClaimedJobsTotal, failingJobAttributes))
      const retrying = yield* Metric.value(Metric.withAttributes(QffectRetryingJobsTotal, failingJobAttributes))
      const failed = yield* Metric.value(
        Metric.withAttributes(QffectFailedJobsTotal, {
          ...failingJobAttributes,
          'qffect.failure.kind': 'expected',
        }),
      )
      const running = yield* Metric.value(Metric.withAttributes(QffectRunningJobsGauge, failingJobAttributes))
      const runDuration = yield* Metric.value(
        Metric.withAttributes(QffectRunDuration, {
          ...failingJobAttributes,
          'qffect.execution.shape': 'single',
        }),
      )

      assert.strictEqual(claimed.count, 2)
      assert.strictEqual(retrying.count, 1)
      assert.strictEqual(failed.count, 1)
      assert.strictEqual(running.value, 0)
      assert.strictEqual(runDuration.count, 2)
    }).pipe(Effect.provide(layerFor(FailJob)), Effect.provideService(Metric.MetricRegistry, new Map())),
  )

  it.effect('records terminal-prune metrics', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect

      yield* qffect.enqueue(SucceedJob, { value: 'metrics' })
      yield* qffect.processJobs({ concurrency: 1, handlers: [SucceedHandler] }).pipe(Stream.take(3), Stream.runDrain)
      yield* qffect.pruneTerminalRecords.pipe(
        Effect.provideService(QffectTerminalRetentionPolicy, {
          completed: { maxAge: 'unbounded', maxCount: 0 },
          failed: { maxAge: 'unbounded', maxCount: 'unbounded' },
          pruneBatchLimit: 100,
        }),
      )

      const pruned = yield* Metric.value(
        Metric.withAttributes(QffectPrunedJobsTotal, { 'qffect.job.state': 'completed' }),
      )

      assert.strictEqual(pruned.count, 1)
    }).pipe(Effect.provide(layerFor(SucceedJob)), Effect.provideService(Metric.MetricRegistry, new Map())),
  )
})
