import { Array as Arr, DateTime, Effect, Layer, Result, Schema, Stream } from 'effect'
import {
  Qffect,
  QffectStorage,
  defineBatchHandler,
  defineHandler,
  defineJob,
  defineQueue,
  type ClaimedJobRecord,
  type EnqueueAllEntry,
  type QueueDefinition,
  type StoredJobRecord,
} from 'src'
import { QffectStorageMemory } from 'src/memory'

export const benchOptions = {
  time: 250,
  iterations: 5,
  warmupTime: 100,
  warmupIterations: 2,
} as const

export const fixedNow = DateTime.makeUnsafe('2026-06-14T00:00:00.000Z')
export const later = DateTime.addDuration(fixedNow, '2 minutes')
export const leaseExpiresAt = DateTime.addDuration(fixedNow, '5 minutes')

const payloadSeed = 'x'.repeat(16 * 1024)

export const payloadOfBytes = (bytes: number): string => {
  if (bytes <= payloadSeed.length) {
    return payloadSeed.slice(0, bytes)
  }
  return payloadSeed.repeat(Math.ceil(bytes / payloadSeed.length)).slice(0, bytes)
}

export const nonEmpty = <A>(values: readonly A[]): Arr.NonEmptyReadonlyArray<A> =>
  values as Arr.NonEmptyReadonlyArray<A>

export const runMemoryEffect = <A, E>(effect: Effect.Effect<A, E, QffectStorage>): Promise<A> =>
  Effect.runPromise(effect.pipe(Effect.provide(Layer.fresh(QffectStorageMemory))))

export const makeStoredRecord = (
  index: number,
  options: {
    readonly jobName?: string
    readonly queueName?: string
    readonly jobIdPrefix?: string
    readonly payloadBytes?: number
    readonly priority?: number
    readonly maxAttempts?: number
  } = {},
): StoredJobRecord => {
  const maxAttempts = options.maxAttempts ?? 1
  const jobIdPrefix = options.jobIdPrefix ?? 'bench-job'
  return {
    jobId: `${jobIdPrefix}-${index.toString().padStart(8, '0')}`,
    jobName: options.jobName ?? 'bench.storage.job',
    queueName: options.queueName ?? 'bench-storage',
    input: {
      value: index,
      payload: payloadOfBytes(options.payloadBytes ?? 64),
    },
    state: 'queued',
    attempt: 1,
    maxAttempts,
    retryPolicy: { attempts: maxAttempts },
    priority: options.priority ?? 0,
    enqueuedAt: fixedNow,
    runAt: fixedNow,
  }
}

export const makeStoredRecords = (
  count: number,
  options: Parameters<typeof makeStoredRecord>[1] = {},
): Arr.NonEmptyReadonlyArray<StoredJobRecord> =>
  nonEmpty(
    Array.from({ length: count }, (_, index) =>
      makeStoredRecord(index, {
        ...options,
        priority: options.priority ?? index % 8,
      }),
    ),
  )

export const claimRequest = (
  queue: QueueDefinition,
  maxCount: number,
  workerId = 'bench-worker',
  leaseToken = 'bench-lease',
) => ({
  queues: [{ name: queue.name, concurrency: queue.concurrency }],
  now: fixedNow,
  workerId,
  leaseToken,
  leaseExpiresAt,
  maxCount,
})

export const claimFor = (record: ClaimedJobRecord) => ({
  jobId: record.jobId,
  workerId: record.workerId,
  leaseToken: record.leaseToken,
})

export const StorageQueue = defineQueue({ name: 'bench-storage', concurrency: 256 })

const WorkerQueue = defineQueue({ name: 'bench-worker', concurrency: 1024 })
const WorkerInput = Schema.Struct({
  value: Schema.Number,
  payload: Schema.String,
})

const WorkerJob = defineJob({
  name: 'bench.worker.noop',
  queue: WorkerQueue,
  input: WorkerInput,
})

const SingleNoopHandler = defineHandler(WorkerJob, () => Effect.void)

export const runSingleWorkerScenario = (options: {
  readonly count: number
  readonly concurrency: number
  readonly payloadBytes: number
}): Promise<void> => runWorkerScenario({ ...options, batchSize: undefined })

export const runBatchWorkerScenario = (options: {
  readonly count: number
  readonly concurrency: number
  readonly payloadBytes: number
  readonly batchSize: number
}): Promise<void> => runWorkerScenario(options)

// Every job that settles successfully emits exactly three worker events —
// job.claimed, job.started, and job.completed — so a run over `count` no-op
// jobs produces exactly `count * eventsPerCompletedJob` events. Taking that
// many drains the stream at the moment the last job settles; a runtime change
// to the per-job event sequence must update this constant or the benches
// hang/stop early and fail their thresholds.
const eventsPerCompletedJob = 3

const runWorkerScenario = (options: {
  readonly count: number
  readonly concurrency: number
  readonly payloadBytes: number
  readonly batchSize: number | undefined
}): Promise<void> => {
  const layer = Qffect.layer({ jobs: [WorkerJob], queues: [WorkerQueue] }).pipe(Layer.provide(QffectStorageMemory))
  const payload = payloadOfBytes(options.payloadBytes)
  const entries = nonEmpty(
    Array.from(
      { length: options.count },
      (_, index): EnqueueAllEntry<typeof WorkerInput.Type> => ({
        input: { value: index, payload },
      }),
    ),
  )
  const handler =
    options.batchSize === undefined
      ? SingleNoopHandler
      : defineBatchHandler(WorkerJob, { maxSize: options.batchSize }, ({ items }) =>
          Effect.succeed(items.map((item) => ({ jobId: item.ctx.jobId, result: Result.void }))),
        )

  return Effect.runPromise(
    Effect.gen(function* () {
      const qffect = yield* Qffect
      yield* qffect.enqueueAll(WorkerJob, entries)
      yield* qffect
        .processJobs({ concurrency: options.concurrency, handlers: [handler] })
        .pipe(Stream.take(options.count * eventsPerCompletedJob), Stream.runDrain)
    }).pipe(Effect.provide(layer)),
  )
}
