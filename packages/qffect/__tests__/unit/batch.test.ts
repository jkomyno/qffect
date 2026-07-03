import { assert, describe, it } from '@effect/vitest'
import { assertDefined, assertTrue } from '@effect/vitest/utils'
import { Context, DateTime, Deferred, Duration, Effect, Fiber, Layer, Option, Result, Schema, Stream } from 'effect'
import { TestClock } from 'effect/testing'
import {
  InvalidDefinitionError,
  PermanentFailureTypeId,
  Qffect,
  QffectStorage,
  defineBatchHandler,
  defineHandler,
  defineJob,
  defineQueue,
  makeQueueSnapshot,
} from 'src'
import type { BatchJobResult, ClaimedJobRecord, ReleaseStorageRequest, StoredJobRecord, WorkerEvent } from 'src'
import { QffectStorageMemory } from 'src/memory'

const BatchQueue = defineQueue({
  name: 'batch',
  concurrency: 10,
})

const Input = Schema.Struct({
  value: Schema.String,
})

class BatchItemFailed extends Schema.TaggedErrorClass<BatchItemFailed>()('BatchItemFailed', {
  reason: Schema.String,
}) {}

class BatchItemRejected extends Schema.TaggedErrorClass<BatchItemRejected>()('BatchItemRejected', {
  reason: Schema.String,
}) {
  readonly [PermanentFailureTypeId] = true
}

// provideMerge keeps the storage in the layer output, so tests can seed
// records through the same memoized adapter instance the runtime uses.
const layerFor = (...jobs: Parameters<typeof Qffect.layer>[0]['jobs']) =>
  Qffect.layer({
    jobs,
    queues: [BatchQueue],
  }).pipe(Layer.provideMerge(QffectStorageMemory))

const completeAll = (items: ReadonlyArray<{ readonly ctx: { readonly jobId: string } }>) =>
  items.map((item) => ({ jobId: item.ctx.jobId, result: Result.void }))

const eventsOfType = <Type extends WorkerEvent['type']>(events: readonly WorkerEvent[], type: Type) =>
  events.filter((event): event is Extract<WorkerEvent, { type: Type }> => event.type === type)

describe('Qffect batch handlers', () => {
  it.effect('hands a whole claim group to one handler call and completes every record', () =>
    Effect.gen(function* () {
      const calls: string[][] = []
      const EmbedJob = defineJob({ name: 'batch.embed', queue: BatchQueue, input: Input })
      const EmbedHandler = defineBatchHandler(EmbedJob, { maxSize: 8 }, ({ items }) =>
        Effect.sync(() => {
          calls.push(items.map((item) => item.input.value))
          return completeAll(items)
        }),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        // Same-instant enqueues tie on everything but the random job id tail;
        // stepping the clock pins the claim order to the enqueue order.
        const enqueued = yield* Effect.forEach(['a', 'b', 'c'], (value) =>
          qffect.enqueue(EmbedJob, { value }).pipe(Effect.tap(() => TestClock.adjust(Duration.millis(1)))),
        )

        const events = yield* qffect
          .processJobs({ concurrency: 3, handlers: [EmbedHandler] })
          .pipe(Stream.take(9), Stream.runCollect)

        // One handler call saw every decoded input, in claim (FIFO) order.
        assert.deepStrictEqual(calls, [['a', 'b', 'c']])

        // The lifecycle stays per record: each job claimed, started, completed.
        const completed = eventsOfType(events, 'job.completed')
        assert.lengthOf(eventsOfType(events, 'job.claimed'), 3)
        assert.lengthOf(eventsOfType(events, 'job.started'), 3)
        assert.deepStrictEqual(
          completed.map((event) => event.jobId).toSorted(),
          enqueued.map((result) => result.jobId).toSorted(),
        )
        assert.deepStrictEqual(
          completed.map((event) => event.attempt),
          [1, 1, 1],
        )
      }).pipe(Effect.provide(layerFor(EmbedJob)))
    }),
  )

  it.effect('gives every item in one batch call its own execution id', () =>
    Effect.gen(function* () {
      const executionIds: string[] = []
      const ExecutionJob = defineJob({ name: 'batch.execution-id', queue: BatchQueue, input: Input })
      const ExecutionHandler = defineBatchHandler(ExecutionJob, { maxSize: 2 }, ({ items }) =>
        Effect.sync(() => {
          executionIds.push(...items.map((item) => item.ctx.executionId))
          return completeAll(items)
        }),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(ExecutionJob, { value: 'a' })
        yield* qffect.enqueue(ExecutionJob, { value: 'b' })

        yield* qffect
          .processJobs({ concurrency: 2, handlers: [ExecutionHandler] })
          .pipe(Stream.take(6), Stream.runDrain)

        assert.lengthOf(executionIds, 2)
        const first = executionIds[0]
        const second = executionIds[1]
        assertDefined(first)
        assertDefined(second)
        assert.notStrictEqual(first, second)
        assert.isNotEmpty(first)
        assert.isNotEmpty(second)
      }).pipe(Effect.provide(layerFor(ExecutionJob)))
    }),
  )

  it.effect('chunks one poll into handler calls of at most maxSize records', () =>
    Effect.gen(function* () {
      const callSizes: number[] = []
      const ChunkJob = defineJob({ name: 'batch.chunk', queue: BatchQueue, input: Input })
      const ChunkHandler = defineBatchHandler(ChunkJob, { maxSize: 2 }, ({ items }) =>
        Effect.sync(() => {
          callSizes.push(items.length)
          return completeAll(items)
        }),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* Effect.forEach(['a', 'b', 'c', 'd', 'e'], (value) => qffect.enqueue(ChunkJob, { value }))

        const events = yield* qffect
          .processJobs({ concurrency: 5, handlers: [ChunkHandler] })
          .pipe(Stream.take(15), Stream.runCollect)

        // 5 claims chunk into 2 + 2 + 1; the final group runs without waiting
        // for more records (size-triggered, never time-triggered).
        assert.deepStrictEqual(callSizes.toSorted(), [1, 2, 2])
        assert.lengthOf(eventsOfType(events, 'job.completed'), 5)
      }).pipe(Effect.provide(layerFor(ChunkJob)))
    }),
  )

  it.effect('claims at most the worker concurrency per poll, counted in records', () =>
    Effect.gen(function* () {
      const callSizes: number[] = []
      const CapJob = defineJob({ name: 'batch.cap', queue: BatchQueue, input: Input })
      const CapHandler = defineBatchHandler(CapJob, { maxSize: 10 }, ({ items }) =>
        Effect.sync(() => {
          callSizes.push(items.length)
          return completeAll(items)
        }),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* Effect.forEach(['a', 'b', 'c'], (value) => qffect.enqueue(CapJob, { value }))

        // maxSize 10 does not bypass the worker's local capacity of 2: the
        // first poll claims 2 records, the next poll picks up the third.
        yield* qffect.processJobs({ concurrency: 2, handlers: [CapHandler] }).pipe(Stream.take(9), Stream.runDrain)

        assert.deepStrictEqual(callSizes, [2, 1])
      }).pipe(Effect.provide(layerFor(CapJob)))
    }),
  )

  it.effect('settles partial batch results independently per record', () =>
    Effect.gen(function* () {
      const PartialJob = defineJob({
        name: 'batch.partial',
        queue: BatchQueue,
        input: Input,
        retry: { attempts: 2 },
      })
      const PartialHandler = defineBatchHandler(PartialJob, { maxSize: 3 }, ({ items }) =>
        Effect.sync(() =>
          items.map((item): BatchJobResult<BatchItemFailed | BatchItemRejected> => {
            switch (item.input.value) {
              case 'retry-me':
                return { jobId: item.ctx.jobId, result: Result.fail(new BatchItemFailed({ reason: 'transient' })) }
              case 'reject-me':
                return { jobId: item.ctx.jobId, result: Result.fail(new BatchItemRejected({ reason: 'permanent' })) }
              default:
                return { jobId: item.ctx.jobId, result: Result.void }
            }
          }),
        ),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const ok = yield* qffect.enqueue(PartialJob, { value: 'ok' })
        const retry = yield* qffect.enqueue(PartialJob, { value: 'retry-me' })
        const reject = yield* qffect.enqueue(PartialJob, { value: 'reject-me' })

        const events = yield* qffect
          .processJobs({ concurrency: 3, handlers: [PartialHandler] })
          .pipe(Stream.take(9), Stream.runCollect)

        // One call, three independent settlements: completed, retrying (the
        // retry budget grants a second attempt), and terminally failed (the
        // permanent marker spends the budget early).
        const completed = eventsOfType(events, 'job.completed')
        assert.deepStrictEqual(
          completed.map((event) => event.jobId),
          [ok.jobId],
        )

        const retrying = eventsOfType(events, 'job.retrying')
        assert.deepStrictEqual(
          retrying.map((event) => event.jobId),
          [retry.jobId],
        )

        const failed = eventsOfType(events, 'job.failed')
        assert.deepStrictEqual(
          failed.map((event) => event.jobId),
          [reject.jobId],
        )
        assertTrue(failed[0]?.failure.kind === 'expected')
        assert.include(failed[0].failure.message, 'BatchItemRejected')
      }).pipe(Effect.provide(layerFor(PartialJob)))
    }),
  )

  it.effect('applies a handler-level expected failure to every record in the call', () =>
    Effect.gen(function* () {
      const FailJob = defineJob({
        name: 'batch.fail-all',
        queue: BatchQueue,
        input: Input,
        retry: { attempts: 2 },
      })
      const FailHandler = defineBatchHandler(FailJob, { maxSize: 2 }, () =>
        Effect.fail(new BatchItemFailed({ reason: 'whole call failed' })),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(FailJob, { value: 'a' })
        yield* qffect.enqueue(FailJob, { value: 'b' })

        const events = yield* qffect
          .processJobs({ concurrency: 2, handlers: [FailHandler] })
          .pipe(Stream.take(6), Stream.runCollect)

        // The one expected failure reaches both records, and each consumes
        // its own attempt: with one attempt left, both retry.
        const retrying = eventsOfType(events, 'job.retrying')
        assert.lengthOf(retrying, 2)
        assert.deepStrictEqual(
          retrying.map((event) => event.attempt),
          [1, 1],
        )
      }).pipe(Effect.provide(layerFor(FailJob)))
    }),
  )

  it.effect('keeps the worker stream alive when a batch handler interrupts only its own unit', () =>
    Effect.gen(function* () {
      let calls = 0
      const InterruptJob = defineJob({ name: 'batch.self-interrupt', queue: BatchQueue, input: Input })
      const InterruptHandler = defineBatchHandler(InterruptJob, { maxSize: 2 }, ({ items }) =>
        Effect.gen(function* () {
          calls += 1
          if (calls === 1) {
            return yield* Effect.interrupt
          }
          return completeAll(items)
        }),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const enqueued = yield* qffect.enqueue(InterruptJob, { value: 'batch' })

        const events = yield* qffect
          .processJobs({ concurrency: 1, handlers: [InterruptHandler] })
          .pipe(Stream.take(5), Stream.runCollect)

        assert.deepStrictEqual(
          events.map((event) => event.type),
          ['job.claimed', 'job.started', 'job.claimed', 'job.started', 'job.completed'],
        )
        assert.strictEqual(calls, 2)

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
      }).pipe(Effect.provide(layerFor(InterruptJob)))
    }),
  )

  it.effect('fails every record terminally when the batch handler defects', () =>
    Effect.gen(function* () {
      const DefectJob = defineJob({
        name: 'batch.defect',
        queue: BatchQueue,
        input: Input,
        retry: { attempts: 3 },
      })
      const DefectHandler = defineBatchHandler(DefectJob, { maxSize: 2 }, () => Effect.die(new Error('bug')))

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(DefectJob, { value: 'a' })
        yield* qffect.enqueue(DefectJob, { value: 'b' })

        const events = yield* qffect
          .processJobs({ concurrency: 2, handlers: [DefectHandler] })
          .pipe(Stream.take(6), Stream.runCollect)

        // Effect doctrine, batch-shaped: a defect is a bug, so despite the
        // retry budget every record settles terminally on its first attempt.
        const failed = eventsOfType(events, 'job.failed')
        assert.lengthOf(failed, 2)
        for (const event of failed) {
          assert.strictEqual(event.failure.kind, 'defect')
          assert.strictEqual(event.attempt, 1)
        }
      }).pipe(Effect.provide(layerFor(DefectJob)))
    }),
  )

  it.effect('treats malformed batch results as a defect for every decoded record', () =>
    Effect.gen(function* () {
      const cases: ReadonlyArray<{
        readonly name: string
        readonly respond: (results: BatchJobResult<never>[]) => BatchJobResult<never>[]
      }> = [
        // A missing result: the handler dropped an item.
        { name: 'missing', respond: (results) => results.slice(0, 1) },
        // A duplicate job id: two entries claim the same record.
        { name: 'duplicate', respond: (results) => [...results.slice(0, 1), ...results.slice(0, 1)] },
        // An unknown job id: the handler invented a record.
        {
          name: 'unknown',
          respond: (results) => [{ jobId: 'not-in-this-batch', result: Result.void }, ...results.slice(1)],
        },
        // A non-Result entry: the value cannot be interpreted at all.
        {
          name: 'non-result',
          respond: (results) =>
            results.map((entry) => ({ jobId: entry.jobId, result: { ok: true } as never as Result.Result<void> })),
        },
      ]

      yield* Effect.forEach(cases, ({ name, respond }) =>
        Effect.gen(function* () {
          const MalformedJob = defineJob({
            name: `batch.malformed-${name}`,
            queue: BatchQueue,
            input: Input,
            retry: { attempts: 3 },
          })
          const MalformedHandler = defineBatchHandler(MalformedJob, { maxSize: 2 }, ({ items }) =>
            Effect.sync(() => respond(completeAll(items))),
          )

          yield* Effect.gen(function* () {
            const qffect = yield* Qffect
            yield* qffect.enqueue(MalformedJob, { value: 'a' })
            yield* qffect.enqueue(MalformedJob, { value: 'b' })

            const events = yield* qffect
              .processJobs({ concurrency: 2, handlers: [MalformedHandler] })
              .pipe(Stream.take(6), Stream.runCollect)

            // The handler accepted the batch and returned something qffect
            // cannot interpret safely — a bug, so every decoded record fails
            // terminally despite the retry budget.
            const failed = eventsOfType(events, 'job.failed')
            assert.lengthOf(failed, 2, `case ${name}`)
            for (const event of failed) {
              assert.strictEqual(event.failure.kind, 'defect', `case ${name}`)
              assert.strictEqual(event.attempt, 1, `case ${name}`)
              assert.include(event.failure.message, 'malformed results', `case ${name}`)
            }
          }).pipe(Effect.provide(layerFor(MalformedJob)))
        }),
      )
    }),
  )

  it.effect('settles decode failures through the failure path without poisoning the rest of the batch', () =>
    Effect.gen(function* () {
      const received: string[][] = []
      const DecodeJob = defineJob({ name: 'batch.decode', queue: BatchQueue, input: Input })
      const DecodeHandler = defineBatchHandler(DecodeJob, { maxSize: 2 }, ({ items }) =>
        Effect.sync(() => {
          received.push(items.map((item) => item.input.value))
          return completeAll(items)
        }),
      )

      yield* Effect.gen(function* () {
        const storage = yield* QffectStorage
        const qffect = yield* Qffect

        // A persisted record whose encoded input no longer decodes — e.g. a
        // schema that evolved since it was enqueued — seeded behind the
        // codec's back.
        const now = yield* DateTime.now
        const undecodable: StoredJobRecord = {
          jobId: 'batch-undecodable',
          jobName: DecodeJob.name,
          queueName: BatchQueue.name,
          input: { value: 42 },
          state: 'queued',
          attempt: 1,
          maxAttempts: 1,
          retryPolicy: { attempts: 1 },
          priority: 0,
          enqueuedAt: now,
          runAt: now,
        }
        yield* storage.enqueueBatch({ records: [undecodable] })
        const good = yield* qffect.enqueue(DecodeJob, { value: 'good' })

        const events = yield* qffect
          .processJobs({ concurrency: 2, handlers: [DecodeHandler] })
          .pipe(Stream.take(6), Stream.runCollect)

        // The handler saw only the decodable record.
        assert.deepStrictEqual(received, [['good']])

        // Both records emitted claimed and started; the undecodable one
        // settled through the expected-failure path, the good one completed.
        assert.lengthOf(eventsOfType(events, 'job.claimed'), 2)
        assert.lengthOf(eventsOfType(events, 'job.started'), 2)
        const failed = eventsOfType(events, 'job.failed')
        assert.deepStrictEqual(
          failed.map((event) => event.jobId),
          ['batch-undecodable'],
        )
        assertTrue(failed[0]?.failure.kind === 'expected')
        const completed = eventsOfType(events, 'job.completed')
        assert.deepStrictEqual(
          completed.map((event) => event.jobId),
          [good.jobId],
        )
      }).pipe(Effect.provide(layerFor(DecodeJob)))
    }),
  )

  it.effect('releases every still-owned claim when the batch is interrupted mid-run', () =>
    Effect.gen(function* () {
      const started = yield* Deferred.make<void>()
      const firstReleaseEntered = yield* Deferred.make<void>()
      const releasesMayFinish = yield* Deferred.make<void>()
      const interruptReturned = yield* Deferred.make<void>()
      let runs = 0
      const SlowJob = defineJob({ name: 'batch.slow', queue: BatchQueue, input: Input })
      const SlowHandler = defineBatchHandler(SlowJob, { maxSize: 2 }, ({ items }) =>
        Effect.gen(function* () {
          runs += 1
          if (runs === 1) {
            yield* Deferred.succeed(started, void 0)
            yield* Effect.never
          }
          return completeAll(items)
        }),
      )

      const TrackedStorage = Layer.effect(
        QffectStorage,
        Effect.gen(function* () {
          const memory = yield* QffectStorage
          return QffectStorage.of({
            ...memory,
            release: (request) =>
              Effect.gen(function* () {
                yield* Deferred.succeed(firstReleaseEntered, void 0)
                yield* Deferred.await(releasesMayFinish)
                return yield* memory.release(request)
              }),
          })
        }).pipe(Effect.provide(QffectStorageMemory)),
      )
      const layer = Qffect.layer({ jobs: [SlowJob], queues: [BatchQueue] }).pipe(Layer.provideMerge(TrackedStorage))

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const first = yield* qffect.enqueue(SlowJob, { value: 'a' })
        const second = yield* qffect.enqueue(SlowJob, { value: 'b' })

        const worker = yield* Effect.forkChild(qffect.runWorker({ concurrency: 2, handlers: [SlowHandler] }))
        yield* Deferred.await(started)
        const interrupt = yield* Fiber.interrupt(worker).pipe(
          Effect.tap(() => Deferred.succeed(interruptReturned, void 0)),
          Effect.forkChild,
        )
        yield* Deferred.await(firstReleaseEntered)
        const returnedBeforeReleaseFinished = yield* Deferred.poll(interruptReturned)
        assertTrue(Option.isNone(returnedBeforeReleaseFinished))
        yield* Deferred.succeed(releasesMayFinish, void 0)
        yield* Fiber.join(interrupt)

        // Both interrupted claims are immediately claimable without consuming
        // an attempt.
        const storage = yield* QffectStorage
        const now = yield* DateTime.now
        const reclaimed = yield* storage.claimBatch({
          queues: [{ name: BatchQueue.name, concurrency: BatchQueue.concurrency }],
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

  it.effect('aborts the whole batch when any heartbeat reports a stale claim', () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe('2026-06-12T00:00:00.000Z')
      const StaleJob = defineJob({ name: 'batch.stale', queue: BatchQueue, input: Input })
      const recordFor = (jobId: string): ClaimedJobRecord => ({
        jobId,
        jobName: StaleJob.name,
        queueName: BatchQueue.name,
        input: { value: jobId },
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
      })
      const records = [recordFor('stale-1'), recordFor('stale-2')]

      let claimed = false
      const releases: ReleaseStorageRequest[] = []
      const staleStorage = QffectStorage.of({
        enqueueBatch: Effect.fn('StaleBatchStorage.enqueueBatch')(() =>
          Effect.succeed([{ jobId: 'stale-1', outcome: 'enqueued' }] as const),
        ),
        claimBatch: Effect.fn('StaleBatchStorage.claimBatch')(() =>
          Effect.sync(() => {
            if (claimed) {
              return []
            }
            claimed = true
            return records
          }),
        ),
        heartbeat: Effect.fn('StaleBatchStorage.heartbeat')(() => Effect.succeed('stale' as const)),
        updateProgress: Effect.fn('StaleBatchStorage.updateProgress')(() => Effect.succeed('stale' as const)),
        complete: Effect.fn('StaleBatchStorage.complete')(() => Effect.die('a lost batch must not complete')),
        retry: Effect.fn('StaleBatchStorage.retry')(() => Effect.die('a lost batch must not retry')),
        fail: Effect.fn('StaleBatchStorage.fail')(() => Effect.die('a lost batch must not fail records')),
        release: Effect.fn('StaleBatchStorage.release')((request) =>
          Effect.sync(() => {
            releases.push(request)
            return 'applied' as const
          }),
        ),
        pruneTerminalRecords: Effect.fn('StaleBatchStorage.pruneTerminalRecords')(() =>
          Effect.succeed({ deletedCompleted: 0, deletedFailed: 0 }),
        ),
        inspectQueues: Effect.fn('StaleBatchStorage.inspectQueues')((request) =>
          Effect.succeed(makeQueueSnapshot(request.now, [])),
        ),
        setQueuePaused: Effect.fn('StaleBatchStorage.setQueuePaused')(() => Effect.void),
      })

      const StaleHandler = defineBatchHandler(StaleJob, { maxSize: 2 }, () => Effect.never)
      const layer = Qffect.layer({ jobs: [StaleJob], queues: [BatchQueue] }).pipe(
        Layer.provide(Layer.succeed(QffectStorage, staleStorage)),
      )

      const events = yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const consumer = yield* Effect.forkChild(
          qffect
            .processJobs({ concurrency: 2, workerId: 'worker-a', handlers: [StaleHandler] })
            .pipe(Stream.take(6), Stream.runCollect),
        )
        // Let the first heartbeat fire; it reports `stale` and the runtime
        // interrupts the handler instead of waiting for it.
        yield* TestClock.adjust(Duration.seconds(10))
        return yield* Fiber.join(consumer)
      }).pipe(Effect.provide(layer))

      // Partial loss is whole loss: every record in the call surfaces as
      // lost, and every claim was released (the writes are token-conditional,
      // so releasing a genuinely stale record is a safe no-op).
      const lost = eventsOfType(events, 'job.lost')
      assert.deepStrictEqual(lost.map((event) => event.jobId).toSorted(), ['stale-1', 'stale-2'])
      for (const event of lost) {
        assert.strictEqual(event.reason, 'stale-claim')
      }
      assert.deepStrictEqual(releases.map((request) => request.jobId).toSorted(), ['stale-1', 'stale-2'])
    }),
  )

  it.effect('surfaces batch handler requirements through the worker stream', () =>
    Effect.gen(function* () {
      class UnitEmbedder extends Context.Service<
        UnitEmbedder,
        { readonly embed: (chunks: readonly string[]) => Effect.Effect<void> }
      >()('UnitEmbedder') {}

      const embedded: string[][] = []
      const RequireJob = defineJob({ name: 'batch.require', queue: BatchQueue, input: Input })
      const RequireHandler = defineBatchHandler(RequireJob, { maxSize: 2 }, ({ items }) =>
        Effect.gen(function* () {
          const embedder = yield* UnitEmbedder
          yield* embedder.embed(items.map((item) => item.input.value))
          return completeAll(items)
        }),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        // Stepped so the claim order is the enqueue order, not the random
        // job id tail of same-instant enqueues.
        yield* qffect.enqueue(RequireJob, { value: 'chunk-1' })
        yield* TestClock.adjust(Duration.millis(1))
        yield* qffect.enqueue(RequireJob, { value: 'chunk-2' })

        // The handler's requirement surfaces on the stream's `R`; providing
        // the service around the consuming effect satisfies it — one provider
        // call for the whole batch, which is the point of batching.
        const events = yield* qffect.processJobs({ concurrency: 2, handlers: [RequireHandler] }).pipe(
          Stream.take(6),
          Stream.runCollect,
          Effect.provideService(UnitEmbedder, {
            embed: (chunks) => Effect.sync(() => void embedded.push([...chunks])),
          }),
        )

        assert.deepStrictEqual(embedded, [['chunk-1', 'chunk-2']])
        assert.lengthOf(eventsOfType(events, 'job.completed'), 2)
      }).pipe(Effect.provide(layerFor(RequireJob)))
    }),
  )

  it.effect('runs batch and individual handlers side by side within one poll', () =>
    Effect.gen(function* () {
      const batchCalls: string[][] = []
      const singleRuns: string[] = []
      const GroupedJob = defineJob({ name: 'batch.grouped', queue: BatchQueue, input: Input })
      const SoloJob = defineJob({ name: 'batch.solo', queue: BatchQueue, input: Input })
      const GroupedHandler = defineBatchHandler(GroupedJob, { maxSize: 4 }, ({ items }) =>
        Effect.sync(() => {
          batchCalls.push(items.map((item) => item.input.value))
          return completeAll(items)
        }),
      )
      const SoloHandler = defineHandler(SoloJob, ({ input }) =>
        Effect.sync(() => {
          singleRuns.push(input.value)
        }),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        // Stepped so the claim order is the enqueue order, not the random
        // job id tail of same-instant enqueues.
        yield* qffect.enqueue(GroupedJob, { value: 'g1' })
        yield* TestClock.adjust(Duration.millis(1))
        yield* qffect.enqueue(SoloJob, { value: 's1' })
        yield* TestClock.adjust(Duration.millis(1))
        yield* qffect.enqueue(GroupedJob, { value: 'g2' })

        const events = yield* qffect
          .processJobs({ concurrency: 3, handlers: [GroupedHandler, SoloHandler] })
          .pipe(Stream.take(9), Stream.runCollect)

        // Grouping is per job name: the batch handler received its two
        // records as one call even though an individual job interleaved the
        // claim order.
        assert.deepStrictEqual(batchCalls, [['g1', 'g2']])
        assert.deepStrictEqual(singleRuns, ['s1'])
        assert.lengthOf(eventsOfType(events, 'job.completed'), 3)
      }).pipe(Effect.provide(layerFor(GroupedJob, SoloJob)))
    }),
  )

  it.effect('refuses to start a worker whose batch handler has an invalid maxSize', () =>
    Effect.gen(function* () {
      const SizedJob = defineJob({ name: 'batch.sized', queue: BatchQueue, input: Input })

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* Effect.forEach([0, -1, 1.5, Number.NaN], (maxSize) =>
          Effect.gen(function* () {
            const handler = defineBatchHandler(SizedJob, { maxSize }, ({ items }) => Effect.succeed(completeAll(items)))
            const error = yield* qffect
              .processJobs({ concurrency: 1, handlers: [handler] })
              .pipe(Stream.take(1), Stream.runCollect, Effect.flip)

            assert.instanceOf(error, InvalidDefinitionError)
            assert.strictEqual(error.subject, 'handler for job batch.sized')
            assert.strictEqual(error.reason, `batch.maxSize must be a positive integer, got ${maxSize}`)
          }),
        )
      }).pipe(Effect.provide(layerFor(SizedJob)))
    }),
  )

  it.effect('refuses to start a worker that registers both handler shapes for one job', () =>
    Effect.gen(function* () {
      const TwinJob = defineJob({ name: 'batch.twin', queue: BatchQueue, input: Input })
      const IndividualTwin = defineHandler(TwinJob, () => Effect.void)
      const BatchTwin = defineBatchHandler(TwinJob, { maxSize: 2 }, ({ items }) => Effect.succeed(completeAll(items)))

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const error = yield* qffect
          .processJobs({ concurrency: 1, handlers: [IndividualTwin, BatchTwin] })
          .pipe(Stream.take(1), Stream.runCollect, Effect.flip)

        assert.instanceOf(error, InvalidDefinitionError)
        assert.strictEqual(error.subject, 'handler for job batch.twin')
        assert.strictEqual(error.reason, 'duplicate handler for the job')
      }).pipe(Effect.provide(layerFor(TwinJob)))
    }),
  )
})

describe('QffectStorageMemory.claimBatch', () => {
  const now = DateTime.makeUnsafe('2026-06-12T00:00:00.000Z')

  const makeRecord = (jobId: string, queueName: string): StoredJobRecord => ({
    jobId,
    jobName: 'batch.storage',
    queueName,
    input: { value: jobId },
    state: 'queued',
    attempt: 1,
    maxAttempts: 1,
    retryPolicy: { attempts: 1 },
    priority: 0,
    enqueuedAt: now,
    runAt: now,
  })

  it.effect('claims up to maxCount records in insertion order under one lease token', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      for (const jobId of ['a', 'b', 'c', 'd']) {
        yield* storage.enqueueBatch({ records: [makeRecord(jobId, 'batch')] })
      }

      const claimed = yield* storage.claimBatch({
        queues: [{ name: 'batch', concurrency: 10 }],
        now,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
        maxCount: 3,
      })

      assert.deepStrictEqual(
        claimed.map((record) => record.jobId),
        ['a', 'b', 'c'],
      )
      for (const record of claimed) {
        assert.strictEqual(record.state, 'running')
        assert.strictEqual(record.workerId, 'worker-a')
        assert.strictEqual(record.leaseToken, 'lease-a')
        assert.strictEqual(record.attempt, 1)
      }

      // The remaining record is still claimable by another batch.
      const rest = yield* storage.claimBatch({
        queues: [{ name: 'batch', concurrency: 10 }],
        now,
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
        maxCount: 3,
      })
      assert.deepStrictEqual(
        rest.map((record) => record.jobId),
        ['d'],
      )
    }).pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect("never exceeds a queue's remaining capacity, counting active leases", () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      for (const jobId of ['a', 'b', 'c']) {
        yield* storage.enqueueBatch({ records: [makeRecord(jobId, 'capped')] })
      }

      const [first] = yield* storage.claimBatch({
        queues: [{ name: 'capped', concurrency: 2 }],
        now,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
        maxCount: 1,
      })
      assert.strictEqual(first?.jobId, 'a')

      // One active lease leaves one free slot; maxCount 5 cannot exceed it.
      const second = yield* storage.claimBatch({
        queues: [{ name: 'capped', concurrency: 2 }],
        now,
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
        maxCount: 5,
      })
      assert.deepStrictEqual(
        second.map((record) => record.jobId),
        ['b'],
      )

      // At capacity, a further batch claims nothing.
      const third = yield* storage.claimBatch({
        queues: [{ name: 'capped', concurrency: 2 }],
        now,
        workerId: 'worker-c',
        leaseToken: 'lease-c',
        leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
        maxCount: 5,
      })
      assert.deepStrictEqual(third, [])
    }).pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('fills one batch across queues, each bounded by its own capacity', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueueBatch({ records: [makeRecord('a1', 'queue-a')] })
      yield* storage.enqueueBatch({ records: [makeRecord('a2', 'queue-a')] })
      yield* storage.enqueueBatch({ records: [makeRecord('b1', 'queue-b')] })

      const claimed = yield* storage.claimBatch({
        queues: [
          { name: 'queue-a', concurrency: 1 },
          { name: 'queue-b', concurrency: 1 },
        ],
        now,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
        maxCount: 5,
      })

      // queue-a contributes one record (its capacity), queue-b the other;
      // a2 stays queued because queue-a is at capacity.
      assert.deepStrictEqual(claimed.map((record) => record.jobId).toSorted(), ['a1', 'b1'])
    }).pipe(Effect.provide(QffectStorageMemory)),
  )
})
