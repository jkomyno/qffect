import { assert, describe, it } from '@effect/vitest'
import { Cause, DateTime, Deferred, Duration, Effect, Fiber, Layer, Schema, Stream } from 'effect'
import { TestClock } from 'effect/testing'
import {
  EnqueueInputError,
  InvalidDefinitionError,
  InvalidWorkerOptionsError,
  Qffect,
  QffectHeartbeatInterval,
  QffectIdGenerator,
  QffectLeaseDuration,
  QffectPollInterval,
  QffectStorageError,
  QffectStorage,
  defineJob,
  defineQueue,
} from 'src'
import type { ClaimedJobRecord, StoredJobRecord } from 'src'
import type { ReleaseStorageRequest } from 'src'
import { QffectStorageMemory } from 'src/memory'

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

const SucceedJob = defineJob({
  name: 'test.succeed',
  queue: PdfQueue,
  input: Input,
  run: () => Effect.succeed(undefined),
})

const FailingJob = defineJob({
  name: 'test.fail',
  queue: PdfQueue,
  input: Input,
  run: () => Effect.fail(new UnitJobFailed({ reason: 'boom' })),
})

const MixedFailureJob = defineJob({
  name: 'test.mixed-failure',
  queue: PdfQueue,
  input: Input,
  run: () =>
    Effect.failCause(
      Cause.fromReasons([
        Cause.makeFailReason(new UnitJobFailed({ reason: 'expected' })),
        Cause.makeDieReason(new Error('defect')),
      ]),
    ),
})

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

  it.effect('releases claimed jobs when the worker is interrupted mid-run', () =>
    Effect.gen(function* () {
      const started = yield* Deferred.make<void>()
      let runs = 0
      const SlowJob = defineJob({
        name: 'test.slow',
        queue: PdfQueue,
        input: Input,
        run: () =>
          Effect.gen(function* () {
            runs += 1
            if (runs === 1) {
              yield* Deferred.succeed(started, void 0)
              yield* Effect.never
            }
          }),
      })

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(SlowJob, { value: 'slow' })

        const worker = yield* Effect.forkChild(qffect.runWorker({ concurrency: 1 }))
        yield* Deferred.await(started)
        yield* Fiber.interrupt(worker)

        // The interrupted claim went back to `queued` without consuming an
        // attempt, so a fresh worker picks it up and completes it.
        const events = yield* qffect.processJobs({ concurrency: 1 }).pipe(Stream.take(3), Stream.runCollect)
        const completed = events[2]
        assert.strictEqual(completed?.type, 'job.completed')
        if (completed?.type === 'job.completed') {
          assert.strictEqual(completed.attempt, 1)
        }
      }).pipe(Effect.provide(layerFor(SlowJob)))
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

  it.effect('rejects heartbeat intervals that are not shorter than the lease duration', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const error = yield* qffect
        .processJobs({ concurrency: 1 })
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

  it.effect('generates a distinct default worker id for each worker stream', () =>
    Effect.gen(function* () {
      const workerIds: string[] = []
      const observingStorage = QffectStorage.of({
        enqueue: Effect.fn('ObservingWorkerStorage.enqueue')(() =>
          Effect.succeed({ jobId: 'observed', outcome: 'enqueued' as const }),
        ),
        claim: Effect.fn('ObservingWorkerStorage.claim')((request) =>
          Effect.sync(() => {
            workerIds.push(request.workerId)
            return undefined
          }),
        ),
        heartbeat: Effect.fn('ObservingWorkerStorage.heartbeat')(() => Effect.succeed('stale' as const)),
        complete: Effect.fn('ObservingWorkerStorage.complete')(() => Effect.succeed('stale' as const)),
        retry: Effect.fn('ObservingWorkerStorage.retry')(() => Effect.succeed('stale' as const)),
        fail: Effect.fn('ObservingWorkerStorage.fail')(() => Effect.succeed('stale' as const)),
        release: Effect.fn('ObservingWorkerStorage.release')(() => Effect.succeed('stale' as const)),
      })
      const layer = Qffect.layer({
        jobs: [SucceedJob],
        queues: [PdfQueue],
      }).pipe(Layer.provide(Layer.succeed(QffectStorage, observingStorage)))

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.processJobs({ concurrency: 1 }).pipe(Stream.take(1), Stream.runDrain)
        yield* qffect.processJobs({ concurrency: 1 }).pipe(Stream.take(1), Stream.runDrain)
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

  it.effect('rejects duplicate job ids in memory storage', () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe('2026-06-11T00:00:00.000Z')
      const storage = yield* QffectStorage
      const record = makeStoredRecord('duplicate-id', now)

      yield* storage.enqueue({ record })
      const error = yield* storage.enqueue({ record }).pipe(Effect.flip)

      assert.instanceOf(error, QffectStorageError)
      assert.strictEqual(error.operation, 'enqueue')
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
      yield* storage.enqueue({ record: makeStoredRecord('memory-release-deferred', now) })

      const first = yield* storage.claim({
        queues: [{ name: PdfQueue.name, concurrency: 1 }],
        now,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
      })
      assert.isDefined(first)

      const release = yield* storage.release({
        jobId: 'memory-release-deferred',
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        releasedAt: now,
        runAt: dueAgainAt,
      })
      assert.strictEqual(release, 'applied')

      const beforeDue = yield* storage.claim({
        queues: [{ name: PdfQueue.name, concurrency: 1 }],
        now: DateTime.addDuration(now, '4 minutes'),
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(now, '6 minutes'),
      })
      assert.isUndefined(beforeDue)

      const afterDue = yield* storage.claim({
        queues: [{ name: PdfQueue.name, concurrency: 1 }],
        now: dueAgainAt,
        workerId: 'worker-c',
        leaseToken: 'lease-c',
        leaseExpiresAt: DateTime.addDuration(now, '7 minutes'),
      })
      assert.strictEqual(afterDue?.jobId, 'memory-release-deferred')
    }).pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('consumes attempts when memory storage reclaims expired leases', () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe('2026-06-11T00:00:00.000Z')
      const later = DateTime.addDuration(now, '2 minutes')
      const storage = yield* QffectStorage
      yield* storage.enqueue({ record: makeStoredRecord('memory-reclaim', now, 2) })

      const first = yield* storage.claim({
        queues: [{ name: PdfQueue.name, concurrency: 1 }],
        now,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
      })
      assert.strictEqual(first?.attempt, 1)

      const reclaimed = yield* storage.claim({
        queues: [{ name: PdfQueue.name, concurrency: 1 }],
        now: later,
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(later, '1 minute'),
      })
      assert.strictEqual(reclaimed?.attempt, 2)

      const exhausted = yield* storage.claim({
        queues: [{ name: PdfQueue.name, concurrency: 1 }],
        now: DateTime.addDuration(later, '2 minutes'),
        workerId: 'worker-c',
        leaseToken: 'lease-c',
        leaseExpiresAt: DateTime.addDuration(later, '3 minutes'),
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
        enqueuedAt: now,
        runAt: now,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
        lastHeartbeatAt: now,
      }
      let claimed = false
      const staleStorage = QffectStorage.of({
        enqueue: Effect.fn('StaleSettlementStorage.enqueue')(() =>
          Effect.succeed({ jobId: record.jobId, outcome: 'enqueued' as const }),
        ),
        claim: Effect.fn('StaleSettlementStorage.claim')(() =>
          Effect.sync(() => {
            if (claimed) {
              return undefined
            }
            claimed = true
            return record
          }),
        ),
        heartbeat: Effect.fn('StaleSettlementStorage.heartbeat')(() => Effect.succeed('applied' as const)),
        complete: Effect.fn('StaleSettlementStorage.complete')(() => Effect.succeed('stale' as const)),
        retry: Effect.fn('StaleSettlementStorage.retry')(() => Effect.succeed('stale' as const)),
        fail: Effect.fn('StaleSettlementStorage.fail')(() => Effect.succeed('stale' as const)),
        release: Effect.fn('StaleSettlementStorage.release')(() => Effect.succeed('stale' as const)),
      })

      const layer = Qffect.layer({
        jobs: [SucceedJob],
        queues: [PdfQueue],
      }).pipe(Layer.provide(Layer.succeed(QffectStorage, staleStorage)))

      const events = yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        return yield* qffect
          .processJobs({ concurrency: 1, workerId: 'worker-a' })
          .pipe(Stream.take(4), Stream.runCollect)
      }).pipe(Effect.provide(layer))

      assert.deepStrictEqual(
        events.map((event) => event.type),
        ['job.claimed', 'job.started', 'job.lost', 'worker.idle'],
      )
      const lost = events[2]
      assert.strictEqual(lost?.type, 'job.lost')
      if (lost?.type === 'job.lost') {
        assert.strictEqual(lost.reason, 'stale-claim')
        assert.strictEqual(lost.jobId, record.jobId)
      }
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
        enqueue: Effect.fn('PartialRegistryStorage.enqueue')(() =>
          Effect.succeed({ jobId: record.jobId, outcome: 'enqueued' as const }),
        ),
        claim: Effect.fn('PartialRegistryStorage.claim')(() =>
          Effect.sync(() => {
            if (claimed) {
              return undefined
            }
            claimed = true
            return record
          }),
        ),
        heartbeat: Effect.fn('PartialRegistryStorage.heartbeat')(() => Effect.succeed('applied' as const)),
        complete: Effect.fn('PartialRegistryStorage.complete')(() => Effect.die('unknown job should not complete')),
        retry: Effect.fn('PartialRegistryStorage.retry')(() => Effect.die('unknown job should not retry')),
        fail: Effect.fn('PartialRegistryStorage.fail')(() => Effect.die('unknown job should not fail')),
        release: Effect.fn('PartialRegistryStorage.release')((request) =>
          Effect.sync(() => {
            releaseRequest = request
            return 'applied' as const
          }),
        ),
      })
      const layer = Qffect.layer({
        jobs: [SucceedJob],
        queues: [PdfQueue],
      }).pipe(Layer.provide(Layer.succeed(QffectStorage, partialRegistryStorage)))

      const events = yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        return yield* qffect
          .processJobs({ concurrency: 1, workerId: 'worker-a' })
          .pipe(Stream.take(1), Stream.runCollect, Effect.provideService(QffectPollInterval, Duration.seconds(3)))
      }).pipe(Effect.provide(layer))

      assert.strictEqual(events[0]?.type, 'job.lost')
      if (events[0]?.type === 'job.lost') {
        assert.strictEqual(events[0].reason, 'unknown-job')
        assert.strictEqual(events[0].jobId, record.jobId)
      }
      if (releaseRequest === undefined) {
        assert.fail('expected the unknown job claim to be released')
      }
      assert.strictEqual(DateTime.toEpochMillis(releaseRequest.releasedAt), fixedEpochMillis)
      assert.strictEqual(DateTime.toEpochMillis(releaseRequest.runAt), fixedEpochMillis + 3_000)
    }),
  )

  it.effect('emits typed failure events without failing the stream', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      yield* qffect.enqueue(FailingJob, { value: 'bad' })

      const events = yield* qffect
        .processJobs({
          queues: [PdfQueue],
          concurrency: 1,
        })
        .pipe(Stream.take(3), Stream.runCollect)
      const failed = events[2]

      assert.strictEqual(failed?.type, 'job.failed')
      if (failed?.type === 'job.failed') {
        assert.strictEqual(failed.failure.kind, 'expected')
        assert.include(failed.failure.message, 'UnitJobFailed')
        assert.include(failed.failure.message, 'boom')
        assert.include(failed.failure.message, '"_tag":"UnitJobFailed"')
      }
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
        retry: { attempts: 2, delay: '5 minutes' },
        run: () =>
          Effect.suspend(() => {
            attempts += 1
            return attempts === 1 ? Effect.fail(new UnitJobFailed({ reason: 'first attempt' })) : Effect.void
          }),
      })

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(RetryJob, { value: 'retry' })

        const firstRun = yield* qffect.processJobs({ concurrency: 1 }).pipe(Stream.take(3), Stream.runCollect)
        const retrying = firstRun[2]
        assert.strictEqual(retrying?.type, 'job.retrying')
        if (retrying?.type === 'job.retrying') {
          assert.strictEqual(DateTime.toEpochMillis(retrying.nextRunAt), fixedEpochMillis + 5 * 60_000)
        }

        // The retry is not due yet, so the next poll comes up idle.
        const beforeDue = yield* qffect.processJobs({ concurrency: 1 }).pipe(Stream.take(1), Stream.runCollect)
        assert.strictEqual(beforeDue[0]?.type, 'worker.idle')

        yield* TestClock.setTime(fixedEpochMillis + 5 * 60_000)
        const secondRun = yield* qffect.processJobs({ concurrency: 1 }).pipe(Stream.take(3), Stream.runCollect)
        const completed = secondRun[2]
        assert.strictEqual(completed?.type, 'job.completed')
        if (completed?.type === 'job.completed') {
          assert.strictEqual(completed.attempt, 2)
        }
      }).pipe(Effect.provide(layerFor(RetryJob)))
    }),
  )

  it.effect('fails defects immediately without consuming retries', () =>
    Effect.gen(function* () {
      const DefectJob = defineJob({
        name: 'test.defect',
        queue: PdfQueue,
        input: Input,
        retry: { attempts: 3, delay: '5 minutes' },
        run: () => Effect.die(new Error('bug')),
      })

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(DefectJob, { value: 'bad' })

        // Effect doctrine: only expected errors are retried. Despite the
        // retry policy, a defect must fail the job on its first attempt.
        const events = yield* qffect.processJobs({ concurrency: 1 }).pipe(Stream.take(3), Stream.runCollect)
        const failed = events[2]
        assert.strictEqual(failed?.type, 'job.failed')
        if (failed?.type === 'job.failed') {
          assert.strictEqual(failed.failure.kind, 'defect')
          assert.strictEqual(failed.attempt, 1)
        }

        // The job is settled: the next poll has nothing left to claim.
        const afterFailure = yield* qffect.processJobs({ concurrency: 1 }).pipe(Stream.take(1), Stream.runCollect)
        assert.strictEqual(afterFailure[0]?.type, 'worker.idle')
      }).pipe(Effect.provide(layerFor(DefectJob)))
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
        })
        .pipe(Stream.take(3), Stream.runCollect)
      const failed = events[2]

      assert.strictEqual(failed?.type, 'job.failed')
      if (failed?.type === 'job.failed') {
        assert.strictEqual(failed.failure.kind, 'defect')
        assert.include(failed.failure.message, 'defect')
      }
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
        run: () =>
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
      })

      const layer = layerFor(ConcurrentJob)
      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* qffect.enqueue(ConcurrentJob, { value: 'a' })
        yield* qffect.enqueue(ConcurrentJob, { value: 'b' })

        const worker = yield* qffect
          .processJobs({
            queues: [PdfQueue],
            concurrency: 2,
          })
          .pipe(Stream.take(6), Stream.runDrain, Effect.forkChild)
        yield* Deferred.await(bothActive)
        yield* Deferred.succeed(release, void 0)
        yield* Fiber.join(worker)
      }).pipe(Effect.provide(layer))

      assert.strictEqual(maxActive, 2)
    }),
  )
})
