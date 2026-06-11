import * as Pg from '@effect/sql-pg/PgClient'
import { assert, beforeEach, describe, it } from '@effect/vitest'
import { DateTime, Effect, Layer, Redacted, Schema, Stream } from 'effect'
import { Qffect, QffectStorage, defineJob, defineQueue } from 'src'
import type { StoredJobRecord } from 'src'
import { QffectStoragePostgres } from 'src/postgres'

const databaseUrl =
  process.env.QFFECT_POSTGRES_TEST_DATABASE_URL ?? 'postgres://qffect:qffect@localhost:55432/qffect_test'

const PgLayer = Pg.layer({
  url: Redacted.make(databaseUrl),
})

const StorageLayer = QffectStoragePostgres.layerWithMigrations.pipe(Layer.provide(PgLayer))

const resetStorage = Effect.gen(function* () {
  const pg = yield* Pg.PgClient
  yield* QffectStoragePostgres.migrate()
  yield* pg`truncate table qffect_jobs`
})

const TestQueue = defineQueue({
  name: 'postgres-test',
  concurrency: 1,
})

const Input = Schema.Struct({
  value: Schema.String,
})

const SucceedJob = defineJob({
  name: 'postgres.succeed',
  queue: TestQueue,
  input: Input,
  run: () => Effect.void,
})

const appLayer = Qffect.layer({
  jobs: [SucceedJob],
  queues: [TestQueue],
}).pipe(Layer.provide(StorageLayer))

const fixed = DateTime.makeUnsafe('2026-06-11T00:00:00.000Z')
const later = DateTime.addDuration(fixed, '2 minutes')

const makeRecord = (jobId: string): StoredJobRecord => ({
  jobId,
  jobName: SucceedJob.name,
  queueName: TestQueue.name,
  input: { value: jobId },
  state: 'queued',
  attempt: 1,
  maxAttempts: 1,
  enqueuedAt: fixed,
  runAt: fixed,
})

describe('QffectStoragePostgres', () => {
  beforeEach(() => Effect.runPromise(resetStorage.pipe(Effect.provide(PgLayer))))

  it.effect('supports idempotent enqueue through the runtime', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const first = yield* qffect.enqueue(SucceedJob, { value: 'one' }, { idempotency: { key: 'same-key' } })
      const second = yield* qffect.enqueue(SucceedJob, { value: 'one' }, { idempotency: { key: 'same-key' } })

      assert.strictEqual(first.outcome, 'enqueued')
      assert.strictEqual(second.outcome, 'idempotent')
      assert.strictEqual(second.jobId, first.jobId)

      const events = yield* qffect
        .processJobs({ concurrency: 1, workerId: 'runtime-test' })
        .pipe(Stream.take(3), Stream.runCollect)

      assert.deepStrictEqual(
        events.map((event) => event.type),
        ['job.claimed', 'job.started', 'job.completed'],
      )
    }).pipe(Effect.provide(appLayer)),
  )

  it.effect('rejects stale settlement after another worker reclaims an expired lease', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueue({ record: makeRecord('job-stale') })

      const first = yield* storage.claim({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: fixed,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
      })
      assert.isDefined(first)

      const reclaimed = yield* storage.claim({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: later,
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(later, '1 minute'),
      })
      assert.isDefined(reclaimed)

      const staleResult = yield* storage.complete({
        jobId: 'job-stale',
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
        completedAt: later,
      })
      assert.strictEqual(staleResult, 'stale')

      const completed = yield* storage.complete({
        jobId: 'job-stale',
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(later, '1 minute'),
        completedAt: later,
      })
      assert.strictEqual(completed, 'applied')
    }).pipe(Effect.provide(StorageLayer)),
  )
})
