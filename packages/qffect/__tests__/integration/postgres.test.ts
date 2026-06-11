import * as Pg from '@effect/sql-pg/PgClient'
import { assert, beforeEach, describe, it } from '@effect/vitest'
import { DateTime, Effect, Layer, Redacted, Schema, Stream } from 'effect'
import { Qffect, QffectStorage, defineJob, defineQueue } from 'src'
import type { StoredJobRecord } from 'src'
import { QffectStoragePostgres } from 'src/postgres'
import { migrate } from 'src/postgres/migrations'

const databaseUrl =
  process.env.QFFECT_POSTGRES_TEST_DATABASE_URL ?? 'postgres://qffect:qffect@localhost:55432/qffect_test'

const PgLayer = Pg.layer({
  url: Redacted.make(databaseUrl),
})

const StorageLayer = QffectStoragePostgres.layerUrl(Redacted.make(databaseUrl))

const resetStorage = Effect.gen(function* () {
  const pg = yield* Pg.PgClient
  yield* migrate()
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

const OtherJob = defineJob({
  name: 'postgres.other',
  queue: TestQueue,
  input: Input,
  run: () => Effect.void,
})

const NullJob = defineJob({
  name: 'postgres.null',
  queue: TestQueue,
  input: Schema.Null,
  run: () => Effect.void,
})

class PostgresJobFailed extends Schema.TaggedErrorClass<PostgresJobFailed>()('PostgresJobFailed', {
  reason: Schema.String,
}) {}

const FailingJob = defineJob({
  name: 'postgres.fail',
  queue: TestQueue,
  input: Input,
  run: () => Effect.fail(new PostgresJobFailed({ reason: 'stored failure' })),
})

const appLayer = Qffect.layer({
  jobs: [SucceedJob, OtherJob, NullJob, FailingJob],
  queues: [TestQueue],
}).pipe(Layer.provide(StorageLayer))

const fixed = DateTime.makeUnsafe('2026-06-11T00:00:00.000Z')
const later = DateTime.addDuration(fixed, '2 minutes')

const makeRecord = (jobId: string, maxAttempts = 1): StoredJobRecord => ({
  jobId,
  jobName: SucceedJob.name,
  queueName: TestQueue.name,
  input: { value: jobId },
  state: 'queued',
  attempt: 1,
  maxAttempts,
  enqueuedAt: fixed,
  runAt: fixed,
})

describe('QffectStoragePostgres', () => {
  beforeEach(() => Effect.runPromise(resetStorage.pipe(Effect.provide(PgLayer))))

  it.effect('records schema migrations once across repeated runs', () =>
    Effect.gen(function* () {
      const pg = yield* Pg.PgClient

      yield* migrate()
      yield* migrate()

      const versions = yield* pg<{ version: number }>`
        select version
        from qffect_schema_migrations
        order by version
      `

      assert.deepStrictEqual(versions, [{ version: 1 }])
    }).pipe(Effect.provide(PgLayer)),
  )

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

  it.effect('scopes idempotency keys by job name', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const first = yield* qffect.enqueue(SucceedJob, { value: 'one' }, { idempotency: { key: 'same-key' } })
      const second = yield* qffect.enqueue(OtherJob, { value: 'one' }, { idempotency: { key: 'same-key' } })

      assert.strictEqual(first.outcome, 'enqueued')
      assert.strictEqual(second.outcome, 'enqueued')
      assert.notStrictEqual(second.jobId, first.jobId)
    }).pipe(Effect.provide(appLayer)),
  )

  it.effect('allows only one concurrent claim for one job', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueue({ record: makeRecord('job-contention') })

      const claims = yield* Effect.all(
        [
          storage.claim({
            queues: [{ name: TestQueue.name, concurrency: 1 }],
            now: fixed,
            workerId: 'worker-a',
            leaseToken: 'lease-a',
            leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
          }),
          storage.claim({
            queues: [{ name: TestQueue.name, concurrency: 1 }],
            now: fixed,
            workerId: 'worker-b',
            leaseToken: 'lease-b',
            leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
          }),
        ],
        { concurrency: 2 },
      )

      assert.strictEqual(claims.filter((claim) => claim !== undefined).length, 1)
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('enforces durable queue capacity across jobs', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueue({ record: makeRecord('job-capacity-a') })
      yield* storage.enqueue({ record: makeRecord('job-capacity-b') })

      const first = yield* storage.claim({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: fixed,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
      })
      assert.isDefined(first)

      const second = yield* storage.claim({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: fixed,
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
      })
      assert.isUndefined(second)
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('rejects stale settlement after another worker reclaims an expired lease', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueue({ record: makeRecord('job-stale', 2) })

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
        completedAt: later,
      })
      assert.strictEqual(staleResult, 'stale')

      const completed = yield* storage.complete({
        jobId: 'job-stale',
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        completedAt: later,
      })
      assert.strictEqual(completed, 'applied')
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('treats stale fail retry release and heartbeat as non-fatal outcomes', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueue({ record: makeRecord('job-stale-settlements', 3) })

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

      const failure = {
        kind: 'expected' as const,
        message: 'stale failure',
        error: { _tag: 'StaleFailure' },
      }

      const fail = yield* storage.fail({
        jobId: 'job-stale-settlements',
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        failedAt: later,
        failure,
      })
      const retry = yield* storage.retry({
        jobId: 'job-stale-settlements',
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        retriedAt: later,
        attempt: 2,
        runAt: later,
      })
      const release = yield* storage.release({
        jobId: 'job-stale-settlements',
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        releasedAt: later,
      })
      const heartbeat = yield* storage.heartbeat({
        jobId: 'job-stale-settlements',
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        now: later,
        leaseExpiresAt: DateTime.addDuration(later, '1 minute'),
      })

      assert.deepStrictEqual([fail, retry, release, heartbeat], ['stale', 'stale', 'stale', 'stale'])
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('extends active leases with heartbeat', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueue({ record: makeRecord('job-heartbeat', 2) })

      const first = yield* storage.claim({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: fixed,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
      })
      assert.isDefined(first)

      const heartbeatAt = DateTime.addDuration(fixed, '30 seconds')
      const heartbeat = yield* storage.heartbeat({
        jobId: 'job-heartbeat',
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        now: heartbeatAt,
        leaseExpiresAt: DateTime.addDuration(fixed, '2 minutes'),
      })
      assert.strictEqual(heartbeat, 'applied')

      const blockedByHeartbeat = yield* storage.claim({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: DateTime.addDuration(fixed, '90 seconds'),
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(fixed, '3 minutes'),
      })
      assert.isUndefined(blockedByHeartbeat)

      const reclaimed = yield* storage.claim({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: DateTime.addDuration(fixed, '3 minutes'),
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(fixed, '4 minutes'),
      })
      assert.strictEqual(reclaimed?.attempt, 2)
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('stores JSON null payloads through the runtime', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      yield* qffect.enqueue(NullJob, null)

      const events = yield* qffect
        .processJobs({ concurrency: 1, workerId: 'null-test' })
        .pipe(Stream.take(3), Stream.runCollect)

      assert.deepStrictEqual(
        events.map((event) => event.type),
        ['job.claimed', 'job.started', 'job.completed'],
      )
    }).pipe(Effect.provide(appLayer)),
  )

  it.effect('consumes attempts when reclaiming expired leases and stops at max attempts', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueue({ record: makeRecord('job-reclaim', 2) })

      const first = yield* storage.claim({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: fixed,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
      })
      assert.isDefined(first)
      assert.strictEqual(first?.attempt, 1)

      const reclaimed = yield* storage.claim({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: later,
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(later, '1 minute'),
      })
      assert.isDefined(reclaimed)
      assert.strictEqual(reclaimed?.attempt, 2)

      const exhausted = yield* storage.claim({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: DateTime.addDuration(later, '2 minutes'),
        workerId: 'worker-c',
        leaseToken: 'lease-c',
        leaseExpiresAt: DateTime.addDuration(later, '3 minutes'),
      })
      assert.isUndefined(exhausted)
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('persists failure records as JSONB', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const pg = yield* Pg.PgClient
      yield* qffect.enqueue(FailingJob, { value: 'fail' })

      const events = yield* qffect
        .processJobs({ concurrency: 1, workerId: 'failure-test' })
        .pipe(Stream.take(3), Stream.runCollect)
      assert.strictEqual(events[2]?.type, 'job.failed')

      const rows = yield* pg<{ failure: { kind: string; message: string; error: { _tag?: string; reason?: string } } }>`
        select failure
        from qffect_jobs
        where job_name = ${FailingJob.name}
      `

      assert.strictEqual(rows[0]?.failure.kind, 'expected')
      assert.include(rows[0]?.failure.message, 'PostgresJobFailed')
      assert.strictEqual(rows[0]?.failure.error._tag, 'PostgresJobFailed')
      assert.strictEqual(rows[0]?.failure.error.reason, 'stored failure')
    }).pipe(Effect.provide(Layer.mergeAll(appLayer, PgLayer))),
  )
})
