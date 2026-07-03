import { spawn } from 'node:child_process'
import type { ChildProcessByStdio } from 'node:child_process'
import type { Readable } from 'node:stream'
import { fileURLToPath } from 'node:url'
import * as Pg from '@effect/sql-pg/PgClient'
import { assert, beforeAll, beforeEach, describe, it } from '@effect/vitest'
import { assertDefined, assertInstanceOf, assertTrue } from '@effect/vitest/utils'
import { DateTime, Effect, Layer, Redacted, Result, Schema, Stream } from 'effect'
import {
  Qffect,
  QffectStorage,
  QffectStorageError,
  defineBatchHandler,
  defineHandler,
  defineJob,
  defineQueue,
} from 'src'
import type { StoredJobRecord } from 'src'
import { QffectStoragePostgres } from 'src/postgres'
import { migrate } from 'src/postgres/migrations'
import {
  agedExpiredLeasesClaimFirst,
  claimsAgedRecordsFirst,
  claimsInPriorityOrder,
  expiredLeasesCompeteInClaimOrder,
} from '../claim-order-contract'
import {
  enqueueBatchIsAtomic,
  enqueueBatchIsPositionalAndDeduplicates,
  enqueueBatchRejectsDuplicateIdBeforeDedup,
} from '../enqueue-batch-contract'
import {
  inspectQueuesReportsPausedQueues,
  pausedQueueAdmitsNothingWhileActiveQueuesClaim,
  pausedQueueDefersExpiredLeaseRecovery,
  pausedQueueExcludedFromAgedAndPriorityPhases,
  pausedQueueSettlesInflightWork,
  pausedQueueStillPrunesTerminalRecords,
} from '../pause-contract'
import {
  expiredReclaimClearsProgressBeforeNextRun,
  releaseClearsProgressBeforeNextClaim,
  retryClearsProgressBeforeNextClaim,
} from '../progress-contract'
import {
  expiredLivenessWritesStayStaleWhenUnstolen,
  lateSettlementAppliesWhenUnstolen,
  stolenSettlementStaysStale,
} from '../settlement-fencing-contract'

const databaseUrl =
  process.env.QFFECT_POSTGRES_TEST_DATABASE_URL ?? 'postgres://qffect:qffect@localhost:55432/qffect_test'

const PgLayer = Pg.layer({
  url: Redacted.make(databaseUrl),
})

type CrashChildProcess = ChildProcessByStdio<null, Readable, Readable>

const StorageLayer = QffectStoragePostgres.layerUrl(Redacted.make(databaseUrl))

// Dropping rebuilds the schema from the current baseline artifacts (a local
// database may hold a ledger from another branch), but only once per suite:
// per-test drop/create churns the PostgreSQL catalogs enough to slow the
// whole suite and trip test timeouts. After the one rebuild, each test only
// re-validates the ledger and truncates data.
const dropSchemaOnce = Effect.gen(function* () {
  const pg = yield* Pg.PgClient
  yield* pg`drop table if exists qffect_jobs`
  yield* pg`drop table if exists qffect_queues`
  yield* pg`drop table if exists qffect_schema_migrations`
})

const resetStorage = Effect.gen(function* () {
  const pg = yield* Pg.PgClient
  yield* migrate()
  yield* pg`truncate table qffect_jobs`
  yield* pg`truncate table qffect_queues`
})

const TestQueue = defineQueue({
  name: 'postgres-test',
  concurrency: 1,
})

const BatchTestQueue = defineQueue({
  name: 'postgres-batch-test',
  concurrency: 5,
})

const Input = Schema.Struct({
  value: Schema.String,
})

const SucceedJob = defineJob({
  name: 'postgres.succeed',
  queue: TestQueue,
  input: Input,
})

const OtherJob = defineJob({
  name: 'postgres.other',
  queue: TestQueue,
  input: Input,
})

const NullJob = defineJob({
  name: 'postgres.null',
  queue: TestQueue,
  input: Schema.Null,
})

class PostgresJobFailed extends Schema.TaggedErrorClass<PostgresJobFailed>()('PostgresJobFailed', {
  reason: Schema.String,
}) {}

const FailingJob = defineJob({
  name: 'postgres.fail',
  queue: TestQueue,
  input: Input,
})

const SharedFailureJob = defineJob({
  name: 'postgres.shared-failure',
  queue: TestQueue,
  input: Input,
})

// Every job lives on `TestQueue` and claiming is queue-scoped, so a worker
// polling it must carry a handler for each of them to pass startup coverage.
const handlers = [
  defineHandler(SucceedJob, () => Effect.void),
  defineHandler(OtherJob, () => Effect.void),
  defineHandler(NullJob, () => Effect.void),
  defineHandler(FailingJob, () => Effect.fail(new PostgresJobFailed({ reason: 'stored failure' }))),
  defineHandler(SharedFailureJob, () => {
    const shared = { token: 'same-reference' }
    return Effect.fail({ left: shared, right: shared })
  }),
] as const

const appLayer = Qffect.layer({
  jobs: [SucceedJob, OtherJob, NullJob, FailingJob, SharedFailureJob],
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
  retryPolicy: { attempts: maxAttempts },
  priority: 0,
  enqueuedAt: fixed,
  runAt: fixed,
})

const makeQueueRecord = (queueName: string, jobId: string, maxAttempts = 1): StoredJobRecord => ({
  ...makeRecord(jobId, maxAttempts),
  queueName,
})

const CrashClaimed = Schema.Struct({
  type: Schema.Literal('claimed'),
  leaseExpiresAt: Schema.String,
})

const crashClaimerPath = fileURLToPath(new URL('./fixtures/postgres-crash-claimer.mjs', import.meta.url))

const acquireCrashClaimer = (request: {
  readonly jobId: string
  readonly workerId: string
  readonly leaseToken: string
}) =>
  Effect.tryPromise({
    try: () =>
      new Promise<{ readonly child: CrashChildProcess; readonly leaseExpiresAt: DateTime.Utc }>((resolve, reject) => {
        const child = spawn(process.execPath, [crashClaimerPath], {
          env: {
            ...process.env,
            QFFECT_CRASH_DATABASE_URL: databaseUrl,
            QFFECT_CRASH_JOB_ID: request.jobId,
            QFFECT_CRASH_WORKER_ID: request.workerId,
            QFFECT_CRASH_LEASE_TOKEN: request.leaseToken,
          },
          stdio: ['ignore', 'pipe', 'pipe'],
        })
        let stdout = ''
        let stderr = ''
        let settled = false
        const timeout = setTimeout(() => {
          fail(new Error(`crash claimer timed out waiting for claim; stderr: ${stderr}`))
        }, 5_000)
        const finish = (result: { readonly child: CrashChildProcess; readonly leaseExpiresAt: DateTime.Utc }) => {
          if (settled) {
            return
          }
          settled = true
          clearTimeout(timeout)
          resolve(result)
        }
        const fail = (error: Error) => {
          if (settled) {
            return
          }
          settled = true
          clearTimeout(timeout)
          child.kill('SIGKILL')
          reject(error)
        }

        child.stdout.setEncoding('utf8')
        child.stderr.setEncoding('utf8')
        child.stdout.on('data', (chunk: string) => {
          stdout += chunk
          const line = stdout
            .split(/\r?\n/)
            .map((candidate) => candidate.trim())
            .find((candidate) => candidate.length > 0)
          if (line === undefined) {
            return
          }
          try {
            const payload = Schema.decodeUnknownSync(CrashClaimed)(JSON.parse(line))
            finish({ child, leaseExpiresAt: DateTime.makeUnsafe(payload.leaseExpiresAt) })
          } catch (error) {
            fail(error instanceof Error ? error : new Error(String(error)))
          }
        })
        child.stderr.on('data', (chunk: string) => {
          stderr += chunk
        })
        child.once('error', (error) => fail(error))
        child.once('exit', (code, signal) => {
          if (!settled) {
            fail(
              new Error(
                `crash claimer exited before claim: code=${code ?? 'null'} signal=${signal ?? 'null'} ${stderr}`,
              ),
            )
          }
        })
      }),
    catch: (error) => (error instanceof Error ? error : new Error(String(error))),
  })

const killCrashClaimer = (child: CrashChildProcess) =>
  Effect.tryPromise({
    try: () =>
      new Promise<void>((resolve) => {
        if (child.exitCode !== null || child.signalCode !== null) {
          resolve()
          return
        }
        child.once('exit', () => resolve())
        child.kill('SIGKILL')
      }),
    catch: (error) => (error instanceof Error ? error : new Error(String(error))),
  })

describe('QffectStoragePostgres', () => {
  beforeAll(() => Effect.runPromise(dropSchemaOnce.pipe(Effect.provide(PgLayer))))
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

  it.effect('inspects the PostgreSQL schema ledger with the current migration version', () =>
    Effect.gen(function* () {
      const latest = QffectStoragePostgres.migrations.at(-1)
      assertDefined(latest)

      const status = yield* QffectStoragePostgres.inspectSchemaStatus()

      assert.strictEqual(status.schemaStatus, 'ok')
      assert.strictEqual(status.migrationVersion, latest.version)
      assert.strictEqual(status.latestKnownMigrationVersion, latest.version)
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
        .processJobs({ concurrency: 1, workerId: 'runtime-test', handlers })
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

  it.effect('claims records in (priority, runAt, enqueuedAt, jobId) order within a queue', () =>
    claimsInPriorityOrder.pipe(Effect.provide(StorageLayer)),
  )

  it.effect('lets expired-lease records compete with queued records in the same claim order', () =>
    expiredLeasesCompeteInClaimOrder.pipe(Effect.provide(StorageLayer)),
  )

  it.effect('claims aged records first, oldest-first, ahead of higher priorities (ADR-0027)', () =>
    claimsAgedRecordsFirst.pipe(Effect.provide(StorageLayer)),
  )

  it.effect('interleaves aged expired-lease records with aged queued records oldest-first (ADR-0027)', () =>
    agedExpiredLeasesClaimFirst.pipe(Effect.provide(StorageLayer)),
  )

  it.effect('admits nothing from a paused queue while active queues claim in the same batch (ADR-0028)', () =>
    pausedQueueAdmitsNothingWhileActiveQueuesClaim.pipe(Effect.provide(StorageLayer)),
  )

  it.effect(
    'keeps leases and settles in-flight work on a paused queue, deferring queued work to resume (ADR-0028)',
    () => pausedQueueSettlesInflightWork.pipe(Effect.provide(StorageLayer)),
  )

  it.effect('does not reclaim a paused queue’s expired-lease records until resume (ADR-0028)', () =>
    pausedQueueDefersExpiredLeaseRecovery.pipe(Effect.provide(StorageLayer)),
  )

  it.effect('still prunes terminal records for a paused queue (ADR-0028)', () =>
    pausedQueueStillPrunesTerminalRecords.pipe(Effect.provide(StorageLayer)),
  )

  it.effect('excludes a paused queue from both the aged and priority claim phases (ADR-0028)', () =>
    pausedQueueExcludedFromAgedAndPriorityPhases.pipe(Effect.provide(StorageLayer)),
  )

  it.effect('reports paused queues in inspectQueues, including a fully drained one (ADR-0028)', () =>
    inspectQueuesReportsPausedQueues.pipe(Effect.provide(StorageLayer)),
  )

  it.effect('enqueueBatch returns positional results and deduplicates per name', () =>
    enqueueBatchIsPositionalAndDeduplicates.pipe(Effect.provide(StorageLayer)),
  )

  it.effect('enqueueBatch is all-or-nothing: a duplicate job id rolls the whole batch back', () =>
    enqueueBatchIsAtomic.pipe(Effect.provide(StorageLayer)),
  )

  it.effect('enqueueBatch rejects duplicate job ids before idempotency deduplication', () =>
    enqueueBatchRejectsDuplicateIdBeforeDedup.pipe(Effect.provide(StorageLayer)),
  )

  it.effect('inserts within-batch duplicate keys exactly once via on-conflict-do-nothing', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      const pg = yield* Pg.PgClient
      const results = yield* storage.enqueueBatch({
        records: [
          { ...makeRecord('batch-dup-a'), idempotencyKey: 'shared' },
          { ...makeRecord('batch-dup-b'), idempotencyKey: 'shared' },
        ],
      })

      // The first row wins within the statement; the second resolves to it
      // from the same transaction, and only one row reaches the table.
      assert.deepStrictEqual(results, [
        { jobId: 'batch-dup-a', outcome: 'enqueued' },
        { jobId: 'batch-dup-a', outcome: 'idempotent' },
      ])
      const rows = yield* pg<{ job_id: string }>`
        select job_id from qffect_jobs where idempotency_key = 'shared'
      `
      assert.deepStrictEqual(rows, [{ job_id: 'batch-dup-a' }])
    }).pipe(Effect.provide(Layer.mergeAll(StorageLayer, PgLayer))),
  )

  it.effect('allows only one concurrent claim for one job', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueueBatch({ records: [makeRecord('job-contention')] })

      const claims = yield* Effect.all(
        [
          storage.claimBatch({
            queues: [{ name: TestQueue.name, concurrency: 1 }],
            now: fixed,
            workerId: 'worker-a',
            leaseToken: 'lease-a',
            leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
            maxCount: 1,
          }),
          storage.claimBatch({
            queues: [{ name: TestQueue.name, concurrency: 1 }],
            now: fixed,
            workerId: 'worker-b',
            leaseToken: 'lease-b',
            leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
            maxCount: 1,
          }),
        ],
        { concurrency: 2 },
      )

      assert.strictEqual(claims.flat().length, 1)
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('never exceeds queue concurrency under concurrent claims', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      const pg = yield* Pg.PgClient

      for (let i = 0; i < 15; i += 1) {
        const queueName = `concurrency-race-${i}`
        yield* storage.enqueueBatch({
          records: [makeQueueRecord(queueName, `${queueName}-a`), makeQueueRecord(queueName, `${queueName}-b`)],
        })

        const claim = (workerId: string, leaseToken: string) =>
          storage.claimBatch({
            queues: [{ name: queueName, concurrency: 1 }],
            now: fixed,
            workerId,
            leaseToken,
            leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
            maxCount: 2,
          })

        const claims = yield* Effect.all(
          [claim(`worker-a-${i}`, `lease-a-${i}`), claim(`worker-b-${i}`, `lease-b-${i}`)],
          { concurrency: 2 },
        )

        assert.lengthOf(claims.flat(), 1)

        const rows = yield* pg<{ running: number }>`
          select count(*)::integer as running
          from qffect_jobs
          where queue_name = ${queueName}
            and state = 'running'
        `
        const [row] = rows
        assertDefined(row)
        assert.strictEqual(row.running, 1)
      }
    }).pipe(Effect.provide(Layer.mergeAll(StorageLayer, PgLayer))),
  )

  it.effect('parks undecodable claimed rows without livelocking the queue', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      const pg = yield* Pg.PgClient

      yield* storage.enqueueBatch({
        records: [makeRecord('aaa-poison'), makeRecord('bbb-healthy'), makeRecord('ccc-healthy')],
      })
      yield* pg`
        update qffect_jobs
        set retry_policy = '{}'::jsonb
        where job_id = 'aaa-poison'
      `

      const claims = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 3 }],
        now: fixed,
        workerId: 'poison-worker',
        leaseToken: 'poison-lease',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
        maxCount: 3,
      })

      assert.deepStrictEqual(
        claims.map((claim) => claim.jobId),
        ['bbb-healthy', 'ccc-healthy'],
      )

      const rows = yield* pg<{
        state: string
        worker_id: string | null
        lease_token: string | null
        lease_expires_at: Date | null
        last_heartbeat_at: Date | null
        failure: { kind?: unknown; message?: unknown; defect?: unknown } | null
      }>`
        select state, worker_id, lease_token, lease_expires_at, last_heartbeat_at, failure
        from qffect_jobs
        where job_id = 'aaa-poison'
      `
      const [poison] = rows
      assertDefined(poison)
      assert.strictEqual(poison.state, 'failed')
      assert.isNull(poison.worker_id)
      assert.isNull(poison.lease_token)
      assert.isNull(poison.lease_expires_at)
      assert.isNull(poison.last_heartbeat_at)

      const failure = poison.failure
      assertTrue(failure !== null)
      assert.strictEqual(failure.kind, 'defect')
      assert.include(String(failure.message), 'aaa-poison')
      assert.include(String(failure.message), 'decode')

      const subsequent = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 3 }],
        now: fixed,
        workerId: 'subsequent-worker',
        leaseToken: 'subsequent-lease',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
        maxCount: 3,
      })
      assert.deepStrictEqual(subsequent, [])
    }).pipe(Effect.provide(Layer.mergeAll(StorageLayer, PgLayer))),
  )

  it.effect('enforces durable queue capacity across jobs', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueueBatch({ records: [makeRecord('job-capacity-a')] })
      yield* storage.enqueueBatch({ records: [makeRecord('job-capacity-b')] })

      const [first] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: fixed,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
        maxCount: 1,
      })
      assertDefined(first)

      const [second] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: fixed,
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
        maxCount: 1,
      })
      assert.isUndefined(second)
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('rejects stale settlement after another worker reclaims an expired lease', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueueBatch({ records: [makeRecord('job-stale', 2)] })

      const [first] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: fixed,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
        maxCount: 1,
      })
      assertDefined(first)

      const [reclaimed] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: later,
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(later, '1 minute'),
        maxCount: 1,
      })
      assertDefined(reclaimed)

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

  it.effect('settles expired but unstolen claims by owner token', () =>
    lateSettlementAppliesWhenUnstolen.pipe(Effect.provide(StorageLayer)),
  )

  it.effect('keeps old-owner settlement stale after a reclaim rotates the token', () =>
    stolenSettlementStaysStale.pipe(Effect.provide(StorageLayer)),
  )

  it.effect('keeps heartbeat and progress lease-conditional after expiry', () =>
    expiredLivenessWritesStayStaleWhenUnstolen.pipe(Effect.provide(StorageLayer)),
  )

  it.effect('treats stale fail retry release and heartbeat as non-fatal outcomes', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueueBatch({ records: [makeRecord('job-stale-settlements', 3)] })

      const [first] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: fixed,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
        maxCount: 1,
      })
      assertDefined(first)

      const [reclaimed] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: later,
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(later, '1 minute'),
        maxCount: 1,
      })
      assertDefined(reclaimed)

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
        runAt: later,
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

  it.effect('uses runtime-provided release due time', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueueBatch({ records: [makeRecord('job-release-deferred')] })

      const [first] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: fixed,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
        maxCount: 1,
      })
      assertDefined(first)

      const release = yield* storage.release({
        jobId: 'job-release-deferred',
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        releasedAt: fixed,
        runAt: later,
      })
      assert.strictEqual(release, 'applied')

      const [beforeDue] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: DateTime.addDuration(fixed, '1 minute'),
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(fixed, '3 minutes'),
        maxCount: 1,
      })
      assert.isUndefined(beforeDue)

      const [afterDue] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: later,
        workerId: 'worker-c',
        leaseToken: 'lease-c',
        leaseExpiresAt: DateTime.addDuration(fixed, '4 minutes'),
        maxCount: 1,
      })
      assertDefined(afterDue)
      assert.strictEqual(afterDue.jobId, 'job-release-deferred')
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('releases an expired but unstolen claim without consuming an attempt', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueueBatch({ records: [makeRecord('job-release-expired', 2)] })

      const [first] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: fixed,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
        maxCount: 1,
      })
      assertDefined(first)

      const release = yield* storage.release({
        jobId: 'job-release-expired',
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        releasedAt: later,
        runAt: later,
      })
      assert.strictEqual(release, 'applied')

      const [reclaimed] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: later,
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(later, '1 minute'),
        maxCount: 1,
      })
      assertDefined(reclaimed)
      assert.strictEqual(reclaimed.jobId, 'job-release-expired')
      assert.strictEqual(reclaimed.attempt, 1)
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('extends active leases with heartbeat', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueueBatch({ records: [makeRecord('job-heartbeat', 2)] })

      const [first] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: fixed,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
        maxCount: 1,
      })
      assertDefined(first)

      const heartbeatAt = DateTime.addDuration(fixed, '30 seconds')
      const heartbeat = yield* storage.heartbeat({
        jobId: 'job-heartbeat',
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        now: heartbeatAt,
        leaseExpiresAt: DateTime.addDuration(fixed, '2 minutes'),
      })
      assert.strictEqual(heartbeat, 'applied')

      const [blockedByHeartbeat] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: DateTime.addDuration(fixed, '90 seconds'),
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(fixed, '3 minutes'),
        maxCount: 1,
      })
      assert.isUndefined(blockedByHeartbeat)

      const [reclaimed] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: DateTime.addDuration(fixed, '3 minutes'),
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(fixed, '4 minutes'),
        maxCount: 1,
      })
      assertDefined(reclaimed)
      assert.strictEqual(reclaimed.attempt, 2)
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('inspects queue counts and latest progress across persisted records', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      const claimOne = (jobId: string, workerId: string, leaseToken: string) =>
        storage
          .claimBatch({
            queues: [{ name: TestQueue.name, concurrency: 4 }],
            now: fixed,
            workerId,
            leaseToken,
            leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
            maxCount: 1,
          })
          .pipe(Effect.map(([record]) => record))

      yield* storage.enqueueBatch({ records: [makeRecord('snapshot-running')] })
      const running = yield* claimOne('snapshot-running', 'snapshot-worker', 'snapshot-lease')
      assertDefined(running)
      yield* storage.updateProgress({
        jobId: running.jobId,
        workerId: running.workerId,
        leaseToken: running.leaseToken,
        updatedAt: fixed,
        progress: { message: 'postgres progress', current: 1, total: 4, percent: 25 },
      })

      yield* storage.enqueueBatch({ records: [{ ...makeRecord('snapshot-delayed'), runAt: later }] })

      yield* storage.enqueueBatch({ records: [makeRecord('snapshot-completed')] })
      const completed = yield* claimOne('snapshot-completed', 'snapshot-worker', 'snapshot-complete-lease')
      assertDefined(completed)
      yield* storage.complete({
        jobId: completed.jobId,
        workerId: completed.workerId,
        leaseToken: completed.leaseToken,
        completedAt: fixed,
      })

      yield* storage.enqueueBatch({ records: [makeRecord('snapshot-failed')] })
      const failed = yield* claimOne('snapshot-failed', 'snapshot-worker', 'snapshot-fail-lease')
      assertDefined(failed)
      yield* storage.fail({
        jobId: failed.jobId,
        workerId: failed.workerId,
        leaseToken: failed.leaseToken,
        failedAt: fixed,
        failure: { kind: 'expected', message: 'snapshot failed', error: { _tag: 'SnapshotFailure' } },
      })

      const snapshot = yield* storage.inspectQueues({ now: fixed, queueNames: [TestQueue.name] })
      const group = snapshot.groups.find((entry) => entry.jobName === SucceedJob.name)
      assertDefined(group)
      assert.strictEqual(group.counts.total, 4)
      assert.strictEqual(group.counts.backlog, 1)
      assert.strictEqual(group.counts.delayed, 1)
      assert.strictEqual(group.counts.activeRunning, 1)
      assert.strictEqual(group.counts.completed, 1)
      assert.strictEqual(group.counts.failed, 1)
      assert.strictEqual(group.counts.terminal, 2)
      const [runningJob] = group.runningJobs
      assertDefined(runningJob)
      assertDefined(runningJob.progress)
      assert.strictEqual(runningJob.progress.message, 'postgres progress')
      assert.strictEqual(runningJob.progress.percent, 25)
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('clears PostgreSQL progress on retry before the next claim', () =>
    retryClearsProgressBeforeNextClaim.pipe(Effect.provide(StorageLayer)),
  )

  it.effect('clears PostgreSQL progress on release before the next claim', () =>
    releaseClearsProgressBeforeNextClaim.pipe(Effect.provide(StorageLayer)),
  )

  it.effect('clears PostgreSQL progress on expired-lease reclaim', () =>
    expiredReclaimClearsProgressBeforeNextRun.pipe(Effect.provide(StorageLayer)),
  )

  it.effect('clears persisted PostgreSQL progress columns when retry makes a record runnable', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      const pg = yield* Pg.PgClient
      yield* storage.enqueueBatch({ records: [makeRecord('progress-columns', 2)] })

      const [claimed] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: fixed,
        workerId: 'progress-columns-worker',
        leaseToken: 'progress-columns-lease',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
        maxCount: 1,
      })
      assertDefined(claimed)
      yield* storage.updateProgress({
        jobId: claimed.jobId,
        workerId: claimed.workerId,
        leaseToken: claimed.leaseToken,
        updatedAt: fixed,
        progress: { message: 'stored progress', current: 1, total: 2, percent: 50 },
      })

      const retried = yield* storage.retry({
        jobId: claimed.jobId,
        workerId: claimed.workerId,
        leaseToken: claimed.leaseToken,
        retriedAt: fixed,
        attempt: 2,
        runAt: later,
      })
      assert.strictEqual(retried, 'applied')

      const rows = yield* pg<{ progress: unknown | null; progress_updated_at: Date | null }>`
        select progress, progress_updated_at
        from qffect_jobs
        where job_id = 'progress-columns'
      `
      const [row] = rows
      assertDefined(row)
      assert.isNull(row.progress)
      assert.isNull(row.progress_updated_at)
    }).pipe(Effect.provide(Layer.mergeAll(StorageLayer, PgLayer))),
  )

  it.effect('keeps inspectQueues internally consistent while running jobs settle', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      const queueName = 'postgres-inspect-churn'
      const records = [
        makeQueueRecord(queueName, 'churn-0'),
        makeQueueRecord(queueName, 'churn-1'),
        makeQueueRecord(queueName, 'churn-2'),
        makeQueueRecord(queueName, 'churn-3'),
        makeQueueRecord(queueName, 'churn-4'),
        makeQueueRecord(queueName, 'churn-5'),
        makeQueueRecord(queueName, 'churn-6'),
        makeQueueRecord(queueName, 'churn-7'),
      ] as const

      yield* storage.enqueueBatch({ records })
      const claimed = yield* storage.claimBatch({
        queues: [{ name: queueName, concurrency: records.length }],
        now: fixed,
        workerId: 'inspect-churn-worker',
        leaseToken: 'inspect-churn-lease',
        leaseExpiresAt: DateTime.addDuration(fixed, '10 minutes'),
        maxCount: records.length,
      })
      assert.lengthOf(claimed, records.length)

      const completer = Effect.gen(function* () {
        for (const job of claimed) {
          yield* Effect.yieldNow
          const outcome = yield* storage.complete({
            jobId: job.jobId,
            workerId: job.workerId,
            leaseToken: job.leaseToken,
            completedAt: fixed,
          })
          assert.strictEqual(outcome, 'applied')
        }
      })

      const inspector = Effect.gen(function* () {
        for (let round = 0; round < 20; round += 1) {
          const snapshot = yield* storage.inspectQueues({ now: fixed, queueNames: [queueName] })
          assert.lengthOf(snapshot.groups, 1)
          const [group] = snapshot.groups
          assertDefined(group)
          assert.strictEqual(group.counts.running, group.runningJobs.length)
          assert.strictEqual(group.counts.total, records.length)
          yield* Effect.yieldNow
        }
      })

      yield* Effect.all([completer, inspector], { concurrency: 2 })
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('orders PostgreSQL inspection groups and running jobs by code units', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage

      yield* storage.enqueueBatch({
        records: [
          makeQueueRecord('postgres-code-unit-running', 'a-first'),
          makeQueueRecord('postgres-code-unit-running', 'B-second'),
        ],
      })
      const claimed = yield* storage.claimBatch({
        queues: [{ name: 'postgres-code-unit-running', concurrency: 2 }],
        now: fixed,
        workerId: 'postgres-code-unit-worker',
        leaseToken: 'postgres-code-unit-lease',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
        maxCount: 2,
      })
      assert.deepStrictEqual(
        claimed.map((job) => job.jobId),
        ['B-second', 'a-first'],
      )

      const runningSnapshot = yield* storage.inspectQueues({
        now: fixed,
        queueNames: ['postgres-code-unit-running'],
      })
      const [runningGroup] = runningSnapshot.groups
      assertDefined(runningGroup)
      assert.deepStrictEqual(
        runningGroup.runningJobs.map((job) => job.jobId),
        ['B-second', 'a-first'],
      )

      yield* storage.enqueueBatch({
        records: [makeQueueRecord('a-queue', 'group-a'), makeQueueRecord('B-queue', 'group-B')],
      })
      const groupSnapshot = yield* storage.inspectQueues({ now: fixed, queueNames: ['a-queue', 'B-queue'] })
      assert.deepStrictEqual(
        groupSnapshot.groups.map((group) => group.queueName),
        ['B-queue', 'a-queue'],
      )
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('stores JSON null payloads through the runtime', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      yield* qffect.enqueue(NullJob, null)

      const events = yield* qffect
        .processJobs({ concurrency: 1, workerId: 'null-test', handlers })
        .pipe(Stream.take(3), Stream.runCollect)

      assert.deepStrictEqual(
        events.map((event) => event.type),
        ['job.claimed', 'job.started', 'job.completed'],
      )
    }).pipe(Effect.provide(appLayer)),
  )

  it.effect('rejects duplicate enqueues before idempotency or database constraint handling', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      const record: StoredJobRecord = {
        ...makeRecord('job-duplicate'),
        input: { value: 'secret' },
      }

      yield* storage.enqueueBatch({ records: [record] })
      const error = yield* storage.enqueueBatch({ records: [record] }).pipe(Effect.flip)

      assertInstanceOf(error, QffectStorageError)
      assert.strictEqual(error.operation, 'enqueueBatch')
      assert.strictEqual(error.message, 'Duplicate job id job-duplicate')
      assert.isUndefined(error.cause)
      const encoded = Schema.encodeSync(QffectStorageError)(error)
      assert.notProperty(encoded, 'cause')
      assert.notInclude(JSON.stringify(encoded), 'secret')
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('consumes attempts when reclaiming expired leases and stops at max attempts', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueueBatch({ records: [makeRecord('job-reclaim', 2)] })

      const [first] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: fixed,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
        maxCount: 1,
      })
      assertDefined(first)
      assert.strictEqual(first.attempt, 1)

      const [reclaimed] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: later,
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(later, '1 minute'),
        maxCount: 1,
      })
      assertDefined(reclaimed)
      assert.strictEqual(reclaimed.attempt, 2)

      const [exhausted] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: DateTime.addDuration(later, '2 minutes'),
        workerId: 'worker-c',
        leaseToken: 'lease-c',
        leaseExpiresAt: DateTime.addDuration(later, '3 minutes'),
        maxCount: 1,
      })
      assert.isUndefined(exhausted)
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('recovers a job leased by a killed OS process after the lease expires', () =>
    Effect.scoped(
      Effect.gen(function* () {
        const storage = yield* QffectStorage
        yield* storage.enqueueBatch({ records: [makeRecord('job-process-crash', 2)] })

        const crash = yield* Effect.acquireRelease(
          acquireCrashClaimer({
            jobId: 'job-process-crash',
            workerId: 'process-crash-worker',
            leaseToken: 'lease-process-crash',
          }),
          ({ child }) => killCrashClaimer(child).pipe(Effect.catch(() => Effect.void)),
        )

        yield* killCrashClaimer(crash.child)

        const reclaimAt = DateTime.addDuration(crash.leaseExpiresAt, '1 second')
        const [reclaimed] = yield* storage.claimBatch({
          queues: [{ name: TestQueue.name, concurrency: 1 }],
          now: reclaimAt,
          workerId: 'process-recovery-worker',
          leaseToken: 'lease-process-recovered',
          leaseExpiresAt: DateTime.addDuration(reclaimAt, '1 minute'),
          maxCount: 1,
        })
        assertDefined(reclaimed)
        assert.strictEqual(reclaimed.jobId, 'job-process-crash')
        assert.strictEqual(reclaimed.attempt, 2)

        const staleCrashSettlement = yield* storage.complete({
          jobId: 'job-process-crash',
          workerId: 'process-crash-worker',
          leaseToken: 'lease-process-crash',
          completedAt: reclaimAt,
        })
        assert.strictEqual(staleCrashSettlement, 'stale')

        const completed = yield* storage.complete({
          jobId: reclaimed.jobId,
          workerId: reclaimed.workerId,
          leaseToken: reclaimed.leaseToken,
          completedAt: reclaimAt,
        })
        assert.strictEqual(completed, 'applied')
      }),
    ).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('prunes terminal records by age and count without touching live records', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      const claim = (jobId: string, leaseToken: string) =>
        storage
          .claimBatch({
            queues: [{ name: TestQueue.name, concurrency: 1 }],
            now: fixed,
            workerId: 'prune-worker',
            leaseToken,
            leaseExpiresAt: DateTime.addDuration(fixed, '1 hour'),
            maxCount: 1,
          })
          .pipe(Effect.map(([first]) => first))
      const addTerminal = (jobId: string, state: 'completed' | 'failed', terminalAt: DateTime.Utc) =>
        Effect.gen(function* () {
          yield* storage.enqueueBatch({ records: [makeRecord(jobId)] })
          const claimed = yield* claim(jobId, `lease-${jobId}`)
          assertDefined(claimed)
          assert.strictEqual(claimed.jobId, jobId)
          const settlement = { jobId, workerId: 'prune-worker', leaseToken: `lease-${jobId}` }
          const outcome = yield* state === 'completed'
            ? storage.complete({ ...settlement, completedAt: terminalAt })
            : storage.fail({
                ...settlement,
                failedAt: terminalAt,
                failure: { kind: 'expected', message: 'prune test', error: { _tag: 'PruneTest' } },
              })
          assert.strictEqual(outcome, 'applied')
        })

      const minute = (minutes: number) => DateTime.addDuration(fixed, `${minutes} minutes`)
      yield* addTerminal('prune-completed-old', 'completed', minute(1))
      yield* addTerminal('prune-completed-new', 'completed', minute(10))
      yield* addTerminal('prune-failed-a', 'failed', minute(1))
      yield* addTerminal('prune-failed-b', 'failed', minute(2))
      yield* addTerminal('prune-failed-c', 'failed', minute(3))
      yield* storage.enqueueBatch({ records: [makeRecord('prune-queued')] })
      const running = yield* claim('prune-queued', 'lease-running')
      assertDefined(running)
      assert.strictEqual(running.jobId, 'prune-queued')

      // Age prunes the old completed record (the cutoff is strictly-before,
      // so minute(5) keeps minute(10)); the count backstop keeps the single
      // newest failed record, evicting oldest-first.
      const result = yield* storage.pruneTerminalRecords({
        completed: { before: minute(5) },
        failed: { maxCount: 1 },
        batchLimit: 10,
        now: minute(30),
      })
      assert.deepStrictEqual(result, { deletedCompleted: 1, deletedFailed: 2 })

      const pg = yield* Pg.PgClient
      const survivors = yield* pg<{ job_id: string }>`
        select job_id from qffect_jobs order by job_id
      `
      assert.deepStrictEqual(
        survivors.map((row) => row.job_id),
        ['prune-completed-new', 'prune-failed-c', 'prune-queued'],
      )

      const secondPass = yield* storage.pruneTerminalRecords({
        completed: { before: minute(5) },
        failed: { maxCount: 1 },
        batchLimit: 10,
        now: minute(31),
      })
      assert.deepStrictEqual(secondPass, { deletedCompleted: 0, deletedFailed: 0 })
    }).pipe(Effect.provide(Layer.mergeAll(StorageLayer, PgLayer))),
  )

  it.effect('counts terminal records settled within the throughput window', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      const claim = (leaseToken: string) =>
        storage
          .claimBatch({
            queues: [{ name: TestQueue.name, concurrency: 1 }],
            now: fixed,
            workerId: 'throughput-worker',
            leaseToken,
            leaseExpiresAt: DateTime.addDuration(fixed, '1 hour'),
            maxCount: 1,
          })
          .pipe(Effect.map(([first]) => first))
      const settle = (jobId: string, state: 'completed' | 'failed', settledAt: DateTime.Utc) =>
        Effect.gen(function* () {
          yield* storage.enqueueBatch({ records: [makeRecord(jobId)] })
          const claimed = yield* claim(`lease-${jobId}`)
          assertDefined(claimed)
          const settlement = { jobId, workerId: 'throughput-worker', leaseToken: `lease-${jobId}` }
          const outcome = yield* state === 'completed'
            ? storage.complete({ ...settlement, completedAt: settledAt })
            : storage.fail({
                ...settlement,
                failedAt: settledAt,
                failure: { kind: 'expected', message: 'throughput test', error: { _tag: 'ThroughputTest' } },
              })
          assert.strictEqual(outcome, 'applied')
        })

      const minute = (minutes: number) => DateTime.addDuration(fixed, `${minutes} minutes`)
      yield* settle('tp-completed-old', 'completed', minute(10))
      yield* settle('tp-completed-new', 'completed', minute(20))
      yield* settle('tp-failed-old', 'failed', minute(10))
      yield* settle('tp-failed-mid', 'failed', minute(20))
      yield* settle('tp-failed-new', 'failed', minute(30))
      yield* settle('tp-completed-future', 'completed', minute(40))
      // A still-queued record has no settle timestamp and must never count.
      yield* storage.enqueueBatch({ records: [makeRecord('tp-queued')] })

      // 30-minute window from minute(35) keeps everything settled after minute(5)
      // and at-or-before minute(35).
      const wide = yield* QffectStoragePostgres.inspectThroughput({ now: minute(35), windowSeconds: 30 * 60 })
      assert.deepStrictEqual(wide, { windowSeconds: 1_800, completed: 2, failed: 3 })

      // 20-minute window drops the minute(10) settlements (cutoff is minute(15), strict >).
      const narrow = yield* QffectStoragePostgres.inspectThroughput({ now: minute(35), windowSeconds: 20 * 60 })
      assert.deepStrictEqual(narrow, { windowSeconds: 1_200, completed: 1, failed: 2 })

      const clampedShort = yield* QffectStoragePostgres.inspectThroughput({ now: minute(35), windowSeconds: 0 })
      assert.deepStrictEqual(clampedShort, { windowSeconds: 1, completed: 0, failed: 0 })

      const clampedLong = yield* QffectStoragePostgres.inspectThroughput({ now: minute(35), windowSeconds: 100_000 })
      assert.deepStrictEqual(clampedLong, { windowSeconds: 86_400, completed: 2, failed: 3 })
    }).pipe(Effect.provide(Layer.mergeAll(StorageLayer, PgLayer))),
  )

  it.effect('caps prune deletions per state at the batch limit', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      for (const jobId of ['batch-a', 'batch-b', 'batch-c']) {
        yield* storage.enqueueBatch({ records: [makeRecord(jobId)] })
        const [claimed] = yield* storage.claimBatch({
          queues: [{ name: TestQueue.name, concurrency: 1 }],
          now: fixed,
          workerId: 'prune-worker',
          leaseToken: `lease-${jobId}`,
          leaseExpiresAt: DateTime.addDuration(fixed, '1 hour'),
          maxCount: 1,
        })
        assertDefined(claimed)
        assert.strictEqual(claimed.jobId, jobId)
        yield* storage.complete({
          jobId,
          workerId: 'prune-worker',
          leaseToken: `lease-${jobId}`,
          completedAt: fixed,
        })
      }

      const request = {
        completed: { before: DateTime.addDuration(fixed, '1 minute') },
        failed: {},
        batchLimit: 2,
        now: later,
      }
      const first = yield* storage.pruneTerminalRecords(request)
      assert.deepStrictEqual(first, { deletedCompleted: 2, deletedFailed: 0 })
      const second = yield* storage.pruneTerminalRecords(request)
      assert.deepStrictEqual(second, { deletedCompleted: 1, deletedFailed: 0 })
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('releases idempotency keys when pruning deletes the terminal record', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueueBatch({
        records: [{ ...makeRecord('prune-idem'), idempotencyKey: 'prune-key' }],
      })
      const [claimed] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: fixed,
        workerId: 'prune-worker',
        leaseToken: 'lease-idem',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 hour'),
        maxCount: 1,
      })
      assertDefined(claimed)
      assert.strictEqual(claimed.jobId, 'prune-idem')
      yield* storage.complete({
        jobId: 'prune-idem',
        workerId: 'prune-worker',
        leaseToken: 'lease-idem',
        completedAt: fixed,
      })

      // While the terminal record is retained, the key still deduplicates.
      const [whileRetained] = yield* storage.enqueueBatch({
        records: [{ ...makeRecord('prune-idem-duplicate'), idempotencyKey: 'prune-key' }],
      })
      assert.deepStrictEqual(whileRetained, { jobId: 'prune-idem', outcome: 'idempotent' })

      const result = yield* storage.pruneTerminalRecords({
        completed: { before: later },
        failed: {},
        batchLimit: 10,
        now: later,
      })
      assert.strictEqual(result.deletedCompleted, 1)

      // After pruning, the key may be used again (ADR-0018's bounded contract).
      const [afterPrune] = yield* storage.enqueueBatch({
        records: [{ ...makeRecord('prune-idem-fresh'), idempotencyKey: 'prune-key' }],
      })
      assert.deepStrictEqual(afterPrune, { jobId: 'prune-idem-fresh', outcome: 'enqueued' })
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('round-trips the retry policy snapshot and schedules retries from it', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      const pg = yield* Pg.PgClient
      const retryPolicy = {
        attempts: 3,
        backoff: { strategy: 'exponential' as const, baseDelayMillis: 60_000, factor: 2, jitter: false },
      }
      yield* storage.enqueueBatch({ records: [{ ...makeRecord('job-snapshot', 3), retryPolicy }] })

      const rows = yield* pg<{ retry_policy: unknown }>`
        select retry_policy from qffect_jobs where job_id = 'job-snapshot'
      `
      assert.deepStrictEqual(rows, [{ retry_policy: retryPolicy }])

      // The claimed record carries the decoded snapshot back to the worker.
      const [claimed] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: fixed,
        workerId: 'snapshot-worker',
        leaseToken: 'lease-snapshot',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
        maxCount: 1,
      })
      assertDefined(claimed)
      assert.deepStrictEqual(claimed.retryPolicy, retryPolicy)

      // A retry transition persists the runtime-computed due time, and the
      // snapshot survives for the attempts that follow.
      const nextRunAt = DateTime.addDuration(fixed, '1 minute')
      const retried = yield* storage.retry({
        jobId: 'job-snapshot',
        workerId: 'snapshot-worker',
        leaseToken: 'lease-snapshot',
        retriedAt: fixed,
        attempt: 2,
        runAt: nextRunAt,
      })
      assert.strictEqual(retried, 'applied')

      const [reclaimed] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 1 }],
        now: nextRunAt,
        workerId: 'snapshot-worker',
        leaseToken: 'lease-snapshot-2',
        leaseExpiresAt: DateTime.addDuration(nextRunAt, '1 minute'),
        maxCount: 1,
      })
      assertDefined(reclaimed)
      assert.strictEqual(reclaimed.attempt, 2)
      assert.deepStrictEqual(reclaimed.retryPolicy, retryPolicy)
    }).pipe(Effect.provide(Layer.mergeAll(StorageLayer, PgLayer))),
  )

  it.effect('persists failure records as JSONB', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const pg = yield* Pg.PgClient
      yield* qffect.enqueue(FailingJob, { value: 'fail' })

      const events = yield* qffect
        .processJobs({ concurrency: 1, workerId: 'failure-test', handlers })
        .pipe(Stream.take(3), Stream.runCollect)
      const failedEvent = events[2]
      assertDefined(failedEvent)
      assert.strictEqual(failedEvent.type, 'job.failed')

      const rows = yield* pg<{ failure: { kind: string; message: string; error: { _tag?: string; reason?: string } } }>`
        select failure
        from qffect_jobs
        where job_name = ${FailingJob.name}
      `

      const [row] = rows
      assertDefined(row)
      assert.strictEqual(row.failure.kind, 'expected')
      assert.include(row.failure.message, 'PostgresJobFailed')
      assert.strictEqual(row.failure.error._tag, 'PostgresJobFailed')
      assert.strictEqual(row.failure.error.reason, 'stored failure')
    }).pipe(Effect.provide(Layer.mergeAll(appLayer, PgLayer))),
  )

  it.effect('inspects, replays, and deletes retained terminal jobs through qffect-owned Postgres admin effects', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const enqueued = yield* qffect.enqueue(FailingJob, { value: 'admin-fail' })

      const events = yield* qffect
        .processJobs({ concurrency: 1, workerId: 'admin-failure-test', handlers })
        .pipe(Stream.take(3), Stream.runCollect)
      const failedEvent = events[2]
      assertDefined(failedEvent)
      assert.strictEqual(failedEvent.type, 'job.failed')

      const failedRows = yield* QffectStoragePostgres.inspectJobs({ states: ['failed'] })
      const failed = failedRows.find((job) => job.jobId === enqueued.jobId)
      assertDefined(failed)
      assert.strictEqual(failed.state, 'failed')
      assertDefined(failed.failure)
      assert.strictEqual(failed.failure.kind, 'expected')
      assertDefined(failed.retryPolicy)
      assert.strictEqual(failed.retryPolicy.attempts, 1)

      const replay = yield* QffectStoragePostgres.replayTerminalJob({
        jobId: enqueued.jobId,
        now: later,
        newJobId: 'admin-replayed',
      })
      assert.deepStrictEqual(replay, {
        outcome: 'replayed',
        sourceJobId: enqueued.jobId,
        jobId: 'admin-replayed',
      })

      const queuedRows = yield* QffectStoragePostgres.inspectJobs({ states: ['queued'] })
      const replayed = queuedRows.find((job) => job.jobId === 'admin-replayed')
      assertDefined(replayed)
      assert.strictEqual(replayed.jobName, FailingJob.name)
      assert.strictEqual(replayed.queueName, TestQueue.name)
      assert.deepStrictEqual(replayed.input, { value: 'admin-fail' })

      const deleted = yield* QffectStoragePostgres.deleteTerminalJob({ jobId: enqueued.jobId })
      assert.deepStrictEqual(deleted, { outcome: 'deleted', jobId: enqueued.jobId, state: 'failed' })

      const afterDelete = yield* QffectStoragePostgres.inspectJobs({ states: ['failed'] })
      assert.strictEqual(
        afterDelete.some((job) => job.jobId === enqueued.jobId),
        false,
      )
    }).pipe(Effect.provide(Layer.mergeAll(appLayer, PgLayer))),
  )

  it.effect('refuses replay and direct deletion for non-terminal PostgreSQL jobs', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueueBatch({ records: [makeRecord('admin-live-job')] })

      const replay = yield* QffectStoragePostgres.replayTerminalJob({
        jobId: 'admin-live-job',
        now: fixed,
        newJobId: 'unused-admin-replay',
      })
      const deleted = yield* QffectStoragePostgres.deleteTerminalJob({ jobId: 'admin-live-job' })

      assert.deepStrictEqual(replay, { outcome: 'not-terminal', sourceJobId: 'admin-live-job' })
      assert.deepStrictEqual(deleted, { outcome: 'not-terminal', jobId: 'admin-live-job' })
    }).pipe(Effect.provide(Layer.mergeAll(StorageLayer, PgLayer))),
  )

  it.effect('preserves repeated references while sanitizing persisted failures', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect
      const pg = yield* Pg.PgClient
      yield* qffect.enqueue(SharedFailureJob, { value: 'shared' })

      const events = yield* qffect
        .processJobs({ concurrency: 1, workerId: 'shared-failure-test', handlers })
        .pipe(Stream.take(3), Stream.runCollect)
      const failedEvent = events[2]
      assertDefined(failedEvent)
      assert.strictEqual(failedEvent.type, 'job.failed')

      const rows = yield* pg<{
        failure: {
          kind: string
          error: { left?: { token?: string } | string; right?: { token?: string } | string }
        }
      }>`
        select failure
        from qffect_jobs
        where job_name = ${SharedFailureJob.name}
      `

      const [row] = rows
      assertDefined(row)
      assert.strictEqual(row.failure.kind, 'expected')
      assert.deepStrictEqual(row.failure.error.left, { token: 'same-reference' })
      assert.deepStrictEqual(row.failure.error.right, { token: 'same-reference' })
    }).pipe(Effect.provide(Layer.mergeAll(appLayer, PgLayer))),
  )

  it.effect('claims a whole batch in one transaction, bounded by queue capacity', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      for (const jobId of ['multi-a', 'multi-b', 'multi-c']) {
        yield* storage.enqueueBatch({ records: [makeRecord(jobId)] })
      }

      const claimed = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 2 }],
        now: fixed,
        workerId: 'batch-worker',
        leaseToken: 'lease-batch',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
        maxCount: 5,
      })

      // Capacity 2 bounds the batch below maxCount, in claim order, and one
      // lease token covers every record of the claim set.
      assert.deepStrictEqual(
        claimed.map((record) => record.jobId),
        ['multi-a', 'multi-b'],
      )
      for (const record of claimed) {
        assert.strictEqual(record.state, 'running')
        assert.strictEqual(record.workerId, 'batch-worker')
        assert.strictEqual(record.leaseToken, 'lease-batch')
      }

      // At capacity, a further batch claims nothing.
      const blocked = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 2 }],
        now: fixed,
        workerId: 'batch-worker-b',
        leaseToken: 'lease-batch-b',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
        maxCount: 5,
      })
      assert.deepStrictEqual(blocked, [])
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('never hands the same record to concurrent batch claims', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      for (const jobId of ['race-a', 'race-b', 'race-c', 'race-d']) {
        yield* storage.enqueueBatch({ records: [makeRecord(jobId)] })
      }

      const batchClaim = (workerId: string) =>
        storage.claimBatch({
          queues: [{ name: TestQueue.name, concurrency: 4 }],
          now: fixed,
          workerId,
          leaseToken: `lease-${workerId}`,
          leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
          maxCount: 4,
        })

      const claims = yield* Effect.all([batchClaim('worker-a'), batchClaim('worker-b')], { concurrency: 2 })

      const claimedIds = claims.flat().map((record) => record.jobId)
      assert.lengthOf(claimedIds, 4)
      assert.lengthOf(new Set(claimedIds), 4)
    }).pipe(Effect.provide(StorageLayer)),
  )

  it.effect('fails exhausted expired leases inside a batch claim without blocking claimable records', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      // `exhausted-…` sorts before `fresh-…`, so the spent record is part of
      // the same candidate selection as the claimable one.
      yield* storage.enqueueBatch({ records: [makeRecord('exhausted-job')] })
      yield* storage.enqueueBatch({ records: [makeRecord('fresh-job')] })

      const [first] = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 2 }],
        now: fixed,
        workerId: 'worker-a',
        leaseToken: 'lease-a',
        leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
        maxCount: 1,
      })
      assertDefined(first)
      assert.strictEqual(first.jobId, 'exhausted-job')

      // After the lease expires, the spent record fails inside the claim
      // transaction (its one attempt is gone) while the fresh record is
      // claimed by the same batch.
      const claimed = yield* storage.claimBatch({
        queues: [{ name: TestQueue.name, concurrency: 2 }],
        now: later,
        workerId: 'worker-b',
        leaseToken: 'lease-b',
        leaseExpiresAt: DateTime.addDuration(later, '1 minute'),
        maxCount: 5,
      })
      assert.deepStrictEqual(
        claimed.map((record) => record.jobId),
        ['fresh-job'],
      )

      const pg = yield* Pg.PgClient
      const rows = yield* pg<{ state: string; failure: { kind: string } | null }>`
        select state, failure from qffect_jobs where job_id = 'exhausted-job'
      `
      const [row] = rows
      assertDefined(row)
      const failure = row.failure
      assertTrue(failure !== null)
      assert.strictEqual(row.state, 'failed')
      assert.strictEqual(failure.kind, 'interrupted')
    }).pipe(Effect.provide(Layer.mergeAll(StorageLayer, PgLayer))),
  )

  it.effect('runs a batch handler over records claimed in one poll', () =>
    Effect.gen(function* () {
      const calls: string[][] = []
      const BatchedJob = defineJob({ name: 'postgres.batched', queue: BatchTestQueue, input: Input })
      const BatchedHandler = defineBatchHandler(BatchedJob, { maxSize: 3 }, ({ items }) =>
        Effect.sync(() => {
          calls.push(items.map((item) => item.input.value))
          return items.map((item) => ({ jobId: item.ctx.jobId, result: Result.void }))
        }),
      )
      const layer = Qffect.layer({ jobs: [BatchedJob], queues: [BatchTestQueue] }).pipe(Layer.provide(StorageLayer))

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* Effect.forEach(['a', 'b', 'c'], (value) => qffect.enqueue(BatchedJob, { value }))

        const events = yield* qffect
          .processJobs({ concurrency: 3, workerId: 'batch-runtime-test', handlers: [BatchedHandler] })
          .pipe(Stream.take(9), Stream.runCollect)

        // One handler call received all three records. Claim order ranks by
        // (runAt, enqueuedAt, jobId), and same-millisecond enqueues tie on
        // everything but the random ULID tail, so only membership is stable.
        assert.deepStrictEqual(
          calls.map((values) => values.toSorted()),
          [['a', 'b', 'c']],
        )
        assert.lengthOf(
          events.filter((event) => event.type === 'job.completed'),
          3,
        )
      }).pipe(Effect.provide(layer))
    }),
  )
})
