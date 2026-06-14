import * as Pg from '@effect/sql-pg/PgClient'
import { assert, beforeEach, describe, it } from '@effect/vitest'
import { assertDefined, assertInstanceOf, assertTrue } from '@effect/vitest/utils'
import { DateTime, Effect, Layer, Redacted } from 'effect'
import * as SqlError from 'effect/unstable/sql/SqlError'
import { QffectStorage, QffectStorageError } from 'src'
import type { StoredJobRecord } from 'src'
import { QffectStoragePostgres } from 'src/postgres'

const databaseUrl =
  process.env.QFFECT_POSTGRES_TEST_DATABASE_URL ?? 'postgres://qffect:qffect@localhost:55432/qffect_test'

const PgLayer = Pg.layer({
  url: Redacted.make(databaseUrl),
})

const NoMigrationsStorageLayer = QffectStoragePostgres.layerUrl(Redacted.make(databaseUrl), { runMigrations: false })

// The shared-client constructor borrows the application's PgClient instead of
// opening its own connection, so runMigrations defaults to false there.
const SharedClientStorageLayer = QffectStoragePostgres.layer().pipe(Layer.provide(PgLayer))
const SharedClientMigratingLayer = QffectStoragePostgres.layer({ runMigrations: true }).pipe(Layer.provide(PgLayer))

const version1Checksum = '6bd3db6659c173c45ccd36c617108be356bc7332cc429c5668a4f6c2ea69d5fc'
const version1Description = 'create the qffect_jobs table and its claim and idempotency indexes'
const version2Checksum = 'ca0520454482fda5ee1ad376428eabc39b21bdbdb4d74b214fa7e088c72e3c86'
const version2Description = 'add partial retention indexes over terminal record timestamps'
const version3Checksum = '64cd1253dff6b01cf383d03aa6b0791f47426c0e0fc753eb0f2f66198cfda97a'
const version3Description = 'add the resolved retry policy snapshot column for non-terminal records'
const version4Checksum = 'e43171d70d5743f7b4ad50d9446e048c316d4f8df1b27509e684a4a7ef86f8dd'
const version4Description = 'add the priority column and replace the claim index with a priority-aware one'
const version5Checksum = '925d92d8540afdb01db366459aacdea9c1a5276f50c189f8b4ac514bc3835ecb'
const version5Description = 'add the run-at claim index for the priority starvation override'
const version6Checksum = 'a8108a3e1bca3b90d3e617ec0e7324b24f2b615034178f6c3a1318c79ea93d58'
const version6Description = 'add running job progress columns'
const version7Checksum = '92f7e330dc2ae7c1612ede1e67ba77c77a2a5cba226fc211bd16cf0a46eb0488'
const version7Description = 'extend claim indexes with the job id tiebreaker'
const version8Checksum = '7cabd10f31902b78c3f395d62de10a5559803689403fdca465fd2688758fe0d5'
const version8Description = 'add the qffect_queues control table for pausing and resuming queues'

const expectedLedger = [
  { version: 1, checksum: version1Checksum, description: version1Description },
  { version: 2, checksum: version2Checksum, description: version2Description },
  { version: 3, checksum: version3Checksum, description: version3Description },
  { version: 4, checksum: version4Checksum, description: version4Description },
  { version: 5, checksum: version5Checksum, description: version5Description },
  { version: 6, checksum: version6Checksum, description: version6Description },
  { version: 7, checksum: version7Checksum, description: version7Description },
  { version: 8, checksum: version8Checksum, description: version8Description },
]

/** Replays the schema a pre-ADR-0019 deployment would have: versions 1 and 2 only. */
const applyLegacyArtifacts = Effect.gen(function* () {
  const pg = yield* Pg.PgClient
  for (const migration of QffectStoragePostgres.migrations.filter((step) => step.version <= 2)) {
    yield* pg.unsafe(migration.sql)
  }
})

/** Replays the schema a pre-ADR-0023 deployment would have: versions 1 through 3, no priority column. */
const applyPrePriorityArtifacts = Effect.gen(function* () {
  const pg = yield* Pg.PgClient
  for (const migration of QffectStoragePostgres.migrations.filter((step) => step.version <= 3)) {
    yield* pg.unsafe(migration.sql)
  }
})

const dropSchema = Effect.gen(function* () {
  const pg = yield* Pg.PgClient
  yield* pg`drop table if exists qffect_jobs`
  yield* pg`drop table if exists qffect_queues`
  yield* pg`drop table if exists qffect_schema_migrations`
})

const readLedger = Effect.gen(function* () {
  const pg = yield* Pg.PgClient
  return yield* pg<{ version: number; checksum: string | null; description: string | null }>`
    select version, checksum, description
    from qffect_schema_migrations
    order by version
  `
})

const applyArtifacts = Effect.gen(function* () {
  const pg = yield* Pg.PgClient
  for (const migration of QffectStoragePostgres.migrations) {
    yield* pg.unsafe(migration.sql)
  }
})

const fixed = DateTime.makeUnsafe('2026-06-12T00:00:00.000Z')

const record: StoredJobRecord = {
  jobId: 'migration-test-job',
  jobName: 'migration.test',
  queueName: 'migration-test',
  input: { value: 'migration' },
  state: 'queued',
  attempt: 1,
  maxAttempts: 1,
  retryPolicy: { attempts: 1 },
  priority: 0,
  enqueuedAt: fixed,
  runAt: fixed,
}

const enqueueThroughStorage = Effect.gen(function* () {
  const storage = yield* QffectStorage
  const [result] = yield* storage.enqueueBatch({ records: [record] })
  return result
})

describe('QffectStoragePostgres schema migrations', () => {
  beforeEach(() => Effect.runPromise(dropSchema.pipe(Effect.provide(PgLayer))))

  it.effect('migrate initializes a fresh database with a checksummed ledger that passes validation', () =>
    Effect.gen(function* () {
      yield* QffectStoragePostgres.migrate()
      yield* QffectStoragePostgres.validateSchema()

      const ledger = yield* readLedger
      assert.deepStrictEqual(ledger, expectedLedger)
    }).pipe(Effect.provide(PgLayer)),
  )

  it.effect('validateSchema fails on an uninitialized database and names the remediation', () =>
    Effect.gen(function* () {
      const error = yield* QffectStoragePostgres.validateSchema().pipe(Effect.flip)

      assert.strictEqual(error.operation, 'validate schema')
      assert.include(error.message, 'not initialized')
      assert.include(error.message, 'QffectStoragePostgres.migrate()')
      assert.include(error.message, 'QffectStoragePostgres.migrations')
    }).pipe(Effect.provide(PgLayer)),
  )

  it.effect('validateSchema reports a schema that is behind this qffect release', () =>
    Effect.gen(function* () {
      const pg = yield* Pg.PgClient
      yield* pg`
        create table qffect_schema_migrations (
          version integer primary key,
          checksum text,
          description text,
          applied_at timestamp with time zone not null default now()
        )
      `

      const error = yield* QffectStoragePostgres.validateSchema().pipe(Effect.flip)

      assert.strictEqual(error.operation, 'validate schema')
      assert.include(error.message, 'behind this qffect release')
      assert.include(error.message, 'migration version 1')
    }).pipe(Effect.provide(PgLayer)),
  )

  it.effect('validateSchema reports a database stuck at version 1 as behind this release', () =>
    Effect.gen(function* () {
      const pg = yield* Pg.PgClient
      // A deployment that applied only the first artifact (ADR-0013's
      // multi-version path): startup must fail naming the pending version
      // instead of running retention cleanup against an unindexed table.
      const [initial] = QffectStoragePostgres.migrations
      assertDefined(initial)
      yield* pg.unsafe(initial.sql)

      const error = yield* QffectStoragePostgres.validateSchema().pipe(Effect.flip)

      assert.strictEqual(error.operation, 'validate schema')
      assert.include(error.message, 'behind this qffect release')
      assert.include(error.message, 'migration version 2')
    }).pipe(Effect.provide(PgLayer)),
  )

  it.effect('migrate adopts ledgers written by releases that predate checksum tracking', () =>
    Effect.gen(function* () {
      const pg = yield* Pg.PgClient
      yield* QffectStoragePostgres.migrate()
      yield* pg`alter table qffect_schema_migrations drop column checksum`
      yield* pg`alter table qffect_schema_migrations drop column description`

      const error = yield* QffectStoragePostgres.validateSchema().pipe(Effect.flip)
      assert.include(error.message, 'predates checksum tracking')

      yield* QffectStoragePostgres.migrate()
      yield* QffectStoragePostgres.validateSchema()

      const ledger = yield* readLedger
      assert.deepStrictEqual(ledger, expectedLedger)
    }).pipe(Effect.provide(PgLayer)),
  )

  it.effect('migrate backfills versions recorded without a checksum', () =>
    Effect.gen(function* () {
      const pg = yield* Pg.PgClient
      yield* QffectStoragePostgres.migrate()
      yield* pg`update qffect_schema_migrations set checksum = null, description = null`

      const error = yield* QffectStoragePostgres.validateSchema().pipe(Effect.flip)
      assert.include(error.message, 'recorded without a checksum')

      yield* QffectStoragePostgres.migrate()
      yield* QffectStoragePostgres.validateSchema()

      const ledger = yield* readLedger
      assert.deepStrictEqual(ledger, expectedLedger)
    }).pipe(Effect.provide(PgLayer)),
  )

  it.effect('checksum drift fails both migrate and validateSchema', () =>
    Effect.gen(function* () {
      const pg = yield* Pg.PgClient
      yield* QffectStoragePostgres.migrate()
      yield* pg`update qffect_schema_migrations set checksum = 'someone-elses-ddl' where version = 1`

      const validationError = yield* QffectStoragePostgres.validateSchema().pipe(Effect.flip)
      assert.strictEqual(validationError.operation, 'validate schema')
      assert.include(validationError.message, 'does not match this qffect release')
      assert.include(validationError.message, 'someone-elses-ddl')
      assert.include(validationError.message, version1Checksum)

      const migrateError = yield* QffectStoragePostgres.migrate().pipe(Effect.flip)
      assert.strictEqual(migrateError.operation, 'migrate')
      assert.include(migrateError.message, 'does not match this qffect release')
    }).pipe(Effect.provide(PgLayer)),
  )

  it.effect('a ledger from a newer qffect fails both migrate and validateSchema', () =>
    Effect.gen(function* () {
      const pg = yield* Pg.PgClient
      yield* QffectStoragePostgres.migrate()
      yield* pg`insert into qffect_schema_migrations (version, checksum) values (999, 'from-the-future')`

      const validationError = yield* QffectStoragePostgres.validateSchema().pipe(Effect.flip)
      assert.include(validationError.message, 'version(s) 999')
      assert.include(validationError.message, 'upgrade this deployment')

      const migrateError = yield* QffectStoragePostgres.migrate().pipe(Effect.flip)
      assert.include(migrateError.message, 'version(s) 999')
    }).pipe(Effect.provide(PgLayer)),
  )

  it.effect('validateSchema probes required relations beyond the ledger', () =>
    Effect.gen(function* () {
      const pg = yield* Pg.PgClient
      yield* QffectStoragePostgres.migrate()
      yield* pg`drop index qffect_jobs_claim_lease_idx`

      const error = yield* QffectStoragePostgres.validateSchema().pipe(Effect.flip)
      assert.include(error.message, 'qffect_jobs_claim_lease_idx')

      // The matching artifact is idempotent, so re-applying it restores the
      // dropped relation without touching the rest of the schema.
      const [initial] = QffectStoragePostgres.migrations
      assertDefined(initial)
      yield* pg.unsafe(initial.sql)
      yield* QffectStoragePostgres.validateSchema()
    }).pipe(Effect.provide(PgLayer)),
  )

  it.effect('migrate heals relations dropped out of band by replaying the idempotent steps', () =>
    Effect.gen(function* () {
      const pg = yield* Pg.PgClient
      yield* QffectStoragePostgres.migrate()
      yield* pg`drop index qffect_jobs_claim_lease_idx`

      yield* QffectStoragePostgres.migrate()
      yield* QffectStoragePostgres.validateSchema()
    }).pipe(Effect.provide(PgLayer)),
  )

  it.effect('startup probe catches and heals a dropped qffect_queues control table (ADR-0028)', () =>
    Effect.gen(function* () {
      const pg = yield* Pg.PgClient
      yield* QffectStoragePostgres.migrate()
      yield* pg`drop table qffect_queues`

      // The ledger is intact, so validation flags the control table as a
      // missing required relation rather than a behind-schema ledger.
      const error = yield* QffectStoragePostgres.validateSchema().pipe(Effect.flip)
      assert.include(error.message, 'qffect_queues')

      // Replaying the idempotent steps restores it.
      yield* QffectStoragePostgres.migrate()
      yield* QffectStoragePostgres.validateSchema()
    }).pipe(Effect.provide(PgLayer)),
  )

  it.effect('SQL artifacts initialize a database that passes validation without migrate', () =>
    Effect.gen(function* () {
      yield* applyArtifacts
      yield* QffectStoragePostgres.validateSchema()

      const ledger = yield* readLedger
      assert.deepStrictEqual(ledger, expectedLedger)
    }).pipe(Effect.provide(PgLayer)),
  )

  it.effect('migration version 3 refuses to invent retry policy snapshots for live legacy records', () =>
    Effect.gen(function* () {
      const pg = yield* Pg.PgClient
      yield* applyLegacyArtifacts
      // A record enqueued by a pre-ADR-0019 release: only max_attempts and
      // the current due time exist; nothing says how its retries were timed.
      yield* pg`
        insert into qffect_jobs (job_id, job_name, queue_name, input, state, attempt, max_attempts, enqueued_at, run_at)
        values ('legacy-live', 'legacy.job', 'legacy-queue', '{}'::jsonb, 'queued', 1, 3, now(), now())
      `

      const error = yield* QffectStoragePostgres.migrate().pipe(Effect.flip)
      assert.strictEqual(error.operation, 'migrate')
      assert.include(error.message, 'retry policy snapshot')

      // The failed transaction left the legacy schema untouched: no version 3
      // ledger row, and the record is still there.
      const ledger = yield* readLedger
      assert.deepStrictEqual(
        ledger.map((row) => row.version),
        [1, 2],
      )

      // Settling the live record (draining) unblocks the same migration.
      yield* pg`update qffect_jobs set state = 'completed', completed_at = now() where job_id = 'legacy-live'`
      yield* QffectStoragePostgres.migrate()
      yield* QffectStoragePostgres.validateSchema()

      // The terminal legacy record keeps its null snapshot: terminal states
      // never transition again, so no policy data was invented for it.
      const rows = yield* pg<{ retry_policy: unknown }>`
        select retry_policy from qffect_jobs where job_id = 'legacy-live'
      `
      assert.deepStrictEqual(rows, [{ retry_policy: null }])
    }).pipe(Effect.provide(PgLayer)),
  )

  it.effect('migration version 3 backfilled legacy records and new enqueues satisfy the snapshot constraint', () =>
    Effect.gen(function* () {
      const pg = yield* Pg.PgClient
      yield* applyLegacyArtifacts
      yield* pg`
        insert into qffect_jobs (job_id, job_name, queue_name, input, state, attempt, max_attempts, enqueued_at, run_at)
        values ('legacy-backfilled', 'legacy.job', 'legacy-queue', '{}'::jsonb, 'queued', 1, 3, now(), now())
      `

      // An operator may keep live legacy records by backfilling an explicit
      // snapshot — preserving the old immediate-retry timing is their call,
      // recorded in data, not something the migration invents.
      yield* pg`alter table qffect_jobs add column if not exists retry_policy jsonb`
      yield* pg`update qffect_jobs set retry_policy = '{"attempts": 3}'::jsonb where job_id = 'legacy-backfilled'`
      yield* QffectStoragePostgres.migrate()

      // After the migration, the constraint rejects non-terminal rows written
      // without a snapshot — the single-write-path invariant now holds in the
      // database, not just in the adapter.
      const error = yield* pg`
        insert into qffect_jobs (job_id, job_name, queue_name, input, state, attempt, max_attempts, enqueued_at, run_at)
        values ('constraint-breaker', 'legacy.job', 'legacy-queue', '{}'::jsonb, 'queued', 1, 1, now(), now())
      `.pipe(Effect.flip)
      assertTrue(SqlError.isSqlError(error))
      assertInstanceOf(error.reason.cause, Error)
      assert.include(error.reason.cause.message, 'qffect_jobs_retry_policy_required')
    }).pipe(Effect.provide(PgLayer)),
  )

  it.effect('migration version 4 defaults legacy rows to priority 0 and interleaves them with prioritized rows', () =>
    Effect.gen(function* () {
      yield* Effect.gen(function* () {
        const pg = yield* Pg.PgClient
        yield* applyPrePriorityArtifacts
        // A record enqueued by a pre-ADR-0023 release: the priority column
        // does not exist yet, so its standing is defined by (run_at,
        // enqueued_at) alone.
        yield* pg`
          insert into qffect_jobs (job_id, job_name, queue_name, input, state, attempt, max_attempts, retry_policy, enqueued_at, run_at)
          values ('legacy-default', ${record.jobName}, ${record.queueName}, '{}'::jsonb, 'queued', 1, 1, '{"attempts": 1}'::jsonb, ${DateTime.toDateUtc(fixed)}, ${DateTime.toDateUtc(fixed)})
        `

        yield* QffectStoragePostgres.migrate()
        yield* QffectStoragePostgres.validateSchema()

        // The migrated default is historically exact: the legacy record keeps
        // exactly the standing it had, now spelled as priority 0.
        const migrated = yield* pg<{ priority: number }>`
          select priority from qffect_jobs where job_id = 'legacy-default'
        `
        assert.deepStrictEqual(migrated, [{ priority: 0 }])
      }).pipe(Effect.provide(PgLayer))

      // The storage layer is built only now, after the migration it validates.
      yield* Effect.gen(function* () {
        const later = DateTime.addDuration(fixed, '2 minutes')
        const storage = yield* QffectStorage
        const prioritized = (jobId: string, priority: number, at: DateTime.Utc): StoredJobRecord => ({
          ...record,
          jobId,
          priority,
          enqueuedAt: at,
          runAt: at,
        })
        // Despite becoming due two minutes after the legacy record, the
        // negative priority claims first; the positive one yields to the
        // legacy default.
        yield* storage.enqueueBatch({ records: [prioritized('priority-ahead', -1, later)] })
        yield* storage.enqueueBatch({ records: [prioritized('priority-behind', 1, fixed)] })

        const claimed = yield* storage.claimBatch({
          queues: [{ name: record.queueName, concurrency: 5 }],
          now: later,
          workerId: 'legacy-interleave-worker',
          leaseToken: 'lease-legacy-interleave',
          leaseExpiresAt: DateTime.addDuration(later, '1 minute'),
          maxCount: 5,
        })
        assert.deepStrictEqual(
          claimed.map((claimedRecord) => claimedRecord.jobId),
          ['priority-ahead', 'legacy-default', 'priority-behind'],
        )
        assert.deepStrictEqual(
          claimed.map((claimedRecord) => claimedRecord.priority),
          [-1, 0, 1],
        )
      }).pipe(Effect.provide(SharedClientStorageLayer))
    }),
  )

  it.effect('the layer with runMigrations disabled serves storage once external tooling applied the artifacts', () =>
    Effect.gen(function* () {
      yield* applyArtifacts.pipe(Effect.provide(PgLayer))

      const result = yield* enqueueThroughStorage.pipe(Effect.provide(NoMigrationsStorageLayer))
      assert.deepStrictEqual(result, { jobId: record.jobId, outcome: 'enqueued' })
    }),
  )

  it.effect('the layer with runMigrations disabled fails fast on an uninitialized database', () =>
    Effect.gen(function* () {
      const error = yield* enqueueThroughStorage.pipe(Effect.provide(NoMigrationsStorageLayer), Effect.flip)

      assert.instanceOf(error, QffectStorageError)
      // The precise validation failure must surface as-is from the layer,
      // not be re-wrapped into a generic layer-construction error.
      assert.strictEqual(error.operation, 'validate schema')
      assert.include(error.message, 'not initialized')
    }),
  )

  it.effect('the shared-client layer defaults to validating, so an uninitialized database fails fast with no DDL', () =>
    Effect.gen(function* () {
      const error = yield* enqueueThroughStorage.pipe(Effect.provide(SharedClientStorageLayer), Effect.flip)

      assert.instanceOf(error, QffectStorageError)
      assert.strictEqual(error.operation, 'validate schema')
      assert.include(error.message, 'not initialized')

      // Validation must leave the borrowed connection's database untouched.
      const pg = yield* Pg.PgClient
      const relations = yield* pg<{ table_name: string }>`
        select table_name from information_schema.tables
        where table_name in ('qffect_jobs', 'qffect_schema_migrations')
      `
      assert.deepStrictEqual(relations, [])
    }).pipe(Effect.provide(PgLayer)),
  )

  it.effect('the shared-client layer serves storage once the schema is owned elsewhere', () =>
    Effect.gen(function* () {
      yield* QffectStoragePostgres.migrate().pipe(Effect.provide(PgLayer))

      const result = yield* enqueueThroughStorage.pipe(Effect.provide(SharedClientStorageLayer))
      assert.deepStrictEqual(result, { jobId: record.jobId, outcome: 'enqueued' })
    }),
  )

  it.effect('the shared-client layer migrates an uninitialized database when explicitly asked to', () =>
    Effect.gen(function* () {
      const result = yield* enqueueThroughStorage.pipe(Effect.provide(SharedClientMigratingLayer))
      assert.deepStrictEqual(result, { jobId: record.jobId, outcome: 'enqueued' })

      const ledger = yield* readLedger.pipe(Effect.provide(PgLayer))
      assert.deepStrictEqual(ledger, expectedLedger)
    }),
  )
})
