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

const version1Checksum = '32aed1e6d9a45c09eabfe05280e66ef78b6d1d0afecda9a0666f284e77c1f0b7'
const version1Description =
  'create the qffect baseline schema: job and queue-control tables, claim, idempotency, retention, and inspection indexes'

const expectedLedger = [{ version: 1, checksum: version1Checksum, description: version1Description }]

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

  it.effect('baseline schema enforces retry snapshots and pinned ordering collations', () =>
    Effect.gen(function* () {
      const pg = yield* Pg.PgClient
      yield* QffectStoragePostgres.migrate()

      const insertError = yield* pg`
        insert into qffect_jobs (job_id, job_name, queue_name, input, state, attempt, max_attempts, enqueued_at, run_at)
        values ('constraint-breaker', 'baseline.job', 'baseline-queue', '{}'::jsonb, 'queued', 1, 1, now(), now())
      `.pipe(Effect.flip)
      assertTrue(SqlError.isSqlError(insertError))
      assertInstanceOf(insertError.reason.cause, Error)
      assert.include(insertError.reason.cause.message, 'qffect_jobs_retry_policy_required')

      const collations = yield* pg<{ columnName: string; collationName: string | null }>`
        select column_name as "columnName", collation_name as "collationName"
        from information_schema.columns
        where table_name = 'qffect_jobs'
          and column_name in ('job_id', 'queue_name')
        order by column_name
      `
      assert.deepStrictEqual(collations, [
        { columnName: 'job_id', collationName: 'C' },
        { columnName: 'queue_name', collationName: 'C' },
      ])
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
