import * as Pg from '@effect/sql-pg/PgClient'
import { assert, beforeEach, describe, it } from '@effect/vitest'
import { assertDefined } from '@effect/vitest/utils'
import { DateTime, Effect, Layer, Redacted } from 'effect'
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

const expectedLedger = [
  { version: 1, checksum: version1Checksum, description: version1Description },
  { version: 2, checksum: version2Checksum, description: version2Description },
]

const dropSchema = Effect.gen(function* () {
  const pg = yield* Pg.PgClient
  yield* pg`drop table if exists qffect_jobs`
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
  enqueuedAt: fixed,
  runAt: fixed,
}

const enqueueThroughStorage = Effect.gen(function* () {
  const storage = yield* QffectStorage
  return yield* storage.enqueue({ record })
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
