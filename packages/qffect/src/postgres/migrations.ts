import * as PgDrizzle from 'drizzle-orm/effect-postgres'
import { Effect } from 'effect'
import { QffectStorageError } from '../errors'
import { toStorageError } from './errors'
import {
  createMigrationTable,
  markMigrationApplied,
  migrationLock,
  migrationSteps,
  qffectSchemaMigrations,
  schemaDriftChecks,
} from './schema'

export const migrate = Effect.fn('QffectStoragePostgres.migrate')(function* () {
  const db = yield* PgDrizzle.makeWithDefaults()
  yield* db
    .transaction((tx) =>
      Effect.gen(function* () {
        yield* tx.execute(migrationLock)
        yield* tx.execute(createMigrationTable)

        const appliedRows = yield* tx.select({ version: qffectSchemaMigrations.version }).from(qffectSchemaMigrations)
        const appliedVersions = new Set(appliedRows.map((row) => row.version))

        for (const migration of migrationSteps) {
          if (appliedVersions.has(migration.version)) {
            continue
          }

          for (const statement of migration.statements) {
            yield* tx.execute(statement)
          }
          yield* tx.execute(markMigrationApplied(migration.version))
        }

        for (const driftCheck of schemaDriftChecks) {
          const rows = yield* tx.execute<{ exists: number }>(driftCheck)
          if (rows.length === 0) {
            return yield* new QffectStorageError({
              operation: 'migrate',
              message: 'PostgreSQL schema drift detected',
            })
          }
        }
      }),
    )
    .pipe(
      Effect.catch((error) =>
        error instanceof QffectStorageError ? Effect.fail(error) : Effect.fail(toStorageError('migrate')(error)),
      ),
    )
})
