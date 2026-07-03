import { createHash } from 'node:crypto'
import { sql, type SQL } from 'drizzle-orm'
import * as PgDrizzle from 'drizzle-orm/effect-postgres'
import * as SqlError from 'effect/unstable/sql/SqlError'
import { Cause, Effect, Predicate } from 'effect'
import { QffectStorageError } from '../errors'
import { catchStorageError } from './errors'
import { rawRows } from './rows'
import {
  ledgerBootstrapStatements,
  migrationLock,
  migrationSteps,
  qffectSchemaMigrations,
  requiredRelations,
  retryPolicyDrainSqlState,
  type PostgresMigrationStep,
} from './schema'

/**
 * One published schema migration, as plain SQL for external migration tooling.
 *
 * Each artifact is self-contained and idempotent: it bootstraps qffect's
 * migration ledger, applies the step's DDL, and records the version with its
 * checksum so the adapter can validate the schema at startup. Apply pending
 * versions in ascending order; re-running an applied artifact is harmless.
 */
export interface QffectPostgresMigration {
  readonly version: number
  readonly description: string
  readonly checksum: string
  readonly sql: string
}

const stepChecksum = (step: PostgresMigrationStep): string =>
  createHash('sha256').update(step.statements.join('\n')).digest('hex')

const quoteLiteral = (value: string): string => `'${value.replaceAll("'", "''")}'`

const renderArtifact = (step: PostgresMigrationStep, checksum: string): string => {
  const header = [
    `-- qffect PostgreSQL schema, migration version ${step.version}: ${step.description}.`,
    '-- Self-contained and idempotent; apply pending versions in ascending order.',
    "-- The final upsert records the version in qffect's migration ledger so the",
    '-- adapter can validate the schema at startup.',
    '--',
    '-- Every relation name is unqualified and resolves through search_path:',
    '-- apply this artifact under the same search_path the application role',
    '-- uses, or the adapter will not find the relations it creates.',
  ].join('\n')

  const recordApplied = [
    'insert into qffect_schema_migrations (version, checksum, description)',
    `values (${step.version}, ${quoteLiteral(checksum)}, ${quoteLiteral(step.description)})`,
    'on conflict (version) do update',
    'set checksum = excluded.checksum, description = excluded.description',
    'where qffect_schema_migrations.checksum is null',
  ].join('\n')

  const statements = [...ledgerBootstrapStatements, ...step.statements, recordApplied]
  return [header, ...statements.map((statement) => `${statement};`)].join('\n\n') + '\n'
}

/**
 * The adapter's schema migrations as plain SQL artifacts, ascending by version.
 * Hand them to external migration tooling when the application role must not
 * run DDL; `runMigrations: false` then validates the result at startup.
 */
export const migrations: readonly QffectPostgresMigration[] = migrationSteps.map((step) => {
  const checksum = stepChecksum(step)
  return {
    version: step.version,
    description: step.description,
    checksum,
    sql: renderArtifact(step, checksum),
  }
})

const artifactsHint =
  'Run QffectStoragePostgres.migrate() with a role that may run DDL, or apply the SQL artifacts ' +
  'in QffectStoragePostgres.migrations with your migration tooling.'

const validationError = (operation: string, message: string) => new QffectStorageError({ operation, message })

interface LedgerRow {
  readonly version: number
  readonly checksum: string | null
}

const failOnUnknownVersions = (operation: string, rows: readonly LedgerRow[]) => {
  const knownVersions = new Set(migrationSteps.map((step) => step.version))
  const unknown = rows.filter((row) => !knownVersions.has(row.version)).map((row) => row.version)
  return unknown.length === 0
    ? Effect.void
    : Effect.fail(
        validationError(
          operation,
          `PostgreSQL schema is ahead of this qffect release: the ledger records migration version(s) ` +
            `${unknown.join(', ')} that this release does not define. If the database was migrated by a ` +
            'newer qffect, upgrade this deployment to match.',
        ),
      )
}

const checksumMismatchError = (operation: string, step: PostgresMigrationStep, recorded: string) =>
  validationError(
    operation,
    `PostgreSQL schema migration version ${step.version} does not match this qffect release: the ledger ` +
      `records checksum "${recorded}" but this release expects "${stepChecksum(step)}". The schema was ` +
      'applied by a different qffect release or modified afterwards; align the database with this ' +
      "release's migration steps before starting the adapter.",
  )

type RelationProbeRow = {
  readonly present: boolean
}

const missingRelations = <E>(executeProbe: (probe: SQL) => Effect.Effect<readonly RelationProbeRow[], E>) =>
  Effect.gen(function* () {
    const missing: string[] = []
    for (const relation of requiredRelations) {
      const rows = rawRows(yield* executeProbe(sql`select to_regclass(${relation}) is not null as present`))
      if (rows[0]?.present !== true) {
        missing.push(relation)
      }
    }
    return missing
  })

const failOnMissingRelations = (operation: string, missing: readonly string[]) =>
  missing.length === 0
    ? Effect.void
    : Effect.fail(
        validationError(
          operation,
          `PostgreSQL schema ledger is complete, but required relation(s) are missing: ${missing.join(', ')}. ` +
            'Restore them by re-applying the matching SQL artifacts in QffectStoragePostgres.migrations ' +
            '(every statement is idempotent).',
        ),
      )

/**
 * The `SqlError`s carried by a failed database effect: the error itself, or —
 * for transaction wrappers that surface an Effect `Cause` (mirroring
 * `isRetryableStorageCause`) — the failures inside it.
 */
const sqlErrorsOf = (error: unknown): readonly SqlError.SqlError[] => {
  if (SqlError.isSqlError(error)) {
    return [error]
  }
  if (Predicate.hasProperty(error, 'cause') && Cause.isCause(error.cause)) {
    return error.cause.reasons
      .filter(Cause.isFailReason)
      .map((reason) => reason.error)
      .filter(SqlError.isSqlError)
  }
  return []
}

/**
 * The remediation text of a version-3 drain guard failure, or `undefined`
 * for every other error. Recognized by the custom SQLSTATE the checksummed
 * guard raises with — never by parsing message text — so `migrate` can
 * surface the guard's own message as a first-class validation error.
 */
const retryPolicyDrainIssue = (error: unknown): string | undefined => {
  for (const sqlError of sqlErrorsOf(error)) {
    const cause = sqlError.reason.cause
    if (
      typeof cause === 'object' &&
      cause !== null &&
      'code' in cause &&
      cause.code === retryPolicyDrainSqlState &&
      'message' in cause &&
      typeof cause.message === 'string'
    ) {
      return cause.message
    }
  }
  return undefined
}

const recordApplied = (step: PostgresMigrationStep) => sql`
  insert into qffect_schema_migrations (version, checksum, description)
  values (${step.version}, ${stepChecksum(step)}, ${step.description})
  on conflict (version) do update
  set checksum = excluded.checksum, description = excluded.description
  where qffect_schema_migrations.checksum is null
`

/**
 * Applies qffect's pending schema migrations inside a single transaction
 * guarded by a PostgreSQL advisory lock, then verifies the result: recorded
 * checksums must match this release's steps and every required relation must
 * exist. Versions applied by releases that predate checksum tracking are
 * adopted by backfilling their ledger rows, and relations lost out of band
 * (such as a dropped index) are healed by replaying the idempotent steps.
 */
export const migrate = Effect.fn('QffectStoragePostgres.migrate')(function* () {
  const db = yield* PgDrizzle.makeWithDefaults()
  yield* db
    .transaction((tx) =>
      Effect.gen(function* () {
        yield* tx.execute(migrationLock)
        for (const statement of ledgerBootstrapStatements) {
          yield* tx.execute(sql.raw(statement))
        }

        const appliedRows = yield* tx
          .select({ version: qffectSchemaMigrations.version, checksum: qffectSchemaMigrations.checksum })
          .from(qffectSchemaMigrations)
        yield* failOnUnknownVersions('migrate', appliedRows)

        const recordedChecksums = new Map(appliedRows.map((row) => [row.version, row.checksum]))
        for (const step of migrationSteps) {
          if (!recordedChecksums.has(step.version)) {
            for (const statement of step.statements) {
              yield* tx.execute(sql.raw(statement))
            }
            yield* tx.execute(recordApplied(step))
            continue
          }

          const recorded = recordedChecksums.get(step.version)
          if (recorded === null || recorded === undefined) {
            yield* tx.execute(recordApplied(step))
          } else if (recorded !== stepChecksum(step)) {
            return yield* checksumMismatchError('migrate', step, recorded)
          }
        }

        let missing = yield* missingRelations((probe) => tx.execute<RelationProbeRow>(probe))
        if (missing.length > 0) {
          // The ledger is fully verified at this point, so a missing relation
          // means out-of-band loss (for example a dropped index). Every step
          // statement is re-runnable by contract, so replay them to heal
          // instead of telling the operator to run the same DDL by hand.
          for (const step of migrationSteps) {
            for (const statement of step.statements) {
              yield* tx.execute(sql.raw(statement))
            }
          }
          missing = yield* missingRelations((probe) => tx.execute<RelationProbeRow>(probe))
        }
        yield* failOnMissingRelations('migrate', missing)
      }),
    )
    .pipe(
      Effect.catch((error) => {
        const drainIssue = retryPolicyDrainIssue(error)
        return drainIssue !== undefined ? Effect.fail(validationError('migrate', drainIssue)) : Effect.fail(error)
      }),
      catchStorageError('migrate'),
    )
})

/**
 * Verifies, without running any DDL, that the connected database matches this
 * qffect release: the migration ledger exists, records every step with the
 * expected checksum and nothing this release does not define, and every
 * required relation is present. Fails with a `QffectStorageError` naming the
 * first divergence and how to fix it.
 */
export const validateSchema = Effect.fn('QffectStoragePostgres.validateSchema')(function* () {
  const db = yield* PgDrizzle.makeWithDefaults()
  yield* Effect.gen(function* () {
    const ledgerProbe = rawRows(
      yield* db.execute<RelationProbeRow>(sql`select to_regclass('qffect_schema_migrations') is not null as present`),
    )
    if (ledgerProbe[0]?.present !== true) {
      return yield* Effect.fail(
        validationError(
          'validate schema',
          'PostgreSQL schema is not initialized: relation "qffect_schema_migrations" does not exist. ' + artifactsHint,
        ),
      )
    }

    const checksumColumnProbe = rawRows(
      yield* db.execute<RelationProbeRow>(
        sql`
          select exists (
            select 1
            from pg_attribute
            where attrelid = to_regclass('qffect_schema_migrations')
              and attname = 'checksum'
              and not attisdropped
          ) as present
        `,
      ),
    )
    if (checksumColumnProbe[0]?.present !== true) {
      return yield* Effect.fail(
        validationError(
          'validate schema',
          'PostgreSQL schema was initialized by a qffect release that predates checksum tracking: ' +
            '"qffect_schema_migrations" has no "checksum" column. ' +
            artifactsHint,
        ),
      )
    }

    const appliedRows = yield* db
      .select({ version: qffectSchemaMigrations.version, checksum: qffectSchemaMigrations.checksum })
      .from(qffectSchemaMigrations)
    yield* failOnUnknownVersions('validate schema', appliedRows)

    const recordedChecksums = new Map(appliedRows.map((row) => [row.version, row.checksum]))
    for (const step of migrationSteps) {
      if (!recordedChecksums.has(step.version)) {
        return yield* Effect.fail(
          validationError(
            'validate schema',
            `PostgreSQL schema is behind this qffect release: migration version ${step.version} ` +
              `(${step.description}) has not been applied. ` +
              artifactsHint,
          ),
        )
      }

      const recorded = recordedChecksums.get(step.version)
      if (recorded === null || recorded === undefined) {
        return yield* Effect.fail(
          validationError(
            'validate schema',
            `PostgreSQL schema migration version ${step.version} is recorded without a checksum ` +
              '(applied by an earlier qffect release). ' +
              artifactsHint,
          ),
        )
      }
      if (recorded !== stepChecksum(step)) {
        return yield* Effect.fail(checksumMismatchError('validate schema', step, recorded))
      }
    }

    const missing = yield* missingRelations((probe) => db.execute<RelationProbeRow>(probe))
    yield* failOnMissingRelations('validate schema', missing)
  }).pipe(catchStorageError('validate schema'))
})
