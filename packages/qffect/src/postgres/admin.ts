import { and, desc, eq, gt, inArray, lte, sql, type SQL } from 'drizzle-orm'
import type * as Pg from '@effect/sql-pg/PgClient'
import * as PgDrizzle from 'drizzle-orm/effect-postgres'
import { DateTime, Effect, Schema } from 'effect'
import { QffectStorageError } from '../errors'
import { QffectIdGenerator, type JobId } from '../id-generator'
import type { JobFailure, JobProgressUpdate } from '../model'
import { ResolvedRetryPolicy } from '../retry'
import type { StoredJobRecord, StoredJobState } from '../storage'
import { catchStorageError, toStorageError } from './errors'
import { validateSchema } from './migrations'
import { PersistedFailure, PersistedProgress, rawRows, toInsert } from './rows'
import { jobStates, migrationSteps, qffectJobs, qffectSchemaMigrations } from './schema'

export interface QffectPostgresInspectJobsOptions {
  readonly queueNames?: readonly string[]
  readonly jobNames?: readonly string[]
  readonly states?: readonly StoredJobState[]
  readonly limit?: number
}

export interface QffectPostgresInspectedJob extends Omit<StoredJobRecord, 'retryPolicy'> {
  /**
   * Present for every non-terminal row and for terminal rows written after the
   * retry-policy migration. Legacy terminal rows may not have a snapshot.
   */
  readonly retryPolicy?: ResolvedRetryPolicy
}

export interface QffectPostgresSchemaStatus {
  readonly schemaStatus: 'ok' | 'warning'
  readonly migrationVersion: number
  readonly latestKnownMigrationVersion: number
  readonly message?: string
}

export interface QffectPostgresInspectThroughputOptions {
  /** End of the window. Defaults to the current time. */
  readonly now?: DateTime.Utc
  /** Trailing window length in seconds. Defaults to 60, clamped to [1, 86400]. */
  readonly windowSeconds?: number
}

export interface QffectPostgresThroughput {
  /** Counts are returned as JavaScript safe integers; oversized counts fail instead of truncating. */
  readonly windowSeconds: number
  readonly completed: number
  readonly failed: number
}

export type QffectPostgresReplayTerminalJobResult =
  | {
      readonly outcome: 'replayed'
      readonly sourceJobId: JobId
      readonly jobId: JobId
    }
  | {
      readonly outcome: 'not-found' | 'not-terminal' | 'missing-retry-policy'
      readonly sourceJobId: JobId
    }

export type QffectPostgresDeleteTerminalJobResult =
  | {
      readonly outcome: 'deleted'
      readonly jobId: JobId
      readonly state: 'completed' | 'failed'
    }
  | {
      readonly outcome: 'not-found' | 'not-terminal'
      readonly jobId: JobId
    }

export interface QffectPostgresReplayTerminalJobOptions {
  readonly jobId: JobId
  readonly now?: DateTime.Utc
  readonly newJobId?: JobId
}

export interface QffectPostgresDeleteTerminalJobOptions {
  readonly jobId: JobId
}

const AdminJobRow = Schema.Struct({
  jobId: Schema.String,
  jobName: Schema.String,
  queueName: Schema.String,
  input: Schema.Json,
  state: Schema.Literals(jobStates),
  attempt: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  maxAttempts: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  retryPolicy: Schema.NullOr(ResolvedRetryPolicy),
  priority: Schema.Int,
  enqueuedAt: Schema.DateTimeUtcFromDate,
  runAt: Schema.DateTimeUtcFromDate,
  completedAt: Schema.NullOr(Schema.DateTimeUtcFromDate),
  failedAt: Schema.NullOr(Schema.DateTimeUtcFromDate),
  idempotencyKey: Schema.NullOr(Schema.String),
  failure: Schema.NullOr(PersistedFailure),
  progress: Schema.NullOr(PersistedProgress),
  progressUpdatedAt: Schema.NullOr(Schema.DateTimeUtcFromDate),
  workerId: Schema.NullOr(Schema.String),
  leaseToken: Schema.NullOr(Schema.String),
  leaseExpiresAt: Schema.NullOr(Schema.DateTimeUtcFromDate),
  lastHeartbeatAt: Schema.NullOr(Schema.DateTimeUtcFromDate),
})

type AdminJobRow = typeof AdminJobRow.Type

const decodeAdminJobRow = Schema.decodeUnknownEffect(AdminJobRow)

const latestKnownMigrationVersion = (): number => migrationSteps.at(-1)?.version ?? 0

const jobSelection = {
  jobId: qffectJobs.jobId,
  jobName: qffectJobs.jobName,
  queueName: qffectJobs.queueName,
  input: qffectJobs.input,
  state: qffectJobs.state,
  attempt: qffectJobs.attempt,
  maxAttempts: qffectJobs.maxAttempts,
  retryPolicy: qffectJobs.retryPolicy,
  priority: qffectJobs.priority,
  enqueuedAt: qffectJobs.enqueuedAt,
  runAt: qffectJobs.runAt,
  completedAt: qffectJobs.completedAt,
  failedAt: qffectJobs.failedAt,
  idempotencyKey: qffectJobs.idempotencyKey,
  failure: qffectJobs.failure,
  progress: qffectJobs.progress,
  progressUpdatedAt: qffectJobs.progressUpdatedAt,
  workerId: qffectJobs.workerId,
  leaseToken: qffectJobs.leaseToken,
  leaseExpiresAt: qffectJobs.leaseExpiresAt,
  lastHeartbeatAt: qffectJobs.lastHeartbeatAt,
} as const

const normalizeAdminRow = (row: AdminJobRow): QffectPostgresInspectedJob => ({
  jobId: row.jobId,
  jobName: row.jobName,
  queueName: row.queueName,
  input: row.input,
  state: row.state,
  attempt: row.attempt,
  maxAttempts: row.maxAttempts,
  ...(row.retryPolicy !== null ? { retryPolicy: row.retryPolicy } : undefined),
  priority: row.priority,
  enqueuedAt: row.enqueuedAt,
  runAt: row.runAt,
  ...(row.idempotencyKey !== null ? { idempotencyKey: row.idempotencyKey } : undefined),
  ...(row.failure !== null ? { failure: row.failure as JobFailure } : undefined),
  ...(row.completedAt !== null ? { completedAt: row.completedAt } : undefined),
  ...(row.failedAt !== null ? { failedAt: row.failedAt } : undefined),
  ...(row.progress !== null && row.progressUpdatedAt !== null
    ? { progress: { ...(row.progress as JobProgressUpdate), updatedAt: row.progressUpdatedAt } }
    : undefined),
  ...(row.workerId !== null ? { workerId: row.workerId } : undefined),
  ...(row.leaseToken !== null ? { leaseToken: row.leaseToken } : undefined),
  ...(row.leaseExpiresAt !== null ? { leaseExpiresAt: row.leaseExpiresAt } : undefined),
  ...(row.lastHeartbeatAt !== null ? { lastHeartbeatAt: row.lastHeartbeatAt } : undefined),
})

const decodeAdminJob = Effect.fn('QffectStoragePostgres.decodeAdminJob')(function* (row: unknown) {
  const decoded = yield* decodeAdminJobRow(row).pipe(
    Effect.mapError((cause) => toStorageError('decode inspected job row', cause)),
  )
  return normalizeAdminRow(decoded)
})

const inspectWhere = (options: QffectPostgresInspectJobsOptions): SQL | undefined => {
  const filters: SQL[] = []
  if (options.queueNames !== undefined) {
    filters.push(options.queueNames.length === 0 ? sql`false` : inArray(qffectJobs.queueName, [...options.queueNames]))
  }
  if (options.jobNames !== undefined) {
    filters.push(options.jobNames.length === 0 ? sql`false` : inArray(qffectJobs.jobName, [...options.jobNames]))
  }
  if (options.states !== undefined) {
    filters.push(options.states.length === 0 ? sql`false` : inArray(qffectJobs.state, [...options.states]))
  }
  return filters.length === 0 ? undefined : and(...filters)
}

const boundedLimit = (limit: number | undefined): number => {
  if (limit === undefined) {
    return 2_000
  }
  if (!Number.isInteger(limit) || limit < 1 || limit > 10_000) {
    return 2_000
  }
  return limit
}

const defaultThroughputWindowSeconds = 60

const boundedWindowSeconds = (windowSeconds: number | undefined): number => {
  if (windowSeconds === undefined) {
    return defaultThroughputWindowSeconds
  }
  if (!Number.isFinite(windowSeconds)) {
    return defaultThroughputWindowSeconds
  }
  return Math.min(Math.max(Math.trunc(windowSeconds), 1), 86_400)
}

const maxSafeCount = BigInt(Number.MAX_SAFE_INTEGER)

const countTextToNumber = (value: string | undefined, operation: string): Effect.Effect<number, QffectStorageError> => {
  const text = value ?? '0'
  if (!/^\d+$/.test(text)) {
    return Effect.fail(toStorageError(operation, text))
  }
  const count = BigInt(text)
  if (count > maxSafeCount) {
    return Effect.fail(
      new QffectStorageError({
        cause: new RangeError(`${operation} returned ${text}, which exceeds Number.MAX_SAFE_INTEGER`),
        operation,
        message: `PostgreSQL storage operation failed: ${operation} count exceeds the JavaScript safe integer range`,
      }),
    )
  }
  return Effect.succeed(Number(count))
}

const terminalState = (state: StoredJobState): state is 'completed' | 'failed' =>
  state === 'completed' || state === 'failed'

export const inspectJobs = Effect.fn('QffectStoragePostgres.inspectJobs')(function* (
  options: QffectPostgresInspectJobsOptions = {},
): Effect.fn.Return<readonly QffectPostgresInspectedJob[], QffectStorageError, Pg.PgClient> {
  const db = yield* PgDrizzle.makeWithDefaults()
  const rows = yield* db
    .select(jobSelection)
    .from(qffectJobs)
    .where(inspectWhere(options))
    .orderBy(desc(qffectJobs.enqueuedAt), desc(qffectJobs.jobId))
    .limit(boundedLimit(options.limit))
    .pipe(catchStorageError('inspect jobs'))

  return yield* Effect.forEach(rows, decodeAdminJob)
})

export const inspectThroughput = Effect.fn('QffectStoragePostgres.inspectThroughput')(function* (
  options: QffectPostgresInspectThroughputOptions = {},
): Effect.fn.Return<QffectPostgresThroughput, QffectStorageError, Pg.PgClient> {
  const db = yield* PgDrizzle.makeWithDefaults()
  const now = options.now ?? (yield* DateTime.now)
  const windowSeconds = boundedWindowSeconds(options.windowSeconds)
  const cutoff = new Date(DateTime.toEpochMillis(now) - windowSeconds * 1_000)
  const nowDate = DateTime.toDateUtc(now)

  // Two single-state range counts so each uses its partial settle-timestamp
  // index (qffect_jobs_completed_retention_idx / _failed_retention_idx). The
  // database count stays exact as text, then is range-checked before returning a
  // JavaScript number.
  const countSettled = (state: 'completed' | 'failed', column: typeof qffectJobs.completedAt, operation: string) =>
    db
      .select({ value: sql<string>`count(*)::text` })
      .from(qffectJobs)
      .where(and(eq(qffectJobs.state, state), gt(column, cutoff), lte(column, nowDate)))
      .pipe(catchStorageError(operation))

  const [completed, failed] = yield* Effect.all([
    countSettled('completed', qffectJobs.completedAt, 'inspect throughput completed'),
    countSettled('failed', qffectJobs.failedAt, 'inspect throughput failed'),
  ])

  return {
    windowSeconds,
    completed: yield* countTextToNumber(completed[0]?.value, 'inspect throughput completed count'),
    failed: yield* countTextToNumber(failed[0]?.value, 'inspect throughput failed count'),
  }
})

export const inspectSchemaStatus = Effect.fn('QffectStoragePostgres.inspectSchemaStatus')(
  function* (): Effect.fn.Return<QffectPostgresSchemaStatus, QffectStorageError, Pg.PgClient> {
    const db = yield* PgDrizzle.makeWithDefaults()
    const latestKnown = latestKnownMigrationVersion()
    const ledgerProbe = rawRows(
      yield* db
        .execute<{ readonly present: boolean }>(
          sql`select to_regclass('qffect_schema_migrations') is not null as present`,
        )
        .pipe(catchStorageError('inspect schema status')),
    )

    if (ledgerProbe[0]?.present !== true) {
      return {
        schemaStatus: 'warning',
        migrationVersion: 0,
        latestKnownMigrationVersion: latestKnown,
        message: 'PostgreSQL schema is not initialized: relation "qffect_schema_migrations" does not exist.',
      }
    }

    const ledgerRows = yield* db
      .select({ version: qffectSchemaMigrations.version })
      .from(qffectSchemaMigrations)
      .pipe(catchStorageError('inspect schema ledger'))
    const migrationVersion = ledgerRows.reduce((highest, row) => Math.max(highest, row.version), 0)
    const validationMessage = yield* validateSchema().pipe(
      Effect.as(undefined),
      Effect.catch((error) => Effect.succeed(error.message)),
    )

    return {
      schemaStatus: validationMessage === undefined ? 'ok' : 'warning',
      migrationVersion,
      latestKnownMigrationVersion: latestKnown,
      ...(validationMessage !== undefined ? { message: validationMessage } : undefined),
    }
  },
)

export const replayTerminalJob = Effect.fn('QffectStoragePostgres.replayTerminalJob')(function* (
  options: QffectPostgresReplayTerminalJobOptions,
): Effect.fn.Return<QffectPostgresReplayTerminalJobResult, QffectStorageError, Pg.PgClient | QffectIdGenerator> {
  const db = yield* PgDrizzle.makeWithDefaults()
  const makeJobId = yield* QffectIdGenerator
  const now = options.now ?? (yield* DateTime.now)
  const newJobId = options.newJobId ?? (yield* makeJobId())

  return yield* db
    .transaction((tx) =>
      Effect.gen(function* () {
        const [row] = yield* tx
          .select(jobSelection)
          .from(qffectJobs)
          .where(eq(qffectJobs.jobId, options.jobId))
          .limit(1)

        if (row === undefined) {
          return { outcome: 'not-found' as const, sourceJobId: options.jobId }
        }

        const inspected = yield* decodeAdminJob(row)
        if (!terminalState(inspected.state)) {
          return { outcome: 'not-terminal' as const, sourceJobId: options.jobId }
        }
        if (inspected.retryPolicy === undefined) {
          return { outcome: 'missing-retry-policy' as const, sourceJobId: options.jobId }
        }

        const replayedRecord: StoredJobRecord = {
          jobId: newJobId,
          jobName: inspected.jobName,
          queueName: inspected.queueName,
          input: inspected.input,
          state: 'queued',
          attempt: 1,
          maxAttempts: inspected.maxAttempts,
          retryPolicy: inspected.retryPolicy,
          priority: inspected.priority,
          enqueuedAt: now,
          runAt: now,
        }
        const inserted = yield* tx
          .insert(qffectJobs)
          .values(yield* toInsert(replayedRecord))
          .returning({ jobId: qffectJobs.jobId })

        if (inserted[0]?.jobId !== newJobId) {
          return yield* new QffectStorageError({
            operation: 'replay terminal job',
            message: `PostgreSQL replay did not create job ${newJobId}`,
          })
        }

        return { outcome: 'replayed' as const, sourceJobId: options.jobId, jobId: newJobId }
      }),
    )
    .pipe(catchStorageError('replay terminal job'))
})

export const deleteTerminalJob = Effect.fn('QffectStoragePostgres.deleteTerminalJob')(function* (
  options: QffectPostgresDeleteTerminalJobOptions,
): Effect.fn.Return<QffectPostgresDeleteTerminalJobResult, QffectStorageError, Pg.PgClient> {
  const db = yield* PgDrizzle.makeWithDefaults()
  return yield* db
    .transaction((tx) =>
      Effect.gen(function* () {
        const [row] = yield* tx
          .select({ jobId: qffectJobs.jobId, state: qffectJobs.state })
          .from(qffectJobs)
          .where(eq(qffectJobs.jobId, options.jobId))
          .limit(1)

        if (row === undefined) {
          return { outcome: 'not-found' as const, jobId: options.jobId }
        }
        if (!terminalState(row.state)) {
          return { outcome: 'not-terminal' as const, jobId: options.jobId }
        }

        const deleted = yield* tx
          .delete(qffectJobs)
          .where(and(eq(qffectJobs.jobId, options.jobId), inArray(qffectJobs.state, ['completed', 'failed'])))
          .returning({ jobId: qffectJobs.jobId, state: qffectJobs.state })

        const [deletedRow] = deleted
        if (deletedRow === undefined || !terminalState(deletedRow.state)) {
          return { outcome: 'not-found' as const, jobId: options.jobId }
        }
        return { outcome: 'deleted' as const, jobId: deletedRow.jobId, state: deletedRow.state }
      }),
    )
    .pipe(catchStorageError('delete terminal job'))
})
