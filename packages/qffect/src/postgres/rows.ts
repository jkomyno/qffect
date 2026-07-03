import { sql } from 'drizzle-orm'
import { DateTime, Effect, Schema } from 'effect'
import { QffectStorageError } from '../errors'
import type { JobFailure, JobProgressUpdate } from '../model'
import { ResolvedRetryPolicy } from '../retry'
import type { ClaimedJobRecord, StoredJobRecord } from '../storage'
import { toStorageError } from './errors'
import { jobStates } from './schema'

export const PersistedFailure = Schema.Union([
  Schema.Struct({
    kind: Schema.Literal('expected'),
    message: Schema.String,
    error: Schema.Json,
  }),
  Schema.Struct({
    kind: Schema.Literal('defect'),
    message: Schema.String,
    defect: Schema.Json,
  }),
  Schema.Struct({
    kind: Schema.Literal('interrupted'),
    message: Schema.String,
  }),
])

export const PersistedProgress = Schema.Struct({
  message: Schema.optionalKey(Schema.String),
  current: Schema.optionalKey(Schema.Number),
  total: Schema.optionalKey(Schema.Number),
  percent: Schema.optionalKey(Schema.Number),
})

const JobRow = Schema.Struct({
  jobId: Schema.String,
  jobName: Schema.String,
  queueName: Schema.String,
  input: Schema.Json,
  state: Schema.Literals(jobStates),
  attempt: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  maxAttempts: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  // Only claimable (non-terminal) rows are decoded, and migration version 3
  // requires the snapshot on every one of them — a null here is data loss,
  // not a legacy row, so it fails the decode loudly.
  retryPolicy: ResolvedRetryPolicy,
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

const decodeRow = Schema.decodeUnknownEffect(JobRow)
const decodeJson = Schema.decodeUnknownEffect(Schema.Json)
const decodePersistedFailure = Schema.decodeUnknownEffect(PersistedFailure)
const decodePersistedProgress = Schema.decodeUnknownEffect(PersistedProgress)
const decodeRetryPolicy = Schema.decodeUnknownEffect(ResolvedRetryPolicy)

export const toDbDate = DateTime.toDateUtc

// Drizzle rc4 raw `execute` returns the driver result; prior builds returned rows.
type RawRowsResult<TRow> = readonly TRow[] | { readonly rows: readonly TRow[] }

const hasRawRows = <TRow>(result: RawRowsResult<TRow>): result is { readonly rows: readonly TRow[] } =>
  !Array.isArray(result)

export const rawRows = <TRow>(result: RawRowsResult<TRow>): readonly TRow[] =>
  hasRawRows(result) ? result.rows : result

export const decodeClaimedJob = Effect.fn('QffectStoragePostgres.decodeClaimedJob')(function* (
  row: unknown,
): Effect.fn.Return<ClaimedJobRecord, QffectStorageError> {
  const decoded = yield* decodeRow(row).pipe(Effect.mapError((cause) => toStorageError('decode claimed row', cause)))
  const record = normalizeRow(decoded)
  if (
    record.state !== 'running' ||
    record.workerId === undefined ||
    record.leaseToken === undefined ||
    record.leaseExpiresAt === undefined ||
    record.lastHeartbeatAt === undefined
  ) {
    return yield* new QffectStorageError({
      operation: 'decode claimed row',
      message: `Claimed job ${record.jobId} is missing lease metadata`,
    })
  }
  return {
    ...record,
    state: 'running',
    workerId: record.workerId,
    leaseToken: record.leaseToken,
    leaseExpiresAt: record.leaseExpiresAt,
    lastHeartbeatAt: record.lastHeartbeatAt,
  }
})

const normalizeRow = (row: typeof JobRow.Type): StoredJobRecord => ({
  jobId: row.jobId,
  jobName: row.jobName,
  queueName: row.queueName,
  input: row.input,
  state: row.state,
  attempt: row.attempt,
  maxAttempts: row.maxAttempts,
  retryPolicy: row.retryPolicy,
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

export const toInsert = Effect.fn('QffectStoragePostgres.toInsert')(function* (record: StoredJobRecord) {
  const input = yield* decodeJson(record.input).pipe(Effect.mapError((cause) => toStorageError('encode input', cause)))
  // Re-validating the snapshot at the persistence boundary keeps the stored
  // value Schema-true even when the record was assembled outside the runtime
  // (e.g. a hand-built reference override or a custom enqueue path).
  const retryPolicy = yield* decodeRetryPolicy(record.retryPolicy).pipe(
    Effect.mapError((cause) => toStorageError('encode retry policy', cause)),
  )
  return {
    jobId: record.jobId,
    jobName: record.jobName,
    queueName: record.queueName,
    input: input === null ? sql`'null'::jsonb` : input,
    state: record.state,
    attempt: record.attempt,
    maxAttempts: record.maxAttempts,
    retryPolicy,
    priority: record.priority,
    enqueuedAt: toDbDate(record.enqueuedAt),
    runAt: toDbDate(record.runAt),
    idempotencyKey: record.idempotencyKey ?? null,
    progress: record.progress === undefined ? null : yield* toStoredProgress(record.progress),
    progressUpdatedAt: record.progress === undefined ? null : toDbDate(record.progress.updatedAt),
  }
})

export const toStoredProgress = Effect.fn('QffectStoragePostgres.toStoredProgress')(function* (
  progress: JobProgressUpdate,
) {
  return yield* decodePersistedProgress(progress).pipe(
    Effect.mapError((cause) => toStorageError('encode progress', cause)),
  )
})

export const toStoredFailure = Effect.fn('QffectStoragePostgres.toStoredFailure')(function* (failure: JobFailure) {
  switch (failure.kind) {
    case 'expected':
      return yield* decodePersistedFailure({
        kind: 'expected' as const,
        message: failure.message,
        error: jsonSafe(failure.error),
      }).pipe(Effect.mapError((cause) => toStorageError('encode failure', cause)))
    case 'defect':
      return yield* decodePersistedFailure({
        kind: 'defect' as const,
        message: failure.message,
        defect: jsonSafe(failure.defect),
      }).pipe(Effect.mapError((cause) => toStorageError('encode failure', cause)))
    case 'interrupted':
      return { kind: 'interrupted' as const, message: failure.message }
  }
})

const jsonSafe = (value: unknown): Schema.Json => {
  const stack = new WeakSet<object>()
  const convert = (input: unknown): Schema.Json => {
    if (input === null || typeof input === 'string' || typeof input === 'number' || typeof input === 'boolean') {
      return input
    }
    if (Array.isArray(input)) {
      if (stack.has(input)) {
        return '[Circular]'
      }
      stack.add(input)
      const converted = input.map(convert)
      stack.delete(input)
      return converted
    }
    if (input instanceof Error) {
      if (stack.has(input)) {
        return '[Circular]'
      }
      stack.add(input)
      const fields = Object.fromEntries(
        Object.entries(input as unknown as Record<string, unknown>)
          .filter(([key]) => key !== 'cause')
          .map(([key, entry]) => [key, convert(entry)]),
      )
      const converted = {
        name: input.name,
        message: input.message,
        ...fields,
        ...(input.cause !== undefined ? { cause: convert(input.cause) } : undefined),
      }
      stack.delete(input)
      return converted
    }
    if (typeof input === 'object') {
      if (stack.has(input)) {
        return '[Circular]'
      }
      stack.add(input)
      const converted = Object.fromEntries(
        Object.entries(input as Record<string, unknown>).map(([key, entry]) => [key, convert(entry)]),
      )
      stack.delete(input)
      return converted
    }
    return String(input)
  }
  return convert(value)
}
