import { Effect } from 'effect'
import { QffectStorageError } from '../errors'
import type { JobId } from '../model'
import type { ClaimTransitionResult } from '../storage'

export const sanitizeStorageCause = (cause: unknown): unknown => {
  if (cause instanceof Error) {
    return { name: cause.name }
  }
  if (cause === null || typeof cause === 'string' || typeof cause === 'number' || typeof cause === 'boolean') {
    return cause
  }
  if (typeof cause === 'object') {
    return { type: Object.getPrototypeOf(cause)?.constructor?.name ?? 'Object' }
  }
  return String(cause)
}

export const toStorageError = (operation: string) => (cause: unknown) =>
  new QffectStorageError({
    cause: sanitizeStorageCause(cause),
    operation,
    message: `PostgreSQL storage operation failed: ${operation}`,
  })

export const catchStorageError =
  (operation: string) =>
  <A, E, R>(self: Effect.Effect<A, E, R>): Effect.Effect<A, QffectStorageError, R> =>
    self.pipe(
      Effect.catch((error: E) =>
        error instanceof QffectStorageError ? Effect.fail(error) : Effect.fail(toStorageError(operation)(error)),
      ),
    )

export const transitionResult = (
  _operation: string,
  _jobId: JobId,
  rows: readonly unknown[],
): Effect.Effect<ClaimTransitionResult> => Effect.succeed(rows.length === 1 ? 'applied' : 'stale')
