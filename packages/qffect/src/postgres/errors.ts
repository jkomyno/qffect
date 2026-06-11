import { Effect } from 'effect'
import { QffectStorageError } from '../errors'
import type { JobId } from '../model'
import type { ClaimTransitionResult } from '../storage'

export const toStorageError = (operation: string) => (cause: unknown) =>
  new QffectStorageError({
    cause,
    operation,
    message: `PostgreSQL storage operation failed: ${operation}`,
  })

export const transitionResult = (
  _operation: string,
  _jobId: JobId,
  rows: readonly unknown[],
): Effect.Effect<ClaimTransitionResult> => Effect.succeed(rows.length === 1 ? 'applied' : 'stale')
