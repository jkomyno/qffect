import { DateTime, Effect } from 'effect'
import { QffectStorageError, UnknownQueueNameError } from './errors'
import { QffectStorage } from './storage'
import type { QffectStorageService, QueueSnapshot, QueueSnapshotSelector } from './storage'

export interface QueueOperationOptions {
  /**
   * Skip storage-trace validation so a queue can be paused before it has any
   * stored records. Empty or whitespace-only names are still rejected.
   */
  readonly allowUnknown?: boolean
}

export const pauseQueue = Effect.fn('Qffect.pauseQueueByName')(function* (
  queueName: string,
  options: QueueOperationOptions = {},
): Effect.fn.Return<void, UnknownQueueNameError | QffectStorageError, QffectStorage> {
  yield* validateQueueName(queueName)
  const storage = yield* QffectStorage
  const now = yield* DateTime.now
  if (options.allowUnknown !== true) {
    yield* validateQueueKnown(storage, queueName, now)
  }
  yield* storage.setQueuePaused({ queueName, paused: true, now })
})

export const resumeQueue = Effect.fn('Qffect.resumeQueueByName')(function* (
  queueName: string,
  options: QueueOperationOptions = {},
): Effect.fn.Return<void, UnknownQueueNameError | QffectStorageError, QffectStorage> {
  yield* validateQueueName(queueName)
  const storage = yield* QffectStorage
  const now = yield* DateTime.now
  if (options.allowUnknown !== true) {
    yield* validateQueueKnown(storage, queueName, now)
  }
  yield* storage.setQueuePaused({ queueName, paused: false, now })
})

export const inspectQueues = Effect.fn('Qffect.inspectQueuesByName')(function* (
  selector: QueueSnapshotSelector = {},
): Effect.fn.Return<QueueSnapshot, QffectStorageError, QffectStorage> {
  const storage = yield* QffectStorage
  const now = yield* DateTime.now
  return yield* storage.inspectQueues({
    now,
    ...(selector.queueNames !== undefined ? { queueNames: selector.queueNames } : undefined),
    ...(selector.jobNames !== undefined ? { jobNames: selector.jobNames } : undefined),
  })
})

const validateQueueName = Effect.fn('Qffect.validateOperatorQueueName')(function* (
  queueName: string,
): Effect.fn.Return<void, UnknownQueueNameError> {
  if (queueName.trim().length === 0) {
    return yield* new UnknownQueueNameError({ queueName })
  }
})

const validateQueueKnown = Effect.fn('Qffect.validateOperatorQueueKnown')(function* (
  storage: QffectStorageService,
  queueName: string,
  now: DateTime.Utc,
): Effect.fn.Return<void, UnknownQueueNameError | QffectStorageError> {
  const snapshot = yield* storage.inspectQueues({ now, queueNames: [queueName] })
  const known =
    snapshot.groups.some((group) => group.queueName === queueName) ||
    snapshot.pausedQueues.some((queue) => queue.queueName === queueName)
  if (!known) {
    return yield* new UnknownQueueNameError({ queueName })
  }
})
