import { DateTime, Effect } from 'effect'
import type { QffectQueueControlError } from '../errors'
import type { QueueDefinition } from '../model'
import type { QffectStorageService } from '../storage'
import { ensureRegisteredQueue, type Registry } from './registry'

/**
 * Pauses a queue across the whole fleet (ADR-0028): validates the queue against
 * the registry (an unregistered queue is `UnknownQueueError`, exactly as
 * `processJobs` resolves its queues), reads `now` from `DateTime.now`, and calls
 * the one idempotent storage mutator. Pausing a paused queue succeeds as a
 * no-op. While paused, `claimBatch` admits no records from the queue across
 * every worker; `enqueue` keeps accepting, and running records settle normally.
 */
export const pauseQueue = (
  registry: Registry,
  storage: QffectStorageService,
  queue: QueueDefinition,
): Effect.Effect<void, QffectQueueControlError> => setQueuePaused(registry, storage, queue, true)

/**
 * Resumes a paused queue across the whole fleet (ADR-0028): same registry
 * validation as `pauseQueue`, then clears the durable paused state. Resuming an
 * active queue succeeds as a no-op; claiming and expired-lease recovery resume
 * on the very next claim of every worker.
 */
export const resumeQueue = (
  registry: Registry,
  storage: QffectStorageService,
  queue: QueueDefinition,
): Effect.Effect<void, QffectQueueControlError> => setQueuePaused(registry, storage, queue, false)

const setQueuePaused = Effect.fn('Qffect.setQueuePaused')(function* (
  registry: Registry,
  storage: QffectStorageService,
  queue: QueueDefinition,
  paused: boolean,
) {
  const registered = yield* ensureRegisteredQueue(registry, queue.name)
  const now = yield* DateTime.now
  yield* storage.setQueuePaused({ queueName: registered.name, paused, now })
})
