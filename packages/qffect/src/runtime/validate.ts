import { Duration, Effect } from 'effect'
import { InvalidDefinitionError, InvalidWorkerOptionsError } from '../errors'
import { isBatchHandler } from '../model'
import type { AnyWorkerHandler, WorkerOptions } from '../model'
import {
  findStorageRetryBudgetIssue,
  QffectHeartbeatInterval,
  QffectLeaseDuration,
  QffectStorageTransientRetryPolicy,
} from '../policy'
import { findPositiveDurationIssue, findRetryPolicyIssue } from '../retry'
import type { QueueClaimPolicy } from '../storage'
import type { QffectOptions } from './qffect'
import type { Registry } from './registry'

export const validateWorkerTiming = Effect.fn('Qffect.validateWorkerTiming')(function* (): Effect.fn.Return<
  void,
  InvalidWorkerOptionsError
> {
  const heartbeatInterval = yield* QffectHeartbeatInterval
  const leaseDuration = yield* QffectLeaseDuration
  const storageTransientRetryPolicy = yield* QffectStorageTransientRetryPolicy
  if (Duration.isGreaterThanOrEqualTo(heartbeatInterval, leaseDuration)) {
    return yield* new InvalidWorkerOptionsError({
      subject: 'heartbeat interval',
      reason: 'must be shorter than the lease duration',
    })
  }
  const storageRetryIssue = findStorageRetryBudgetIssue(storageTransientRetryPolicy, leaseDuration, heartbeatInterval)
  if (storageRetryIssue !== undefined) {
    return yield* new InvalidWorkerOptionsError({
      subject: 'storage transient retry budget',
      reason: storageRetryIssue,
    })
  }
})

// The bounds of PostgreSQL's `integer` column type: priorities outside them
// could not round-trip through the durable adapter exactly.
const INT32_MIN = -2_147_483_648
const INT32_MAX = 2_147_483_647

/**
 * Why a user-supplied priority is unusable, or `undefined` when it is fine.
 * Rejected, never clamped or rounded (ADR-0023): int32 keeps both adapters
 * exact and free of float comparison edge cases.
 */
export const findPriorityIssue = (priority: number): string | undefined =>
  Number.isInteger(priority) && priority >= INT32_MIN && priority <= INT32_MAX
    ? undefined
    : `must be an integer in the signed 32-bit range, got ${priority}`

/**
 * Rejects misconfigured definitions when the layer is built, so the runtime
 * never has to reinterpret them (e.g. by clamping a non-positive concurrency).
 */
export const validateDefinitions = (options: QffectOptions): Effect.Effect<void, InvalidDefinitionError> => {
  const issue = findDefinitionIssue(options)
  return issue === undefined ? Effect.void : Effect.fail(issue)
}

const findDefinitionIssue = (options: QffectOptions): InvalidDefinitionError | undefined => {
  const queuesByName = new Map<string, (typeof options.queues)[number]>()
  for (const queue of options.queues) {
    const subject = `queue ${queue.name}`
    if (queuesByName.has(queue.name)) {
      return new InvalidDefinitionError({ subject, reason: 'duplicate queue name' })
    }
    queuesByName.set(queue.name, queue)
    if (!Number.isInteger(queue.concurrency) || queue.concurrency < 1) {
      return new InvalidDefinitionError({
        subject,
        reason: `concurrency must be a positive integer, got ${queue.concurrency}`,
      })
    }
    if (queue.retry !== undefined) {
      const retryIssue = findRetryPolicyIssue(queue.retry)
      if (retryIssue !== undefined) {
        return new InvalidDefinitionError({ subject, reason: `retry.${retryIssue}` })
      }
    }
  }

  const jobNames = new Set<string>()
  for (const job of options.jobs) {
    const subject = `job ${job.name}`
    if (jobNames.has(job.name)) {
      return new InvalidDefinitionError({ subject, reason: 'duplicate job name' })
    }
    jobNames.add(job.name)
    const registeredQueue = queuesByName.get(job.queue.name)
    if (registeredQueue === undefined) {
      return new InvalidDefinitionError({ subject, reason: `queue ${job.queue.name} is not registered` })
    }
    if (registeredQueue !== job.queue) {
      return new InvalidDefinitionError({
        subject,
        reason: `queue ${job.queue.name} is not the registered queue definition`,
      })
    }
    if (job.retry !== undefined) {
      const retryIssue = findRetryPolicyIssue(job.retry)
      if (retryIssue !== undefined) {
        return new InvalidDefinitionError({ subject, reason: `retry.${retryIssue}` })
      }
    }
    if (job.priority !== undefined) {
      const priorityIssue = findPriorityIssue(job.priority)
      if (priorityIssue !== undefined) {
        return new InvalidDefinitionError({ subject, reason: `priority ${priorityIssue}` })
      }
    }
  }

  return undefined
}

/**
 * An explicit worker concurrency is validated like a queue definition's —
 * rejected, never reinterpreted. The default is the sum of the polled queues'
 * concurrency, which queue validation already guarantees is well-formed.
 */
export const resolveWorkerConcurrency = Effect.fn('Qffect.resolveWorkerConcurrency')(function* (
  queues: readonly QueueClaimPolicy[],
  options?: WorkerOptions,
): Effect.fn.Return<number, InvalidWorkerOptionsError> {
  const concurrency = options?.concurrency
  if (concurrency === undefined) {
    return queues.reduce((total, queue) => total + queue.concurrency, 0)
  }
  if (!Number.isInteger(concurrency) || concurrency < 1) {
    return yield* new InvalidWorkerOptionsError({
      subject: 'concurrency',
      reason: `must be a positive integer, got ${concurrency}`,
    })
  }
  return concurrency
})

/** The execution timeout a worker enforces for a handler, whichever shape it is (ADR-0025). */
const handlerExecutionTimeout = (handler: AnyWorkerHandler): Duration.Input | undefined =>
  isBatchHandler(handler) ? handler.batch.timeout : handler.timeout

/**
 * Proves, before the first poll, that this worker can run everything it may
 * claim. Claiming is queue-scoped, so a worker polling a queue will claim
 * *any* due job on it; a claimed job without a handler could only be dropped,
 * failed spuriously, or released in a loop — all worse than refusing to
 * start. (Deployment skew — a record whose `jobName` this runtime's registry
 * does not contain at all — is not knowable at startup and stays handled per
 * claimed record by the `unknown-job` release in `runClaimedJob`.)
 */
export const validateWorkerHandlers = (
  registry: Registry,
  handlers: ReadonlyArray<AnyWorkerHandler>,
  queues: readonly QueueClaimPolicy[],
): Effect.Effect<ReadonlyMap<string, AnyWorkerHandler>, InvalidDefinitionError> => {
  const handlerMap = new Map<string, AnyWorkerHandler>()
  for (const handler of handlers) {
    const subject = `handler for job ${handler.job.name}`
    if (handlerMap.has(handler.job.name)) {
      // Also the "exactly one execution shape per job" rule: an individual
      // and a batch handler for the same job collide here (ADR-0020).
      return Effect.fail(new InvalidDefinitionError({ subject, reason: 'duplicate handler for the job' }))
    }
    if (isBatchHandler(handler) && (!Number.isInteger(handler.batch.maxSize) || handler.batch.maxSize < 1)) {
      return Effect.fail(
        new InvalidDefinitionError({
          subject,
          reason: `batch.maxSize must be a positive integer, got ${handler.batch.maxSize}`,
        }),
      )
    }
    // A declared timeout is a positive finite duration, validated here like
    // batch.maxSize (ADR-0025): there is no timeout-vs-lease invariant, since
    // heartbeats keep the lease alive for as long as the handler runs.
    const timeout = handlerExecutionTimeout(handler)
    if (timeout !== undefined) {
      const timeoutIssue = findPositiveDurationIssue(timeout)
      if (timeoutIssue !== undefined) {
        return Effect.fail(new InvalidDefinitionError({ subject, reason: `timeout ${timeoutIssue}` }))
      }
    }
    const registered = registry.jobs.get(handler.job.name)
    if (registered === undefined) {
      return Effect.fail(new InvalidDefinitionError({ subject, reason: 'job is not registered' }))
    }
    if (registered !== handler.job) {
      // Two contracts under one name (e.g. redefined with a different queue)
      // would make the worker run a job the producer registry never vetted.
      return Effect.fail(
        new InvalidDefinitionError({
          subject,
          reason:
            handler.job.queue.name === registered.queue.name
              ? 'job is not the registered contract'
              : `job names queue ${handler.job.queue.name} but is registered on queue ${registered.queue.name}`,
        }),
      )
    }
    handlerMap.set(handler.job.name, handler)
  }

  const polledQueueNames = new Set(queues.map((queue) => queue.name))
  for (const job of registry.jobs.values()) {
    if (polledQueueNames.has(job.queue.name) && !handlerMap.has(job.name)) {
      return Effect.fail(
        new InvalidDefinitionError({
          subject: `worker handlers`,
          reason: `job ${job.name} on polled queue ${job.queue.name} has no handler`,
        }),
      )
    }
  }
  return Effect.succeed(handlerMap)
}
