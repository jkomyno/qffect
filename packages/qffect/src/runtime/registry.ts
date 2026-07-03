import { Effect } from 'effect'
import { InvalidDefinitionError, UnknownJobError, UnknownQueueError } from '../errors'
import type { AnyJobDefinition, QueueDefinition } from '../model'
import type { QffectOptions } from './qffect'

export interface Registry {
  readonly jobs: ReadonlyMap<string, AnyJobDefinition>
  readonly queues: ReadonlyMap<string, QueueDefinition>
}

export const makeRegistry = (options: QffectOptions): Registry => ({
  jobs: new Map(options.jobs.map((job) => [job.name, job] as const)),
  queues: new Map(options.queues.map((queue) => [queue.name, queue] as const)),
})

export const ensureRegisteredJob = (
  registry: Registry,
  job: AnyJobDefinition,
): Effect.Effect<AnyJobDefinition, InvalidDefinitionError | UnknownJobError> => {
  const registered = registry.jobs.get(job.name)
  if (registered === undefined) {
    return Effect.fail(new UnknownJobError({ jobName: job.name }))
  }
  if (registered !== job) {
    return Effect.fail(
      new InvalidDefinitionError({
        subject: `job ${job.name}`,
        reason:
          job.queue.name === registered.queue.name
            ? 'job is not the registered contract'
            : `job names queue ${job.queue.name} but is registered on queue ${registered.queue.name}`,
      }),
    )
  }
  return Effect.succeed(registered)
}

export const ensureRegisteredQueue = (
  registry: Registry,
  queue: QueueDefinition,
): Effect.Effect<QueueDefinition, InvalidDefinitionError | UnknownQueueError> => {
  const registered = registry.queues.get(queue.name)
  if (registered === undefined) {
    return Effect.fail(new UnknownQueueError({ queueName: queue.name }))
  }
  if (registered !== queue) {
    return Effect.fail(
      new InvalidDefinitionError({ subject: `queue ${queue.name}`, reason: 'queue is not the registered contract' }),
    )
  }
  return Effect.succeed(registered)
}
