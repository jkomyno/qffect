import { Effect } from 'effect'
import { UnknownJobError, UnknownQueueError } from '../errors'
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
  jobName: string,
): Effect.Effect<AnyJobDefinition, UnknownJobError> => {
  const job = registry.jobs.get(jobName)
  return job === undefined ? Effect.fail(new UnknownJobError({ jobName })) : Effect.succeed(job)
}

export const ensureRegisteredQueue = (
  registry: Registry,
  queueName: string,
): Effect.Effect<QueueDefinition, UnknownQueueError> => {
  const queue = registry.queues.get(queueName)
  return queue === undefined ? Effect.fail(new UnknownQueueError({ queueName })) : Effect.succeed(queue)
}
