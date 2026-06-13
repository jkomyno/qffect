import { Effect } from 'effect'
import { UnknownJobError } from '../errors'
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
