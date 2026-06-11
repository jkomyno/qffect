import type { DateTime, Duration, Effect, Schema } from 'effect'
import type { JobId } from './id-generator'

export type { JobId } from './id-generator'

/**
 * Retries apply to *expected* (typed) failures only, following Effect's retry
 * doctrine: a defect fails the job immediately regardless of remaining
 * attempts, and an interruption releases the claim without consuming one.
 */
export interface RetryPolicy {
  /** Total number of attempts, including the first run. */
  readonly attempts: number
  /** Delay between a failed attempt and the retry becoming due. Defaults to retrying immediately. */
  readonly delay?: Duration.Input
}

export interface QueueDefinition<Name extends string = string> {
  readonly name: Name
  /** Maximum number of jobs from this queue running at the same time, across all claims. */
  readonly concurrency: number
  /** Default retry policy for jobs on this queue; a job's own `retry` takes precedence. */
  readonly retry?: RetryPolicy
}

export interface JobContext {
  readonly jobId: JobId
  readonly jobName: string
  readonly queueName: string
  readonly attempt: number
  readonly enqueuedAt: DateTime.Utc
  readonly startedAt: DateTime.Utc
  readonly idempotencyKey?: string
}

export interface JobRunArgs<Input> {
  readonly input: Input
  readonly ctx: JobContext
}

export interface JobDefinition<Name extends string = string, Input = unknown, Error = never> {
  readonly name: Name
  readonly queue: QueueDefinition
  readonly input: Schema.Codec<Input, unknown, never, never>
  readonly retry?: RetryPolicy
  /**
   * The runtime runs jobs with an empty context, so `run` cannot require
   * services — close over dependencies (or wire them through layers that
   * build the job definition) instead.
   */
  readonly run: (args: JobRunArgs<Input>) => Effect.Effect<void, Error>
}

export interface EnqueueOptions {
  readonly delay?: Duration.Input
  readonly idempotency?: {
    readonly key: string
  }
}

export type EnqueueResult =
  | {
      readonly jobId: JobId
      readonly outcome: 'enqueued'
    }
  | {
      readonly jobId: JobId
      readonly outcome: 'idempotent'
    }

export type JobFailure =
  | {
      readonly kind: 'expected'
      readonly message: string
      readonly error: unknown
    }
  | {
      readonly kind: 'defect'
      readonly message: string
      readonly defect: unknown
    }
  | {
      readonly kind: 'interrupted'
      readonly message: string
    }

export type WorkerEvent =
  | {
      readonly type: 'job.claimed'
      readonly jobId: JobId
      readonly jobName: string
      readonly queueName: string
    }
  | {
      readonly type: 'job.started'
      readonly jobId: JobId
      readonly jobName: string
      readonly queueName: string
      readonly attempt: number
    }
  | {
      readonly type: 'job.completed'
      readonly jobId: JobId
      readonly jobName: string
      readonly queueName: string
      readonly attempt: number
    }
  | {
      readonly type: 'job.retrying'
      readonly jobId: JobId
      readonly jobName: string
      readonly queueName: string
      readonly attempt: number
      readonly nextRunAt: DateTime.Utc
    }
  | {
      readonly type: 'job.failed'
      readonly jobId: JobId
      readonly jobName: string
      readonly queueName: string
      readonly attempt: number
      readonly failure: JobFailure
    }
  | {
      readonly type: 'job.lost'
      readonly jobId: JobId
      readonly jobName: string
      readonly queueName: string
      readonly attempt: number
      readonly reason: 'stale-claim' | 'unknown-job'
    }
  | {
      readonly type: 'worker.idle'
      readonly queueNames: readonly string[]
    }

export interface WorkerOptions {
  /** Queues to poll; defaults to every registered queue. */
  readonly queues?: readonly QueueDefinition[]
  /** Local processing parallelism; defaults to the sum of the polled queues' concurrency. */
  readonly concurrency?: number
  /** Durable worker identity stored with claims; defaults to a generated per-stream token. */
  readonly workerId?: string
}

/**
 * Type-erased job definition, as held by the runtime registry. Every concrete
 * `JobDefinition` is assignable to it: `Schema.Codec` is covariant in its type
 * parameters and `JobRunArgs<never>` is accepted by any `run`.
 */
export interface AnyJobDefinition {
  readonly name: string
  readonly queue: QueueDefinition
  readonly input: Schema.Codec<unknown, unknown, never, never>
  readonly retry?: RetryPolicy
  readonly run: (args: JobRunArgs<never>) => Effect.Effect<void, unknown>
}

export const defineQueue = <const Name extends string>(definition: QueueDefinition<Name>): QueueDefinition<Name> =>
  definition

export const defineJob = <const Name extends string, Input, Error = never>(
  definition: JobDefinition<Name, Input, Error>,
): JobDefinition<Name, Input, Error> => definition
