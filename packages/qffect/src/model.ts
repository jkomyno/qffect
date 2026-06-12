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

/** A named queue. Jobs bind to it at definition time; storage adapters enforce its `concurrency` across workers. */
export interface QueueDefinition<Name extends string = string> {
  readonly name: Name
  /** Maximum number of jobs from this queue running at the same time, across all claims. */
  readonly concurrency: number
  /** Default retry policy for jobs on this queue; a job's own `retry` takes precedence. */
  readonly retry?: RetryPolicy
}

/** Read-only execution context handed to a job's `run` alongside the decoded input. */
export interface JobContext {
  readonly jobId: JobId
  readonly jobName: string
  readonly queueName: string
  readonly attempt: number
  readonly enqueuedAt: DateTime.Utc
  readonly startedAt: DateTime.Utc
  readonly idempotencyKey?: string
}

/** Arguments to `JobDefinition.run`: the decoded `input` and the run's `ctx`. */
export interface JobRunArgs<Input> {
  readonly input: Input
  readonly ctx: JobContext
}

/** A named job bound to a queue: `input` guards the Schema boundary, `run` does the work. */
export interface JobDefinition<Name extends string = string, Input = unknown, Error = never> {
  readonly name: Name
  readonly queue: QueueDefinition
  readonly input: Schema.Codec<Input, unknown, never, never>
  readonly retry?: RetryPolicy
  /**
   * The runtime runs jobs with an empty context, so `run` cannot require
   * services; close over dependencies (or wire them through layers that
   * build the job definition) instead.
   */
  readonly run: (args: JobRunArgs<Input>) => Effect.Effect<void, Error>
}

/** Per-enqueue options. */
export interface EnqueueOptions {
  /** Initial delay before the job becomes due. Defaults to due immediately. */
  readonly delay?: Duration.Input
  readonly idempotency?: {
    /** Deduplication key, scoped per job name. */
    readonly key: string
  }
}

/**
 * What `enqueue` did: `'enqueued'` stored a new record, `'idempotent'` found
 * an existing job under the same idempotency key and reports its `jobId`.
 */
export type EnqueueResult =
  | {
      readonly jobId: JobId
      readonly outcome: 'enqueued'
    }
  | {
      readonly jobId: JobId
      readonly outcome: 'idempotent'
    }

/**
 * Property key that marks an expected error as a *permanent* failure: when a
 * job fails with a marked error, the worker records the failure terminally
 * instead of consuming the remaining retry attempts. The key is a plain
 * string (Effect v4 type-id style), so the marker survives the JSON
 * round-trip into a persisted `JobFailure`.
 */
export const PermanentFailureTypeId = '~qffect/PermanentFailure'
export type PermanentFailureTypeId = typeof PermanentFailureTypeId

/**
 * An expected error that decides its own retryability. Declare the field on
 * an error class (`readonly [PermanentFailureTypeId] = true`) when retrying
 * can never change the outcome, or compute it per instance with a getter
 * (e.g. permanent for HTTP 4xx, retryable for 5xx). Only `true` opts out of
 * retries; defects and interruptions are classified before this marker is
 * consulted.
 */
export interface PermanentFailure {
  readonly [PermanentFailureTypeId]: boolean
}

/** Whether `value` is an expected error marked as a permanent failure. */
export const isPermanentFailure = (value: unknown): value is PermanentFailure =>
  typeof value === 'object' && value !== null && (value as Partial<PermanentFailure>)[PermanentFailureTypeId] === true

/** Serializable record of why a job attempt failed: an expected (typed) error, a defect, or an interruption. */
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

/**
 * Lifecycle event emitted by the worker stream returned from `processJobs`.
 *
 * A job this worker runs surfaces as `job.claimed`, then `job.started`, then
 * one settlement event: `job.completed`, `job.retrying` (failed with attempts
 * left; due again at `nextRunAt`), `job.failed` (terminal, carrying the
 * `JobFailure`), or `job.lost` (the claim went stale mid-run). A claim for a
 * job name outside this worker's registry is released and surfaces as a
 * single `job.lost` event instead. `worker.idle` marks a poll that claimed
 * nothing.
 */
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
      /** `'stale-claim'`: another worker reclaimed the record. `'unknown-job'`: the job name is outside this worker's registry, so the claim was released. */
      readonly reason: 'stale-claim' | 'unknown-job'
    }
  | {
      readonly type: 'worker.idle'
      readonly queueNames: readonly string[]
    }

/** Tuning for one worker stream. */
export interface WorkerOptions {
  /** Queues to poll; defaults to every registered queue. */
  readonly queues?: readonly QueueDefinition[]
  /** Local processing parallelism; a positive integer, defaults to the sum of the polled queues' concurrency. */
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

/** Declares a queue. An identity helper: it adds no behavior, only pins the `Name` literal for inference. */
export const defineQueue = <const Name extends string>(definition: QueueDefinition<Name>): QueueDefinition<Name> =>
  definition

/** Declares a job. An identity helper: it infers `Input` from the schema and `Error` from `run`. */
export const defineJob = <const Name extends string, Input, Error = never>(
  definition: JobDefinition<Name, Input, Error>,
): JobDefinition<Name, Input, Error> => definition
