import type { Array as Arr, DateTime, Duration, Effect, Result, Schema } from 'effect'
import type { JobId } from './id-generator'

export type { JobId } from './id-generator'

/**
 * How long a failed attempt waits before its retry becomes due (ADR-0019).
 * The strategy is a closed, serializable set of tagged data values — never an
 * arbitrary function or Effect `Schedule` — so storage adapters can persist,
 * inspect, render, and migrate it.
 *
 * `jitter: true` scales each computed delay by a bounded proportional random
 * factor in `[0.8, 1.2)`, so many workers retrying the same flaky upstream
 * fan out instead of retrying in lock step. It defaults to `false`, but the
 * fan-out is exactly what you want for shared upstreams — prefer enabling it
 * on exponential policies.
 */
export type RetryBackoff =
  | {
      /** Wait the same `delay` before each retry. */
      readonly strategy: 'fixed'
      /** Delay between a failed attempt and the retry becoming due. Must be finite and non-negative. */
      readonly delay: Duration.Input
      /** Apply bounded proportional jitter to each computed delay. Defaults to `false`. */
      readonly jitter?: boolean
    }
  | {
      /** Wait `baseDelay * factor ** (attempt - 1)` after the failed `attempt`, capped by `maxDelay`. */
      readonly strategy: 'exponential'
      /** Delay after the first failed attempt. Must be finite and positive. */
      readonly baseDelay: Duration.Input
      /** Multiplier applied per failed attempt. Defaults to `2`; must be finite and positive. */
      readonly factor?: number
      /** Upper bound for the computed delay. Must be finite, positive, and not below `baseDelay`. */
      readonly maxDelay?: Duration.Input
      /** Apply bounded proportional jitter to each computed delay. Defaults to `false`. */
      readonly jitter?: boolean
    }

/**
 * Retries apply to *expected* (typed) failures only, following Effect's retry
 * doctrine: a defect fails the job immediately regardless of remaining
 * attempts, and an interruption releases the claim without consuming one.
 *
 * The policy is resolved into a serializable snapshot when a job is enqueued
 * and persisted with the record, so workers schedule every later retry from
 * the snapshot — redeploying with different definitions never changes the
 * retry behavior of records already stored.
 */
export interface RetryPolicy {
  /** Total number of attempts, including the first run. */
  readonly attempts: number
  /** Backoff between a failed attempt and the retry becoming due. Defaults to retrying immediately. */
  readonly backoff?: RetryBackoff
}

/** A named queue. Jobs bind to it at definition time; storage adapters enforce its `concurrency` across workers. */
export interface QueueDefinition<Name extends string = string> {
  readonly name: Name
  /** Maximum number of jobs from this queue running at the same time, across all claims. */
  readonly concurrency: number
  /** Default retry policy for jobs on this queue; a job's own `retry` takes precedence. */
  readonly retry?: RetryPolicy
}

/**
 * Opaque identifier for one claimed execution of a job record. It is stable for
 * the duration of the handler call and changes when the same record is claimed
 * again under a new lease. Treat it as an opaque fencing value; do not parse it.
 */
export type ExecutionId = string

/** Read-only execution context handed to a job's `run` alongside the decoded input. */
export interface JobContext {
  readonly jobId: JobId
  readonly executionId: ExecutionId
  readonly jobName: string
  readonly queueName: string
  readonly attempt: number
  readonly enqueuedAt: DateTime.Utc
  readonly startedAt: DateTime.Utc
  readonly idempotencyKey?: string
  /**
   * Stores the latest progress payload for this running claim. The update is
   * conditional on the current lease and intentionally non-failing for the job
   * handler: storage failures are logged by the runtime instead of turning
   * observability loss into job failure.
   */
  readonly updateProgress: (progress: JobProgressUpdate) => Effect.Effect<void>
}

/** Arguments to `JobHandler.run`: the decoded `input` and the run's `ctx`. */
export interface JobRunArgs<Input> {
  readonly input: Input
  readonly ctx: JobContext
}

/**
 * The durable contract of a job: name, queue, payload codec, and retry
 * policy. This is everything enqueueing needs, so producer processes link
 * contracts only; the handler code (and its dependencies) lives on the
 * separate `JobHandler` that worker processes register.
 */
export interface JobDefinition<Name extends string = string, Input = unknown> {
  readonly name: Name
  readonly queue: QueueDefinition
  readonly input: Schema.Codec<Input, unknown, never, never>
  readonly retry?: RetryPolicy
  /**
   * Claim order within the queue; smaller claims earlier (ADR-0023). A signed
   * 32-bit integer, defaulting to `0`: negative priorities jump ahead of
   * unmarked work, positive priorities yield to it. Ordering is strict — a
   * steady stream of lower values starves higher ones for as long as it
   * lasts; fairness between workloads is what distinct queues are for.
   */
  readonly priority?: number
}

/** Tuning for one individual handler's execution shape (ADR-0025). */
export interface HandlerOptions {
  /**
   * Upper bound on one handler call. On expiry the worker interrupts the
   * handler, awaits its exit, and fails the attempt with a typed
   * `JobTimeoutError` — an expected failure that retries under the record's
   * policy snapshot and is terminal only on exhaustion. Absent means unbounded
   * execution; there is no default. Interruption is cooperative: a handler
   * inside `Effect.uninterruptible` extends the effective bound until its mask
   * ends. Validated as a positive finite duration at worker startup.
   */
  readonly timeout?: Duration.Input
}

/**
 * Binds a contract to the `run` that workers execute. `Error` and
 * `Requirements` are inferred from `run`: expected failures drive retries,
 * and required services surface in the worker stream's `R`, where the
 * application provides them as ordinary layers.
 */
export interface JobHandler<Name extends string = string, Input = unknown, Error = never, Requirements = never> {
  readonly job: JobDefinition<Name, Input>
  readonly run: (args: JobRunArgs<Input>) => Effect.Effect<void, Error, Requirements>
  /** Upper bound on one handler call, from {@link HandlerOptions.timeout} (ADR-0025); absent means unbounded. */
  readonly timeout?: Duration.Input
}

export declare namespace JobHandler {
  /** The requirements union of a worker's handler tuple — individual and batch — as surfaced on the worker stream. */
  export type Requirements<H extends AnyWorkerHandler> = H extends {
    readonly run: (args: never) => Effect.Effect<infer _Success, unknown, infer R>
  }
    ? R
    : never
}

/** Tuning for one batch handler: how claimed records are grouped into handler calls (ADR-0020). */
export interface BatchHandlerOptions {
  /** Maximum number of records one handler call receives. A positive integer, validated at worker startup. */
  readonly maxSize: number
  /**
   * Upper bound on one batch handler call (ADR-0025). On expiry the worker
   * interrupts the call, awaits its exit, and settles every decoded record in
   * the call independently — each under its own attempt counter and policy
   * snapshot — with a typed `JobTimeoutError`. Absent means unbounded
   * execution; validated as a positive finite duration at worker startup.
   */
  readonly timeout?: Duration.Input
}

/** One record in a batch handler call: the decoded `input` and that record's own `ctx`. */
export interface BatchJobItem<Input> {
  readonly input: Input
  readonly ctx: JobContext
}

/**
 * Arguments to `BatchJobHandler.run`: the decoded records grouped into this
 * call. Never empty, never more than `maxSize` items, and never a mix of job
 * names — every item decoded through the one codec of the handler's job.
 */
export interface BatchJobRunArgs<Input> {
  readonly items: Arr.NonEmptyReadonlyArray<BatchJobItem<Input>>
}

/**
 * One item's outcome, as reported back by a batch handler. The handler must
 * return exactly one result per item it received: each record then settles
 * independently — a success completes it, a failure goes through the same
 * expected-failure settlement as an individual job error (retries, permanent
 * failures, attempt exhaustion).
 */
export interface BatchJobResult<Error> {
  readonly jobId: JobId
  readonly result: Result.Result<void, Error>
}

/**
 * Binds a contract to a `run` that receives a whole group of decoded records
 * (ADR-0020), for jobs whose natural side-effect boundary is a batch — one
 * embedding request, one bulk insert. Durability stays per record: each job
 * keeps its own lease, retry policy snapshot, attempt counter, and events;
 * the batch is only the execution shape.
 */
export interface BatchJobHandler<Name extends string = string, Input = unknown, Error = never, Requirements = never> {
  readonly job: JobDefinition<Name, Input>
  readonly batch: BatchHandlerOptions
  readonly run: (args: BatchJobRunArgs<Input>) => Effect.Effect<readonly BatchJobResult<Error>[], Error, Requirements>
}

/** Per-enqueue options. */
export interface EnqueueOptions {
  /** Initial delay before the job becomes due. Defaults to due immediately. */
  readonly delay?: Duration.Input
  readonly idempotency?: {
    /** Deduplication key, scoped per job name. */
    readonly key: string
  }
  /**
   * Overrides the contract's `priority` for this record (ADR-0023). The
   * effective priority — this override, else the contract value, else `0` —
   * is resolved when the record is written and persisted with it, so
   * redeploying with different definitions never reorders stored records.
   */
  readonly priority?: number
}

/**
 * One entry of an `enqueueAll` batch: an `input` for the job's codec and the
 * same optional per-enqueue `options` a single `enqueue` accepts. Entries have
 * no unique key — inputs may be identical and idempotency keys may repeat — so
 * the batch result joins back to entries by position, never by content.
 */
export interface EnqueueAllEntry<Input> {
  readonly input: Input
  readonly options?: EnqueueOptions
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

/** User-reported progress for a running job attempt. */
export interface JobProgressUpdate {
  readonly message?: string
  readonly current?: number
  readonly total?: number
  readonly percent?: number
}

/** The latest persisted progress payload, with the runtime timestamp that stored it. */
export interface JobProgress extends JobProgressUpdate {
  readonly updatedAt: DateTime.Utc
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
 * nothing. `worker.pruned` reports a terminal-retention maintenance pass and
 * how many completed and failed records it deleted.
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
  | {
      readonly type: 'worker.pruned'
      readonly deletedCompleted: number
      readonly deletedFailed: number
    }

/** Tuning for one worker stream. */
export interface WorkerOptions {
  /** Queues to poll; defaults to the distinct queues of the provided handlers' jobs. */
  readonly queues?: readonly QueueDefinition[]
  /** Local processing parallelism; a positive integer, defaults to the sum of the polled queues' concurrency. */
  readonly concurrency?: number
  /** Durable worker identity stored with claims; defaults to a generated per-stream token. */
  readonly workerId?: string
}

/**
 * Type-erased job contract, as held by the runtime registry. Every concrete
 * `JobDefinition` is assignable to it: `Schema.Codec` is covariant in its
 * type parameters.
 */
export interface AnyJobDefinition {
  readonly name: string
  readonly queue: QueueDefinition
  readonly input: Schema.Codec<unknown, unknown, never, never>
  readonly retry?: RetryPolicy
  readonly priority?: number
}

/**
 * Type-erased handler, mirroring `AnyJobDefinition`: `Input` cannot be erased
 * through `JobHandler`'s own parameters because it sits in covariant (codec)
 * and contravariant (`run` argument) positions at once, so the erased shape
 * is a separate interface. Every concrete `JobHandler` is assignable to it:
 * `JobRunArgs<never>` is accepted by any `run`.
 */
export interface AnyJobHandler {
  readonly job: AnyJobDefinition
  readonly run: (args: JobRunArgs<never>) => Effect.Effect<void, unknown, unknown>
  readonly timeout?: Duration.Input
}

/**
 * Type-erased batch handler, mirroring `AnyJobHandler` for the same variance
 * reason: `Input` sits in covariant (codec) and contravariant (`run`
 * argument) positions at once. Every concrete `BatchJobHandler` is assignable
 * to it.
 */
export interface AnyBatchJobHandler {
  readonly job: AnyJobDefinition
  readonly batch: BatchHandlerOptions
  readonly run: (args: BatchJobRunArgs<never>) => Effect.Effect<readonly BatchJobResult<unknown>[], unknown, unknown>
}

/** Anything a worker can register: an individual handler or a batch handler, one per job. */
export type AnyWorkerHandler = AnyJobHandler | AnyBatchJobHandler

/** Whether a worker handler is a batch handler. The `batch` options object is the discriminant. */
export const isBatchHandler = (handler: AnyWorkerHandler): handler is AnyBatchJobHandler => 'batch' in handler

/** Declares a queue. An identity helper: it adds no behavior, only pins the `Name` literal for inference. */
export const defineQueue = <const Name extends string>(definition: QueueDefinition<Name>): QueueDefinition<Name> =>
  definition

/** Declares a job contract. An identity helper: it infers `Input` from the schema and pins the `Name` literal. */
export const defineJob = <const Name extends string, Input>(
  definition: JobDefinition<Name, Input>,
): JobDefinition<Name, Input> => definition

/**
 * Binds a contract to its handler. An identity helper: it infers `Error` and
 * `Requirements` from `run` and adds no behavior. `options.timeout` bounds one
 * handler call (ADR-0025); omit it for unbounded execution.
 */
export const defineHandler = <const Name extends string, Input, Error = never, Requirements = never>(
  job: JobDefinition<Name, Input>,
  run: (args: JobRunArgs<Input>) => Effect.Effect<void, Error, Requirements>,
  options?: HandlerOptions,
): JobHandler<Name, Input, Error, Requirements> => ({
  job,
  run,
  ...(options?.timeout !== undefined ? { timeout: options.timeout } : undefined),
})

/**
 * Binds a contract to its batch handler (ADR-0020). An identity helper, like
 * `defineHandler`: it infers `Error` and `Requirements` from `run` and adds
 * no behavior. `options.maxSize` caps how many records one call receives;
 * a worker registers either this or an individual handler for a job, never
 * both.
 */
export const defineBatchHandler = <const Name extends string, Input, Error = never, Requirements = never>(
  job: JobDefinition<Name, Input>,
  options: BatchHandlerOptions,
  run: (args: BatchJobRunArgs<Input>) => Effect.Effect<readonly BatchJobResult<Error>[], Error, Requirements>,
): BatchJobHandler<Name, Input, Error, Requirements> => ({ job, batch: options, run })
