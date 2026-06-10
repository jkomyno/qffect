import {
  Cause,
  Context,
  DateTime,
  Duration,
  Effect,
  Inspectable,
  Layer,
  Ref,
  Schema,
  SchemaIssue,
  Stream,
} from 'effect'
import { EnqueueInputError, InvalidDefinitionError, UnknownJobError, UnknownQueueError } from './errors'
import type { QffectEnqueueError, QffectWorkerError } from './errors'
import { QffectIdGenerator } from './id-generator'
import type {
  AnyJobDefinition,
  EnqueueOptions,
  EnqueueResult,
  JobContext,
  JobDefinition,
  JobFailure,
  JobId,
  QueueDefinition,
  WorkerEvent,
  WorkerOptions,
} from './model'
import type { QueueClaimPolicy, StoredJobRecord } from './storage'
import { QffectStorage, type QffectStorageService } from './storage'

/**
 * How long a worker sleeps after a poll that found no due jobs. Override with
 * `Layer.succeed(QffectPollInterval, ...)` or `Effect.provideService`.
 */
export const QffectPollInterval: Context.Reference<Duration.Duration> = Context.Reference<Duration.Duration>(
  'qffect/PollInterval',
  {
    defaultValue: () => Duration.seconds(1),
  },
)

export interface QffectOptions {
  readonly jobs: readonly AnyJobDefinition[]
  readonly queues: readonly QueueDefinition[]
}

export interface QffectService {
  readonly enqueue: <Input>(
    job: JobDefinition<string, Input, unknown>,
    input: Input,
    options?: EnqueueOptions,
  ) => Effect.Effect<EnqueueResult, QffectEnqueueError, QffectIdGenerator>
  readonly processJobs: (options?: WorkerOptions) => Stream.Stream<WorkerEvent, QffectWorkerError>
  readonly runWorker: (options?: WorkerOptions) => Effect.Effect<void, QffectWorkerError>
}

export class Qffect extends Context.Service<Qffect, QffectService>()('qffect/Qffect', {
  make: (options: QffectOptions): Effect.Effect<QffectService, InvalidDefinitionError, QffectStorage> =>
    Effect.gen(function* () {
      yield* validateDefinitions(options)
      const storage = yield* QffectStorage
      const registry = makeRegistry(options)

      return {
        enqueue: <Input>(job: JobDefinition<string, Input, unknown>, input: Input, enqueueOptions?: EnqueueOptions) =>
          enqueue(registry, storage, job, input, enqueueOptions),
        processJobs: (workerOptions?: WorkerOptions) => processJobs(registry, storage, workerOptions),
        runWorker: (workerOptions?: WorkerOptions) => Stream.runDrain(processJobs(registry, storage, workerOptions)),
      }
    }),
}) {
  static layer(options: QffectOptions): Layer.Layer<Qffect | QffectIdGenerator, InvalidDefinitionError, QffectStorage> {
    return Layer.effect(Qffect, Qffect.make(options)).pipe(Layer.provideMerge(QffectIdGenerator.layer))
  }
}

interface Registry {
  readonly jobs: ReadonlyMap<string, AnyJobDefinition>
  readonly queues: ReadonlyMap<string, QueueDefinition>
}

const makeRegistry = (options: QffectOptions): Registry => ({
  jobs: new Map(options.jobs.map((job) => [job.name, job] as const)),
  queues: new Map(options.queues.map((queue) => [queue.name, queue] as const)),
})

/**
 * Rejects misconfigured definitions when the layer is built, so the runtime
 * never has to reinterpret them (e.g. by clamping a non-positive concurrency).
 */
const validateDefinitions = (options: QffectOptions): Effect.Effect<void, InvalidDefinitionError> => {
  const issue = findDefinitionIssue(options)
  return issue === undefined ? Effect.void : Effect.fail(issue)
}

const findDefinitionIssue = (options: QffectOptions): InvalidDefinitionError | undefined => {
  const queueNames = new Set<string>()
  for (const queue of options.queues) {
    const subject = `queue ${queue.name}`
    if (queueNames.has(queue.name)) {
      return new InvalidDefinitionError({ subject, reason: 'duplicate queue name' })
    }
    queueNames.add(queue.name)
    if (!Number.isInteger(queue.concurrency) || queue.concurrency < 1) {
      return new InvalidDefinitionError({
        subject,
        reason: `concurrency must be a positive integer, got ${queue.concurrency}`,
      })
    }
    if (queue.retry !== undefined && (!Number.isInteger(queue.retry.attempts) || queue.retry.attempts < 1)) {
      return new InvalidDefinitionError({
        subject,
        reason: `retry.attempts must be a positive integer, got ${queue.retry.attempts}`,
      })
    }
  }

  const jobNames = new Set<string>()
  for (const job of options.jobs) {
    const subject = `job ${job.name}`
    if (jobNames.has(job.name)) {
      return new InvalidDefinitionError({ subject, reason: 'duplicate job name' })
    }
    jobNames.add(job.name)
    if (!queueNames.has(job.queue.name)) {
      return new InvalidDefinitionError({ subject, reason: `queue ${job.queue.name} is not registered` })
    }
    if (job.retry !== undefined && (!Number.isInteger(job.retry.attempts) || job.retry.attempts < 1)) {
      return new InvalidDefinitionError({
        subject,
        reason: `retry.attempts must be a positive integer, got ${job.retry.attempts}`,
      })
    }
  }

  return undefined
}

const enqueue = Effect.fn('Qffect.enqueue')(function* (
  registry: Registry,
  storage: QffectStorageService,
  job: AnyJobDefinition,
  input: unknown,
  options?: EnqueueOptions,
) {
  // The registry is the source of truth: the passed-in definition only
  // contributes its name (and compile-time input typing at the call site).
  const definition = yield* ensureRegisteredJob(registry, job.name)
  const encoded = yield* encodeJobInput(definition, input)

  const now = yield* DateTime.now
  const makeJobId = yield* QffectIdGenerator
  const jobId = yield* makeJobId()
  const idempotencyKey = options?.idempotency?.key

  const result = yield* storage.enqueue({
    record: {
      jobId,
      jobName: definition.name,
      queueName: definition.queue.name,
      input: encoded,
      state: 'queued',
      attempt: 1,
      maxAttempts: definition.retry?.attempts ?? definition.queue.retry?.attempts ?? 1,
      enqueuedAt: now,
      runAt: options?.delay !== undefined ? DateTime.addDuration(now, options.delay) : now,
      ...(idempotencyKey !== undefined ? { idempotencyKey } : undefined),
    },
  })

  yield* Effect.annotateCurrentSpan({
    ...jobSpanAttributes({
      jobId: result.jobId,
      jobName: definition.name,
      queueName: definition.queue.name,
      ...(idempotencyKey !== undefined ? { idempotencyKey } : undefined),
    }),
    'qffect.enqueue.outcome': result.outcome,
  })

  return result
})

const formatSchemaIssues = SchemaIssue.makeFormatterStandardSchemaV1()

/**
 * Validates the enqueue input against the job's codec and returns its
 * *encoded* form — the serializable representation that storage persists.
 * Workers decode it back through the same codec before running the job.
 */
const encodeJobInput = (job: AnyJobDefinition, input: unknown): Effect.Effect<unknown, EnqueueInputError> =>
  Schema.encodeUnknownEffect(job.input, { errors: 'all' })(input).pipe(
    Effect.mapError(
      (error) =>
        new EnqueueInputError({
          jobName: job.name,
          issues: formatSchemaIssues(error.issue).issues.map((issue) =>
            issue.path !== undefined && issue.path.length > 0
              ? `${issue.path.map(String).join('.')}: ${issue.message}`
              : issue.message,
          ),
        }),
    ),
  )

const processJobs = (
  registry: Registry,
  storage: QffectStorageService,
  options?: WorkerOptions,
): Stream.Stream<WorkerEvent, QffectWorkerError> =>
  Stream.unwrap(
    Effect.gen(function* () {
      const queues = yield* resolveWorkerQueues(registry, options)
      const concurrency = Math.max(
        1,
        options?.concurrency ?? queues.reduce((total, queue) => total + queue.concurrency, 0),
      )
      const idleEvent: WorkerEvent = {
        type: 'worker.idle',
        queueNames: queues.map((queue) => queue.name),
      }
      // The idle sleep runs at the START of the poll that follows an empty one,
      // after `worker.idle` has already been emitted. Consumers pulling a finite
      // number of events (e.g. Stream.take under TestClock) never wait on it.
      const wasIdle = yield* Ref.make(false)

      // Each poll claims up to `concurrency` due jobs and runs them as a
      // stream, so a job's events surface as soon as that job settles instead
      // of after the whole batch. Claiming pauses until the batch finishes;
      // continuous per-slot claiming is deferred to the durable runtime pass.
      const poll = Effect.gen(function* () {
        if (yield* Ref.getAndSet(wasIdle, false)) {
          yield* Effect.sleep(yield* QffectPollInterval)
        }
        const claimed = yield* claimDueJobs(storage, queues, concurrency)
        if (claimed.length === 0) {
          yield* Ref.set(wasIdle, true)
          return Stream.fromIterable([idleEvent])
        }
        return Stream.fromIterable(claimed).pipe(
          Stream.mapEffect((record) => runClaimedJob(registry, storage, record), { concurrency, unordered: true }),
          Stream.flattenIterable,
        )
      })

      return Stream.flatten(Stream.fromEffectRepeat(poll))
    }),
  )

const claimDueJobs = Effect.fn('Qffect.claimDueJobs')(function* (
  storage: QffectStorageService,
  queues: readonly QueueClaimPolicy[],
  limit: number,
) {
  const claimed: StoredJobRecord[] = []
  while (claimed.length < limit) {
    const now = yield* DateTime.now
    const record = yield* storage.claim({ queues, now })
    if (record === undefined) {
      break
    }
    claimed.push(record)
  }
  return claimed
})

/**
 * Runs one claimed job and records its outcome. Everything except the job
 * itself is uninterruptible: once a record is claimed, the storage write that
 * settles it (complete, retry, fail, or release) must happen even when the
 * worker fiber is interrupted — otherwise the record would stay `running` and
 * consume queue capacity forever.
 */
const runClaimedJob = Effect.fn('Qffect.runClaimedJob')(
  (registry: Registry, storage: QffectStorageService, record: StoredJobRecord) =>
    Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const job = registry.jobs.get(record.jobName)
        if (job === undefined) {
          // Shared storage can hold records enqueued by a runtime with more
          // registered jobs; fail the record instead of killing the worker.
          const failure: JobFailure = {
            kind: 'expected',
            message: `Unknown job ${record.jobName}`,
            error: new UnknownJobError({ jobName: record.jobName }),
          }
          yield* storage.fail(record.jobId, failure)
          return [failedEvent(record, failure)]
        }

        const startedAt = yield* DateTime.now
        const ctx: JobContext = {
          jobId: record.jobId,
          jobName: record.jobName,
          queueName: record.queueName,
          attempt: record.attempt,
          enqueuedAt: record.enqueuedAt,
          startedAt,
          ...(record.idempotencyKey !== undefined ? { idempotencyKey: record.idempotencyKey } : undefined),
        }

        const terminal = yield* restore(decodeAndRunJob(job, record, ctx)).pipe(
          Effect.withSpan(`qffect run ${record.jobName}`, { attributes: jobSpanAttributes(record) }),
          Effect.matchCauseEffect({
            onFailure: (cause) =>
              Cause.hasInterruptsOnly(cause)
                ? releaseClaim(storage, record)
                : recordFailure(storage, job, record, cause),
            onSuccess: () => recordCompletion(storage, record),
          }),
        )

        return [
          {
            type: 'job.claimed',
            jobId: record.jobId,
            jobName: record.jobName,
            queueName: record.queueName,
          },
          {
            type: 'job.started',
            jobId: record.jobId,
            jobName: record.jobName,
            queueName: record.queueName,
            attempt: record.attempt,
          },
          terminal,
        ] satisfies readonly WorkerEvent[]
      }),
    ),
)

/**
 * Decodes the persisted (encoded) input through the job's own codec, then
 * runs the job. A decode failure — e.g. a schema that evolved since the
 * record was enqueued — fails the attempt like any other job error.
 */
const decodeAndRunJob = (job: AnyJobDefinition, record: StoredJobRecord, ctx: JobContext) =>
  Effect.gen(function* () {
    const input = yield* Schema.decodeUnknownEffect(job.input)(record.input)
    // The registry erases the job's input type; the decode above re-validated
    // the value against the job's own codec, so this cast only re-crosses the
    // type boundary the registry erased.
    yield* job.run({ input: input as never, ctx })
  })

/** Returns an interrupted claim to `queued` without consuming an attempt, then resumes interruption. */
const releaseClaim = (
  storage: QffectStorageService,
  record: StoredJobRecord,
): Effect.Effect<never, QffectWorkerError> => storage.release(record.jobId).pipe(Effect.flatMap(() => Effect.interrupt))

const recordCompletion = Effect.fn('Qffect.recordCompletion')(function* (
  storage: QffectStorageService,
  record: StoredJobRecord,
): Effect.fn.Return<WorkerEvent, QffectWorkerError> {
  yield* storage.complete(record.jobId)
  return {
    type: 'job.completed',
    jobId: record.jobId,
    jobName: record.jobName,
    queueName: record.queueName,
    attempt: record.attempt,
  }
})

const recordFailure = Effect.fn('Qffect.recordFailure')(function* (
  storage: QffectStorageService,
  job: AnyJobDefinition,
  record: StoredJobRecord,
  cause: Cause.Cause<unknown>,
): Effect.fn.Return<WorkerEvent, QffectWorkerError> {
  const failure = jobFailureFromCause(cause)

  // Effect doctrine: only expected errors are retried. A defect is a bug —
  // re-running the job cannot fix it — so it fails immediately regardless of
  // remaining attempts. (Pure interruptions never reach this function: the
  // worker releases those claims without consuming an attempt.)
  if (failure.kind !== 'expected' || record.attempt >= record.maxAttempts) {
    yield* storage.fail(record.jobId, failure)
    return failedEvent(record, failure)
  }

  const now = yield* DateTime.now
  const delay = job.retry?.delay ?? job.queue.retry?.delay
  const nextRunAt = delay !== undefined ? DateTime.addDuration(now, delay) : now
  yield* storage.retry(record.jobId, { attempt: record.attempt + 1, runAt: nextRunAt })
  return {
    type: 'job.retrying',
    jobId: record.jobId,
    jobName: record.jobName,
    queueName: record.queueName,
    attempt: record.attempt,
    nextRunAt,
  }
})

const failedEvent = (record: StoredJobRecord, failure: JobFailure): WorkerEvent => ({
  type: 'job.failed',
  jobId: record.jobId,
  jobName: record.jobName,
  queueName: record.queueName,
  attempt: record.attempt,
  failure,
})

const ensureRegisteredJob = (registry: Registry, jobName: string): Effect.Effect<AnyJobDefinition, UnknownJobError> => {
  const job = registry.jobs.get(jobName)
  return job === undefined ? Effect.fail(new UnknownJobError({ jobName })) : Effect.succeed(job)
}

const resolveWorkerQueues = (
  registry: Registry,
  options?: WorkerOptions,
): Effect.Effect<readonly QueueClaimPolicy[], UnknownQueueError> =>
  Effect.forEach(options?.queues ?? [...registry.queues.values()], (queue) => {
    const registered = registry.queues.get(queue.name)
    return registered === undefined
      ? Effect.fail(new UnknownQueueError({ queueName: queue.name }))
      : Effect.succeed({ name: registered.name, concurrency: registered.concurrency })
  })

const jobSpanAttributes = (record: {
  readonly jobId: JobId
  readonly jobName: string
  readonly queueName: string
  readonly attempt?: number
  readonly idempotencyKey?: string
}): Record<string, unknown> => ({
  'qffect.job.id': record.jobId,
  'qffect.job.name': record.jobName,
  'qffect.queue.name': record.queueName,
  ...(record.attempt !== undefined ? { 'qffect.job.attempt': record.attempt } : undefined),
  ...(record.idempotencyKey !== undefined ? { 'qffect.job.idempotency_key': record.idempotencyKey } : undefined),
})

/**
 * Collapses a `Cause` into a serializable `JobFailure`. A cause can hold
 * several reasons at once (e.g. concurrent failures); defects win over
 * expected errors because they indicate a bug rather than a domain failure.
 */
const jobFailureFromCause = (cause: Cause.Cause<unknown>): JobFailure => {
  const message = renderCause(cause)
  const die = cause.reasons.find(Cause.isDieReason)
  if (die !== undefined) {
    return { kind: 'defect', message, defect: die.defect }
  }
  const fail = cause.reasons.find(Cause.isFailReason)
  if (fail !== undefined) {
    return { kind: 'expected', message, error: fail.error }
  }
  return { kind: 'interrupted', message }
}

const renderCause = (cause: Cause.Cause<unknown>): string =>
  cause.reasons.map(renderReason).join('\n') || 'Unknown job failure'

const renderReason = (reason: Cause.Reason<unknown>): string => {
  if (Cause.isInterruptReason(reason)) {
    return 'Interrupted'
  }
  return renderFailureValue(Cause.isFailReason(reason) ? reason.error : reason.defect)
}

/**
 * Renders one failure value as `Name: message {fields}`. Tagged error classes
 * have an empty `Error#message` unless overridden, but serialize their fields
 * through `toJSON` — so the JSON part is what carries the diagnostic payload
 * for them, while plain `Error`s contribute name and message only.
 */
const renderFailureValue = (value: unknown): string => {
  if (value instanceof Error) {
    const head = value.message.length > 0 ? `${value.name}: ${value.message}` : value.name
    const fields = Inspectable.toStringUnknown(value, 0)
    return fields === '{}' ? head : `${head} ${fields}`
  }
  if (isErrorLike(value)) {
    // Error-shaped values that do not extend Error, e.g. SchemaError.
    return `${value.name}: ${value.message}`
  }
  return Inspectable.toStringUnknown(value, 0)
}

const isErrorLike = (value: unknown): value is { readonly name: string; readonly message: string } =>
  typeof value === 'object' &&
  value !== null &&
  'name' in value &&
  'message' in value &&
  typeof value.name === 'string' &&
  typeof value.message === 'string'
