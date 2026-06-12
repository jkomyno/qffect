import {
  Cause,
  Config,
  Context,
  DateTime,
  Duration,
  Effect,
  Inspectable,
  Layer,
  Option,
  Random,
  Ref,
  Schema,
  SchemaIssue,
  Stream,
} from 'effect'
import {
  EnqueueInputError,
  InvalidDefinitionError,
  InvalidEnqueueOptionsError,
  InvalidWorkerOptionsError,
  UnknownJobError,
  UnknownQueueError,
} from './errors'
import type { InvalidRuntimePolicyError, QffectEnqueueError, QffectWorkerError } from './errors'
import { QffectIdGenerator } from './id-generator'
import { isPermanentFailure } from './model'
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
import {
  QffectDefaultJobRetryPolicy,
  QffectHeartbeatInterval,
  QffectLeaseDuration,
  QffectPollInterval,
  QffectRuntimePolicies,
} from './policy'
import type { QueueClaimPolicy, StoredJobRecord } from './storage'
import { QffectStorage, type QffectStorageService } from './storage'
import type { ClaimedJobRecord } from './storage'

/** The runtime registry: every job and every queue this `Qffect` instance may touch. */
export interface QffectOptions {
  readonly jobs: readonly AnyJobDefinition[]
  readonly queues: readonly QueueDefinition[]
}

/** The runtime API exposed by the `Qffect` service. */
export interface QffectService {
  /**
   * Validates `input` against the job's codec, encodes it, and stores a
   * `queued` record. Reports whether a new record was created or an existing
   * one was found under the same idempotency key.
   */
  readonly enqueue: <Input>(
    job: JobDefinition<string, Input, unknown>,
    input: Input,
    options?: EnqueueOptions,
  ) => Effect.Effect<EnqueueResult, QffectEnqueueError, QffectIdGenerator>
  /** The worker as a `Stream` of `WorkerEvent`s. Nothing is claimed until the stream is consumed. */
  readonly processJobs: (options?: WorkerOptions) => Stream.Stream<WorkerEvent, QffectWorkerError>
  /** The long-running managed worker: drains `processJobs` until interrupted. */
  readonly runWorker: (options?: WorkerOptions) => Effect.Effect<void, QffectWorkerError>
}

/**
 * The qffect runtime service: enqueue jobs and run workers against whatever
 * `QffectStorage` layer is provided.
 */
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
  /**
   * Builds the runtime layer: validates the registered definitions, installs
   * the default `QffectIdGenerator`, and resolves `QFFECT_*` runtime policies
   * through `QffectRuntimePolicies.layerConfig`. Requires a `QffectStorage`
   * layer (`qffect/memory`, `qffect/postgres`, or a custom adapter).
   */
  static layer(
    options: QffectOptions,
  ): Layer.Layer<
    Qffect | QffectIdGenerator,
    Config.ConfigError | InvalidDefinitionError | InvalidRuntimePolicyError,
    QffectStorage
  > {
    // The policy layer is *merged* (not just provided): workers read the
    // policy references from their own fiber context at call time, so the
    // config-resolved values must travel with the layer output.
    return Layer.effect(Qffect, Qffect.make(options)).pipe(
      Layer.provideMerge(QffectIdGenerator.layer),
      Layer.provideMerge(QffectRuntimePolicies.layerConfig),
    )
  }
}

interface Registry {
  readonly jobs: ReadonlyMap<string, AnyJobDefinition>
  readonly queues: ReadonlyMap<string, QueueDefinition>
}

type ClaimedJobRunOutcome =
  | { readonly _tag: 'JobSucceeded' }
  | { readonly _tag: 'JobFailed'; readonly cause: Cause.Cause<unknown> }
  | { readonly _tag: 'ClaimLost' }

const makeRegistry = (options: QffectOptions): Registry => ({
  jobs: new Map(options.jobs.map((job) => [job.name, job] as const)),
  queues: new Map(options.queues.map((queue) => [queue.name, queue] as const)),
})

const makeRuntimeToken = Effect.fn('Qffect.makeRuntimeToken')(function* (prefix: string) {
  const now = yield* DateTime.now
  const entropy = yield* Random.nextInt
  const positiveEntropy = entropy < 0 ? -entropy : entropy
  return `${prefix}-${DateTime.toEpochMillis(now).toString(36)}-${positiveEntropy.toString(36)}`
})

const validateWorkerTiming = Effect.fn('Qffect.validateWorkerTiming')(function* (): Effect.fn.Return<
  void,
  InvalidWorkerOptionsError
> {
  const heartbeatInterval = yield* QffectHeartbeatInterval
  const leaseDuration = yield* QffectLeaseDuration
  if (Duration.isGreaterThanOrEqualTo(heartbeatInterval, leaseDuration)) {
    return yield* new InvalidWorkerOptionsError({
      subject: 'heartbeat interval',
      reason: 'must be shorter than the lease duration',
    })
  }
})

/**
 * Rejects misconfigured definitions when the layer is built, so the runtime
 * never has to reinterpret them (e.g. by clamping a non-positive concurrency).
 */
const validateDefinitions = (options: QffectOptions): Effect.Effect<void, InvalidDefinitionError> => {
  const issue = findDefinitionIssue(options)
  return issue === undefined ? Effect.void : Effect.fail(issue)
}

/**
 * Why a user-supplied delay is unusable, or `undefined` when it is fine.
 * `DateTime.addDuration` decodes `Duration.Input` lazily and throws on a
 * malformed value, so every delay must pass this check at its boundary
 * (definition validation, enqueue options) before the runtime stores or
 * schedules with it.
 */
const findDelayIssue = (input: Duration.Input): string | undefined => {
  const decoded = Duration.fromInput(input)
  if (Option.isNone(decoded)) {
    return `must be a valid duration, got ${Inspectable.toStringUnknown(input, 0)}`
  }
  if (!Duration.isFinite(decoded.value)) {
    return 'must be finite'
  }
  if (Duration.isNegative(decoded.value)) {
    return 'must not be negative'
  }
  return undefined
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
    if (queue.retry?.delay !== undefined) {
      const delayIssue = findDelayIssue(queue.retry.delay)
      if (delayIssue !== undefined) {
        return new InvalidDefinitionError({ subject, reason: `retry.delay ${delayIssue}` })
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
    if (!queueNames.has(job.queue.name)) {
      return new InvalidDefinitionError({ subject, reason: `queue ${job.queue.name} is not registered` })
    }
    if (job.retry !== undefined && (!Number.isInteger(job.retry.attempts) || job.retry.attempts < 1)) {
      return new InvalidDefinitionError({
        subject,
        reason: `retry.attempts must be a positive integer, got ${job.retry.attempts}`,
      })
    }
    if (job.retry?.delay !== undefined) {
      const delayIssue = findDelayIssue(job.retry.delay)
      if (delayIssue !== undefined) {
        return new InvalidDefinitionError({ subject, reason: `retry.delay ${delayIssue}` })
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
const resolveWorkerConcurrency = Effect.fn('Qffect.resolveWorkerConcurrency')(function* (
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

  const delay = options?.delay
  if (delay !== undefined) {
    const delayIssue = findDelayIssue(delay)
    if (delayIssue !== undefined) {
      return yield* new InvalidEnqueueOptionsError({ subject: 'delay', reason: delayIssue })
    }
  }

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
      maxAttempts: (yield* resolveRetryPolicy(definition)).attempts,
      enqueuedAt: now,
      runAt: delay !== undefined ? DateTime.addDuration(now, delay) : now,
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

/** A job's `retry` overrides its queue's `retry`; the runtime-wide default is the final fallback. */
const resolveRetryPolicy = Effect.fn('Qffect.resolveRetryPolicy')(function* (job: AnyJobDefinition) {
  const policy = job.retry ?? job.queue.retry
  if (policy === undefined) {
    return yield* QffectDefaultJobRetryPolicy
  }
  return {
    attempts: policy.attempts,
    // Definition validation already proved this delay decodes, so the unsafe
    // decode cannot throw here.
    delay: policy.delay !== undefined ? Duration.fromInputUnsafe(policy.delay) : Duration.zero,
  }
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
      yield* validateWorkerTiming()
      const concurrency = yield* resolveWorkerConcurrency(queues, options)
      const idleEvent: WorkerEvent = {
        type: 'worker.idle',
        queueNames: queues.map((queue) => queue.name),
      }
      const workerId = options?.workerId ?? (yield* makeRuntimeToken('qffect-worker'))
      // The idle sleep runs at the START of the poll that follows an empty one,
      // after `worker.idle` has already been emitted. Consumers pulling a finite
      // number of events (e.g. Stream.take under TestClock) never wait on it.
      const wasIdle = yield* Ref.make(false)

      // Each poll claims up to `concurrency` due jobs and runs them as a
      // stream, so a job's events surface as soon as that job settles instead
      // of after the whole batch. Claiming pauses until the batch finishes;
      // continuous per-slot claiming is intentionally not implemented yet.
      const poll = Effect.gen(function* () {
        if (yield* Ref.getAndSet(wasIdle, false)) {
          yield* Effect.sleep(yield* QffectPollInterval)
        }
        const claimed = yield* claimDueJobs(storage, queues, concurrency, workerId)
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
  workerId: string,
) {
  const leaseDuration = yield* QffectLeaseDuration
  const claimed: ClaimedJobRecord[] = []
  while (claimed.length < limit) {
    const now = yield* DateTime.now
    const leaseToken = yield* makeRuntimeToken('qffect-lease')
    const record = yield* storage.claim({
      queues,
      now,
      workerId,
      leaseToken,
      leaseExpiresAt: DateTime.addDuration(now, leaseDuration),
    })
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
  (registry: Registry, storage: QffectStorageService, record: ClaimedJobRecord) =>
    Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const job = registry.jobs.get(record.jobName)
        if (job === undefined) {
          // Shared storage can hold records enqueued by runtimes with a wider
          // registry. Release the claim instead of permanently failing data
          // this worker is not authoritative enough to interpret.
          const releasedAt = yield* DateTime.now
          const pollInterval = yield* QffectPollInterval
          const outcome = yield* storage.release({
            ...claimFor(record),
            releasedAt,
            runAt: DateTime.addDuration(releasedAt, pollInterval),
          })
          return [outcome === 'stale' ? lostEvent(record) : lostEvent(record, 'unknown-job')]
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

        const outcome = yield* restore(
          Effect.raceFirst(
            restore(decodeAndRunJob(job, record, ctx)).pipe(
              Effect.withSpan(`qffect run ${record.jobName}`, { attributes: jobSpanAttributes(record) }),
              Effect.matchCauseEffect({
                onFailure: (cause) => Effect.succeed({ _tag: 'JobFailed' as const, cause }),
                onSuccess: () => Effect.succeed({ _tag: 'JobSucceeded' as const }),
              }),
            ),
            keepClaimAlive(storage, record).pipe(Effect.map(() => ({ _tag: 'ClaimLost' as const }))),
          ),
        ).pipe(Effect.onInterrupt(() => releaseClaimForInterrupt(storage, record)))

        const terminal = yield* handleRunOutcome(storage, job, record, outcome)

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

const handleRunOutcome = Effect.fn('Qffect.handleRunOutcome')(function* (
  storage: QffectStorageService,
  job: AnyJobDefinition,
  record: ClaimedJobRecord,
  outcome: ClaimedJobRunOutcome,
): Effect.fn.Return<WorkerEvent, QffectWorkerError> {
  switch (outcome._tag) {
    case 'JobSucceeded':
      return yield* recordCompletion(storage, record)
    case 'JobFailed':
      return yield* Cause.hasInterruptsOnly(outcome.cause)
        ? releaseClaim(storage, record)
        : recordFailure(storage, job, record, outcome.cause)
    case 'ClaimLost':
      return lostEvent(record)
  }
})

const claimFor = (record: ClaimedJobRecord) => ({
  jobId: record.jobId,
  workerId: record.workerId,
  leaseToken: record.leaseToken,
})

const keepClaimAlive = Effect.fn('Qffect.keepClaimAlive')(function* (
  storage: QffectStorageService,
  record: ClaimedJobRecord,
): Effect.fn.Return<void, QffectWorkerError> {
  const interval = yield* QffectHeartbeatInterval
  const leaseDuration = yield* QffectLeaseDuration
  while (true) {
    yield* Effect.sleep(interval)
    const now = yield* DateTime.now
    const outcome = yield* storage.heartbeat({
      ...claimFor(record),
      now,
      leaseExpiresAt: DateTime.addDuration(now, leaseDuration),
    })
    if (outcome === 'stale') {
      return
    }
  }
})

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
const releaseClaim = Effect.fn('Qffect.releaseClaim')(function* (
  storage: QffectStorageService,
  record: ClaimedJobRecord,
): Effect.fn.Return<never, QffectWorkerError> {
  yield* releaseClaimForInterrupt(storage, record)
  return yield* Effect.interrupt
})

const releaseClaimForInterrupt = Effect.fn('Qffect.releaseClaimForInterrupt')(function* (
  storage: QffectStorageService,
  record: ClaimedJobRecord,
): Effect.fn.Return<void, QffectWorkerError> {
  const releasedAt = yield* DateTime.now
  yield* storage.release({ ...claimFor(record), releasedAt, runAt: releasedAt })
})

const recordCompletion = Effect.fn('Qffect.recordCompletion')(function* (
  storage: QffectStorageService,
  record: ClaimedJobRecord,
): Effect.fn.Return<WorkerEvent, QffectWorkerError> {
  const completedAt = yield* DateTime.now
  const outcome = yield* storage.complete({ ...claimFor(record), completedAt })
  if (outcome === 'stale') {
    return lostEvent(record)
  }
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
  record: ClaimedJobRecord,
  cause: Cause.Cause<unknown>,
): Effect.fn.Return<WorkerEvent, QffectWorkerError> {
  const failure = jobFailureFromCause(cause)

  // Effect doctrine: only expected errors are retried. A defect is a bug —
  // re-running the job cannot fix it — so it fails immediately regardless of
  // remaining attempts, and an expected error marked `PermanentFailure`
  // declares that re-running cannot change the outcome either. (Pure
  // interruptions never reach this function: the worker releases those
  // claims without consuming an attempt.)
  if (failure.kind !== 'expected' || isPermanentFailure(failure.error) || record.attempt >= record.maxAttempts) {
    const failedAt = yield* DateTime.now
    const outcome = yield* storage.fail({ ...claimFor(record), failedAt, failure })
    if (outcome === 'stale') {
      return lostEvent(record)
    }
    return failedEvent(record, failure)
  }

  const now = yield* DateTime.now
  const delay = (yield* resolveRetryPolicy(job)).delay
  const nextRunAt = DateTime.addDuration(now, delay)
  const outcome = yield* storage.retry({
    ...claimFor(record),
    retriedAt: now,
    attempt: record.attempt + 1,
    runAt: nextRunAt,
  })
  if (outcome === 'stale') {
    return lostEvent(record)
  }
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

const lostEvent = (record: StoredJobRecord, reason: 'stale-claim' | 'unknown-job' = 'stale-claim'): WorkerEvent => ({
  type: 'job.lost',
  jobId: record.jobId,
  jobName: record.jobName,
  queueName: record.queueName,
  attempt: record.attempt,
  reason,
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
 * expected errors because they indicate a bug rather than a domain failure,
 * and among expected errors a `PermanentFailure` wins because it alone
 * settles the job — the recorded error must be the one that decided.
 */
const jobFailureFromCause = (cause: Cause.Cause<unknown>): JobFailure => {
  const message = renderCause(cause)
  const die = cause.reasons.find(Cause.isDieReason)
  if (die !== undefined) {
    return { kind: 'defect', message, defect: die.defect }
  }
  const fails = cause.reasons.filter(Cause.isFailReason)
  const fail = fails.find((reason) => isPermanentFailure(reason.error)) ?? fails[0]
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
  if (Schema.isSchemaError(value)) {
    // SchemaError does not extend Error, but its `message` getter already
    // renders the full issue tree — better than a structural dump.
    return `${value.name}: ${value.message}`
  }
  return Inspectable.toStringUnknown(value, 0)
}
