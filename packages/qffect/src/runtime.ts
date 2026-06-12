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
import type { InvalidRuntimePolicyError, QffectEnqueueError, QffectStorageError, QffectWorkerError } from './errors'
import { QffectIdGenerator } from './id-generator'
import { isPermanentFailure } from './model'
import type {
  AnyJobDefinition,
  AnyJobHandler,
  EnqueueOptions,
  EnqueueResult,
  JobContext,
  JobDefinition,
  JobFailure,
  JobHandler,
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
  QffectRetentionMaintenanceInterval,
  QffectRuntimePolicies,
  QffectTerminalRetentionPolicy,
} from './policy'
import type { TerminalRetentionBounds } from './policy'
import type { PruneStorageResult, QueueClaimPolicy, StoredJobRecord, TerminalStatePruneRequest } from './storage'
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
   * one was found under the same idempotency key. Typed against the contract
   * alone: enqueue-only processes never link handler code.
   */
  readonly enqueue: <Input>(
    job: JobDefinition<string, Input>,
    input: Input,
    options?: EnqueueOptions,
  ) => Effect.Effect<EnqueueResult, QffectEnqueueError, QffectIdGenerator>
  /**
   * The worker as a `Stream` of `WorkerEvent`s. Nothing is claimed until the
   * stream is consumed. The handlers' requirements union surfaces as the
   * stream's `R`: handler effects run in the fiber that consumes the stream,
   * so services (and `Context.Reference` overrides) provided around that
   * fiber reach the handlers at call time.
   */
  readonly processJobs: <const Handlers extends ReadonlyArray<AnyJobHandler>>(
    options: WorkerOptions & { readonly handlers: Handlers },
  ) => Stream.Stream<WorkerEvent, QffectWorkerError, JobHandler.Requirements<Handlers[number]>>
  /** The long-running managed worker: drains `processJobs` until interrupted. */
  readonly runWorker: <const Handlers extends ReadonlyArray<AnyJobHandler>>(
    options: WorkerOptions & { readonly handlers: Handlers },
  ) => Effect.Effect<void, QffectWorkerError, JobHandler.Requirements<Handlers[number]>>
  /**
   * One terminal-retention maintenance pass: resolves the retention policy
   * from the calling fiber, computes the cutoffs from Effect's clock, and
   * prunes through the storage port. Workers run this on the maintenance
   * cadence; deployments that want cleanup independent of worker lifetimes
   * can run it from an external scheduler instead — same contract, no ad hoc
   * SQL against qffect-owned tables. Returns zero counts without touching
   * storage when retention is fully disabled.
   */
  readonly pruneTerminalRecords: Effect.Effect<PruneStorageResult, QffectStorageError>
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
        enqueue: <Input>(job: JobDefinition<string, Input>, input: Input, enqueueOptions?: EnqueueOptions) =>
          enqueue(registry, storage, job, input, enqueueOptions),
        processJobs: (workerOptions: WorkerHandlerOptions) => processJobs(registry, storage, workerOptions),
        runWorker: (workerOptions: WorkerHandlerOptions) =>
          Stream.runDrain(processJobs(registry, storage, workerOptions)),
        pruneTerminalRecords: pruneTerminalRecords(storage).pipe(
          Effect.map((result) => result ?? { deletedCompleted: 0, deletedFailed: 0 }),
        ),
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

/**
 * The erased shape of the worker entrypoints' options, as the runtime
 * internals consume it. The public methods are generic so the handlers'
 * requirements union can flow out through the stream's `R`; internally the
 * handlers are held type-erased, exactly as the registry holds definitions.
 */
type WorkerHandlerOptions = WorkerOptions & { readonly handlers: ReadonlyArray<AnyJobHandler> }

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

const toStatePruneRequest = (bounds: TerminalRetentionBounds, now: DateTime.Utc): TerminalStatePruneRequest => ({
  ...(bounds.maxAge !== 'unbounded' ? { before: DateTime.subtractDuration(now, bounds.maxAge) } : undefined),
  ...(bounds.maxCount !== 'unbounded' ? { maxCount: bounds.maxCount } : undefined),
})

const hasPruneBounds = (request: TerminalStatePruneRequest): boolean =>
  request.before !== undefined || request.maxCount !== undefined

/**
 * One retention pass: cutoffs come from Effect's clock and the policy
 * references on the calling fiber; adapters only execute the resolved
 * request. Returns `undefined` without touching storage when retention is
 * fully disabled — an explicit operator choice, not the default.
 */
const pruneTerminalRecords = Effect.fn('Qffect.pruneTerminalRecords')(function* (
  storage: QffectStorageService,
): Effect.fn.Return<PruneStorageResult | undefined, QffectStorageError> {
  const policy = yield* QffectTerminalRetentionPolicy
  const now = yield* DateTime.now
  const completed = toStatePruneRequest(policy.completed, now)
  const failed = toStatePruneRequest(policy.failed, now)
  if (!hasPruneBounds(completed) && !hasPruneBounds(failed)) {
    return undefined
  }
  const result = yield* storage.pruneTerminalRecords({
    completed,
    failed,
    batchLimit: policy.pruneBatchLimit,
    now,
  })
  yield* Effect.annotateCurrentSpan({
    'qffect.prune.deleted_completed': result.deletedCompleted,
    'qffect.prune.deleted_failed': result.deletedFailed,
  })
  return result
})

/**
 * Runs a retention pass when the maintenance cadence has elapsed since the
 * last one, surfacing it as a `worker.pruned` event — the stream stays the
 * one observability surface for everything a worker does. The first pass
 * becomes due one cadence interval after the worker starts. Returns no
 * events when the cadence has not elapsed or retention is fully disabled.
 */
const runDueMaintenance = Effect.fn('Qffect.runDueMaintenance')(function* (
  storage: QffectStorageService,
  lastMaintenanceAt: Ref.Ref<DateTime.Utc>,
): Effect.fn.Return<readonly WorkerEvent[], QffectStorageError> {
  const interval = yield* QffectRetentionMaintenanceInterval
  const now = yield* DateTime.now
  const last = yield* Ref.get(lastMaintenanceAt)
  if (DateTime.Order(now, DateTime.addDuration(last, interval)) < 0) {
    return []
  }
  yield* Ref.set(lastMaintenanceAt, now)
  const result = yield* pruneTerminalRecords(storage)
  if (result === undefined) {
    return []
  }
  return [
    {
      type: 'worker.pruned',
      deletedCompleted: result.deletedCompleted,
      deletedFailed: result.deletedFailed,
    },
  ]
})

const processJobs = (
  registry: Registry,
  storage: QffectStorageService,
  options: WorkerHandlerOptions,
): Stream.Stream<WorkerEvent, QffectWorkerError> =>
  Stream.unwrap(
    Effect.gen(function* () {
      const queues = yield* resolveWorkerQueues(registry, options)
      const handlers = yield* validateWorkerHandlers(registry, options.handlers, queues)
      yield* validateWorkerTiming()
      const concurrency = yield* resolveWorkerConcurrency(queues, options)
      const idleEvent: WorkerEvent = {
        type: 'worker.idle',
        queueNames: queues.map((queue) => queue.name),
      }
      const workerId = options.workerId ?? (yield* makeRuntimeToken('qffect-worker'))
      // The idle sleep runs at the START of the poll that follows an empty one,
      // after `worker.idle` has already been emitted. Consumers pulling a finite
      // number of events (e.g. Stream.take under TestClock) never wait on it.
      const wasIdle = yield* Ref.make(false)
      const lastMaintenanceAt = yield* Ref.make(yield* DateTime.now)

      // Each poll claims up to `concurrency` due jobs and runs them as a
      // stream, so a job's events surface as soon as that job settles instead
      // of after the whole batch. Claiming pauses until the batch finishes;
      // continuous per-slot claiming is intentionally not implemented yet.
      const poll = Effect.gen(function* () {
        if (yield* Ref.getAndSet(wasIdle, false)) {
          yield* Effect.sleep(yield* QffectPollInterval)
        }
        const maintenanceEvents = yield* runDueMaintenance(storage, lastMaintenanceAt)
        const claimed = yield* claimDueJobs(storage, queues, concurrency, workerId)
        if (claimed.length === 0) {
          yield* Ref.set(wasIdle, true)
          return Stream.fromIterable([...maintenanceEvents, idleEvent])
        }
        return Stream.concat(
          Stream.fromIterable(maintenanceEvents),
          Stream.fromIterable(claimed).pipe(
            Stream.mapEffect((record) => runClaimedJob(handlers, storage, record), { concurrency, unordered: true }),
            Stream.flattenIterable,
          ),
        )
      })

      return Stream.flatten(Stream.fromEffectRepeat(poll))
    }),
  )

/**
 * Proves, before the first poll, that this worker can run everything it may
 * claim. Claiming is queue-scoped, so a worker polling a queue will claim
 * *any* due job on it; a claimed job without a handler could only be dropped,
 * failed spuriously, or released in a loop — all worse than refusing to
 * start. (Deployment skew — a record whose `jobName` this runtime's registry
 * does not contain at all — is not knowable at startup and stays handled per
 * claimed record by the `unknown-job` release in `runClaimedJob`.)
 */
const validateWorkerHandlers = (
  registry: Registry,
  handlers: ReadonlyArray<AnyJobHandler>,
  queues: readonly QueueClaimPolicy[],
): Effect.Effect<ReadonlyMap<string, AnyJobHandler>, InvalidDefinitionError> => {
  const handlerMap = new Map<string, AnyJobHandler>()
  for (const handler of handlers) {
    const subject = `handler for job ${handler.job.name}`
    if (handlerMap.has(handler.job.name)) {
      return Effect.fail(new InvalidDefinitionError({ subject, reason: 'duplicate handler for the job' }))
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
  (handlers: ReadonlyMap<string, AnyJobHandler>, storage: QffectStorageService, record: ClaimedJobRecord) =>
    Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const handler = handlers.get(record.jobName)
        if (handler === undefined) {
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
            restore(decodeAndRunJob(handler, record, ctx)).pipe(
              Effect.withSpan(`qffect run ${record.jobName}`, { attributes: jobSpanAttributes(record) }),
              Effect.matchCauseEffect({
                onFailure: (cause) => Effect.succeed({ _tag: 'JobFailed' as const, cause }),
                onSuccess: () => Effect.succeed({ _tag: 'JobSucceeded' as const }),
              }),
            ),
            keepClaimAlive(storage, record).pipe(Effect.map(() => ({ _tag: 'ClaimLost' as const }))),
          ),
        ).pipe(Effect.onInterrupt(() => releaseClaimForInterrupt(storage, record)))

        const terminal = yield* handleRunOutcome(storage, handler.job, record, outcome)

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
 * runs the handler. A decode failure — e.g. a schema that evolved since the
 * record was enqueued — fails the attempt like any other job error.
 */
const decodeAndRunJob = (
  handler: AnyJobHandler,
  record: StoredJobRecord,
  ctx: JobContext,
): Effect.Effect<void, unknown> =>
  Effect.gen(function* () {
    const input = yield* Schema.decodeUnknownEffect(handler.job.input)(record.input)
    // The handler map erases the job's input type and the handler's
    // requirements; the decode above re-validated the value against the
    // job's own codec, so the `input` cast only re-crosses the type boundary
    // the map erased. The return-type narrowing from `unknown` requirements
    // re-crosses the other erased boundary: the public `processJobs`
    // signature re-states the real requirements union on the stream, and the
    // handler effect runs here, in the consuming fiber, so those services
    // resolve from that fiber's context at call time.
    yield* handler.run({ input: input as never, ctx }) as Effect.Effect<void, unknown>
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

/** Omitted `queues` defaults to the distinct queues of the provided handlers' jobs. */
const resolveWorkerQueues = (
  registry: Registry,
  options: WorkerHandlerOptions,
): Effect.Effect<readonly QueueClaimPolicy[], UnknownQueueError> => {
  const selected = options.queues ?? [
    ...new Map(options.handlers.map((handler) => [handler.job.queue.name, handler.job.queue] as const)).values(),
  ]
  return Effect.forEach(selected, (queue) => {
    const registered = registry.queues.get(queue.name)
    return registered === undefined
      ? Effect.fail(new UnknownQueueError({ queueName: queue.name }))
      : Effect.succeed({ name: registered.name, concurrency: registered.concurrency })
  })
}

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
