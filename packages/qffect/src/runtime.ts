import {
  Array as Arr,
  Cause,
  Config,
  Context,
  DateTime,
  Duration,
  Effect,
  Fiber,
  Inspectable,
  Latch,
  Layer,
  Queue,
  Random,
  Ref,
  Result,
  Schema,
  SchemaIssue,
  Stream,
} from 'effect'
import {
  EnqueueInputError,
  InvalidDefinitionError,
  InvalidEnqueueOptionsError,
  InvalidWorkerOptionsError,
  JobTimeoutError,
  UnknownJobError,
  UnknownQueueError,
} from './errors'
import type { InvalidRuntimePolicyError, QffectEnqueueError, QffectStorageError, QffectWorkerError } from './errors'
import { QffectIdGenerator } from './id-generator'
import { isBatchHandler, isPermanentFailure } from './model'
import type {
  AnyBatchJobHandler,
  AnyJobDefinition,
  AnyJobHandler,
  AnyWorkerHandler,
  BatchJobItem,
  BatchJobResult,
  EnqueueAllEntry,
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
import {
  computeRetryDelay,
  findDurationIssue,
  findPositiveDurationIssue,
  findRetryPolicyIssue,
  resolveRetryPolicy as resolveRetryPolicySnapshot,
} from './retry'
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
   * Enqueues a whole batch for one job contract in a single atomic write.
   * Behaves exactly as calling `enqueue` for each entry in order — same
   * validation, same per-name idempotency, same persisted record — except the
   * writes are atomic: after a failure of any kind, storage holds none of the
   * batch. The result is positional, one `EnqueueResult` per entry in entry
   * order; within-batch duplicate keys resolve like sequential calls (the first
   * inserts, later ones report `'idempotent'` with its job id), and a dedup
   * stays a success variant. An invalid entry fails the whole call before any
   * write, naming the entry's position. Typed against the contract alone, like
   * `enqueue`.
   */
  readonly enqueueAll: <Input>(
    job: JobDefinition<string, Input>,
    entries: Arr.NonEmptyReadonlyArray<EnqueueAllEntry<Input>>,
  ) => Effect.Effect<Arr.NonEmptyReadonlyArray<EnqueueResult>, QffectEnqueueError, QffectIdGenerator>
  /**
   * The worker as a `Stream` of `WorkerEvent`s. Nothing is claimed until the
   * stream is consumed. The handlers — individual or batch, one per job — are
   * the worker's registry; their requirements union surfaces as the stream's
   * `R`: handler effects run in the fiber that consumes the stream, so
   * services (and `Context.Reference` overrides) provided around that fiber
   * reach the handlers at call time.
   */
  readonly processJobs: <const Handlers extends ReadonlyArray<AnyWorkerHandler>>(
    options: WorkerOptions & { readonly handlers: Handlers },
  ) => Stream.Stream<WorkerEvent, QffectWorkerError, JobHandler.Requirements<Handlers[number]>>
  /** The long-running managed worker: drains `processJobs` until interrupted. */
  readonly runWorker: <const Handlers extends ReadonlyArray<AnyWorkerHandler>>(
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
        enqueueAll: <Input>(
          job: JobDefinition<string, Input>,
          entries: Arr.NonEmptyReadonlyArray<EnqueueAllEntry<Input>>,
        ) => enqueueAll(registry, storage, job, entries),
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
type WorkerHandlerOptions = WorkerOptions & { readonly handlers: ReadonlyArray<AnyWorkerHandler> }

type ClaimedJobRunOutcome =
  | { readonly _tag: 'JobSucceeded' }
  | { readonly _tag: 'JobFailed'; readonly cause: Cause.Cause<unknown> }
  | { readonly _tag: 'ClaimLost' }

type BatchRunOutcome =
  | { readonly _tag: 'BatchReturned'; readonly results: readonly BatchJobResult<unknown>[] }
  | { readonly _tag: 'BatchFailed'; readonly cause: Cause.Cause<unknown> }
  | { readonly _tag: 'ClaimLost' }

/**
 * One concurrently runnable piece of a claim set: an individual record for an
 * individual handler, a claim-ordered group of at most `maxSize` records for
 * a batch handler, or an `unknown-job` release. Units never share records, so
 * a unit holds one worker slot per record and the records in flight stay
 * bounded by the worker concurrency — the guarantee is counted in records,
 * not handler calls (ADR-0020).
 */
type ExecutionUnit =
  | { readonly _tag: 'SingleJob'; readonly handler: AnyJobHandler; readonly record: ClaimedJobRecord }
  | {
      readonly _tag: 'BatchCall'
      readonly handler: AnyBatchJobHandler
      readonly records: Arr.NonEmptyReadonlyArray<ClaimedJobRecord>
    }
  | { readonly _tag: 'UnknownJob'; readonly record: ClaimedJobRecord }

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

// The bounds of PostgreSQL's `integer` column type: priorities outside them
// could not round-trip through the durable adapter exactly.
const INT32_MIN = -2_147_483_648
const INT32_MAX = 2_147_483_647

/**
 * Why a user-supplied priority is unusable, or `undefined` when it is fine.
 * Rejected, never clamped or rounded (ADR-0023): int32 keeps both adapters
 * exact and free of float comparison edge cases.
 */
const findPriorityIssue = (priority: number): string | undefined =>
  Number.isInteger(priority) && priority >= INT32_MIN && priority <= INT32_MAX
    ? undefined
    : `must be an integer in the signed 32-bit range, got ${priority}`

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
    if (!queueNames.has(job.queue.name)) {
      return new InvalidDefinitionError({ subject, reason: `queue ${job.queue.name} is not registered` })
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
  const record = yield* prepareEnqueueRecord(definition, input, options)
  // The single-record path is the batch port with one record (ADR-0024):
  // there is one insert operation, so the two paths cannot drift.
  const [result] = yield* storage.enqueueBatch({ records: [record] })

  yield* Effect.annotateCurrentSpan({
    ...jobSpanAttributes({
      jobId: result.jobId,
      jobName: definition.name,
      queueName: definition.queue.name,
      ...(record.idempotencyKey !== undefined ? { idempotencyKey: record.idempotencyKey } : undefined),
    }),
    'qffect.enqueue.outcome': result.outcome,
  })

  return result
})

/**
 * Enqueues a whole batch for one contract through the one batch insert
 * (ADR-0024). Behaves as `enqueue` per entry, in order, with atomic writes:
 * every entry is validated and assembled into a record *before* storage is
 * touched, so one invalid entry fails the call — carrying its position — with
 * nothing written, and the positional result pairs each entry with its
 * outcome.
 */
const enqueueAll = Effect.fn('Qffect.enqueueAll')(function* (
  registry: Registry,
  storage: QffectStorageService,
  job: AnyJobDefinition,
  entries: Arr.NonEmptyReadonlyArray<EnqueueAllEntry<unknown>>,
) {
  // Resolved once: every entry shares the one registered contract.
  const definition = yield* ensureRegisteredJob(registry, job.name)
  const records = yield* Effect.forEach(entries, (entry, index) =>
    prepareEnqueueRecord(definition, entry.input, entry.options, `entries[${index}]`),
  )
  const results = yield* storage.enqueueBatch({ records })

  const enqueuedCount = results.reduce((count, result) => count + (result.outcome === 'enqueued' ? 1 : 0), 0)
  yield* Effect.annotateCurrentSpan({
    'qffect.job.name': definition.name,
    'qffect.queue.name': definition.queue.name,
    'qffect.enqueue.batch_size': results.length,
    'qffect.enqueue.enqueued_count': enqueuedCount,
    'qffect.enqueue.idempotent_count': results.length - enqueuedCount,
  })

  return results
})

/**
 * Validates one entry against the job contract and assembles its `queued`
 * record — encode the input, check the options, resolve the retry snapshot and
 * effective priority (ADR-0019, ADR-0023), generate the job id — without
 * touching storage. `enqueue` and `enqueueAll` share it so the two paths cannot
 * drift. `entryLabel` names the entry's position in batch errors; it is absent
 * on the single-record path, which keeps its exact, unprefixed error shape.
 */
const prepareEnqueueRecord = Effect.fn('Qffect.prepareEnqueueRecord')(function* (
  definition: AnyJobDefinition,
  input: unknown,
  options?: EnqueueOptions,
  entryLabel?: string,
): Effect.fn.Return<StoredJobRecord, EnqueueInputError | InvalidEnqueueOptionsError, QffectIdGenerator> {
  const encoded = yield* encodeJobInput(definition, input, entryLabel)

  const delay = options?.delay
  if (delay !== undefined) {
    const delayIssue = findDurationIssue(delay)
    if (delayIssue !== undefined) {
      return yield* new InvalidEnqueueOptionsError({ subject: optionSubject('delay', entryLabel), reason: delayIssue })
    }
  }

  const priorityOverride = options?.priority
  if (priorityOverride !== undefined) {
    const priorityIssue = findPriorityIssue(priorityOverride)
    if (priorityIssue !== undefined) {
      return yield* new InvalidEnqueueOptionsError({
        subject: optionSubject('priority', entryLabel),
        reason: priorityIssue,
      })
    }
  }

  const now = yield* DateTime.now
  const makeJobId = yield* QffectIdGenerator
  const jobId = yield* makeJobId()
  const idempotencyKey = options?.idempotency?.key
  const retryPolicy = yield* resolveRetryPolicy(definition)
  // The whole precedence chain — enqueue override, contract value, `0` — is
  // consumed here and persisted with the record (ADR-0023), the same
  // resolution moment as the retry snapshot: redeploying with different
  // definitions never reorders records already stored.
  const priority = priorityOverride ?? definition.priority ?? 0

  return {
    jobId,
    jobName: definition.name,
    queueName: definition.queue.name,
    input: encoded,
    state: 'queued',
    attempt: 1,
    maxAttempts: retryPolicy.attempts,
    retryPolicy,
    priority,
    enqueuedAt: now,
    runAt: delay !== undefined ? DateTime.addDuration(now, delay) : now,
    ...(idempotencyKey !== undefined ? { idempotencyKey } : undefined),
  }
})

/** Names an enqueue option's failing subject, prefixed with the entry position in batch errors. */
const optionSubject = (subject: string, entryLabel?: string): string =>
  entryLabel === undefined ? subject : `${entryLabel}.${subject}`

/**
 * A job's `retry` overrides its queue's `retry`; the runtime-wide default is
 * the final fallback. The whole precedence chain is consumed here, at enqueue
 * time, in the producing process's environment (ADR-0019): the result is the
 * snapshot stored with the record, so a later deploy or worker-side policy
 * layer never changes the retry behavior of records already stored.
 */
const resolveRetryPolicy = Effect.fn('Qffect.resolveRetryPolicy')(function* (job: AnyJobDefinition) {
  const policy = job.retry ?? job.queue.retry
  if (policy === undefined) {
    return yield* QffectDefaultJobRetryPolicy
  }
  // Definition validation already proved this policy is well-formed, so the
  // unsafe duration decodes inside resolution cannot throw here.
  return resolveRetryPolicySnapshot(policy)
})

const formatSchemaIssues = SchemaIssue.makeFormatterStandardSchemaV1()

/**
 * Validates the enqueue input against the job's codec and returns its
 * *encoded* form — the serializable representation that storage persists.
 * Workers decode it back through the same codec before running the job.
 * `entryLabel` prefixes each issue path with the batch entry's position; it is
 * absent on the single-record path, which keeps its exact issue paths.
 */
const encodeJobInput = (
  job: AnyJobDefinition,
  input: unknown,
  entryLabel?: string,
): Effect.Effect<unknown, EnqueueInputError> =>
  Schema.encodeUnknownEffect(job.input, { errors: 'all' })(input).pipe(
    Effect.mapError(
      (error) =>
        new EnqueueInputError({
          jobName: job.name,
          issues: formatSchemaIssues(error.issue).issues.map((issue) => {
            const path =
              issue.path !== undefined && issue.path.length > 0 ? issue.path.map(String).join('.') : undefined
            const location = [entryLabel, path].filter((part) => part !== undefined).join('.')
            return location.length > 0 ? `${location}: ${issue.message}` : issue.message
          }),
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
      const lastMaintenanceAt = yield* Ref.make(yield* DateTime.now)

      // The worker claims whenever it has free slots, not when the previous
      // claim set settles (ADR-0022): one long-lived callback stream per
      // worker carries every event until teardown or failure. The stream's
      // queue is bounded by the worker concurrency with the `suspend`
      // strategy, and a unit's slots free only once its events have been
      // accepted — so a consumer that stops pulling stops the worker from
      // claiming within one buffer of undelivered events.
      return Stream.callback<WorkerEvent, QffectWorkerError>(
        (queue) =>
          Effect.gen(function* () {
            // Worker-scoped ownership (ADR-0021, lifted from poll scope to
            // worker scope): one fiber collection, one active claim set, one
            // closing drain for the worker's lifetime. Each structure has a
            // single write path — fibers enter at fork and leave through
            // their exit observer; claims enter inside the uninterruptible
            // claim step and leave when their unit reports them settled.
            const unitFibers = new Set<Fiber.Fiber<void>>()
            const activeClaims = new Map<JobId, ClaimedJobRecord>()
            // Slots are the unit of accounting, counted in records: a batch
            // call of `n` records holds `n` slots, and they stay held until
            // every record has settled *and* its events were accepted by the
            // stream's queue, so records in flight never exceed the worker
            // concurrency.
            let heldSlots = 0
            const slotsFreed = yield* Latch.make(false)
            const context = yield* Effect.context<never>()
            const runFork = Effect.runForkWith(context)

            const forkUnit = (unit: ExecutionUnit): void => {
              const records = unit._tag === 'BatchCall' ? unit.records : [unit.record]
              const fiber = runFork(
                runExecutionUnit(storage, unit).pipe(
                  Effect.matchCauseEffect({
                    onFailure: (cause) => Queue.failCause(queue, cause).pipe(Effect.asVoid),
                    onSuccess: (events) =>
                      Effect.gen(function* () {
                        // Every record of this unit has settled, so the
                        // teardown sweep no longer owes it a release.
                        yield* Effect.sync(() => {
                          for (const record of records) {
                            activeClaims.delete(record.jobId)
                          }
                        })
                        // Refill is gated on event delivery: this offer
                        // suspends while the consumer is not pulling, and the
                        // unit's slots stay held until it completes.
                        yield* Queue.offerAll(queue, events)
                        yield* Effect.sync(() => {
                          heldSlots -= records.length
                        })
                        yield* slotsFreed.open
                      }),
                  }),
                ),
              )
              unitFibers.add(fiber)
              // The observer fires immediately for an already-exited fiber,
              // so a unit that completes before this line cannot linger.
              fiber.addObserver(() => unitFibers.delete(fiber))
            }

            // At most one `claimBatch` is in flight per worker, sized by the
            // slots free at that moment; slots freed while a claim is in
            // flight are picked up by the next claim, so refills coalesce
            // under load into fewer, larger claims.
            const claimLoop = Effect.gen(function* () {
              // The idle sleep runs at the START of the claim attempt that
              // follows a whole-worker-idle one, after `worker.idle` has been
              // emitted. Consumers pulling a finite number of events (e.g.
              // Stream.take under TestClock) never wait on it.
              let wasIdle = false
              while (true) {
                if (wasIdle) {
                  wasIdle = false
                  yield* Effect.sleep(yield* QffectPollInterval)
                }
                yield* Queue.offerAll(queue, yield* runDueMaintenance(storage, lastMaintenanceAt))

                // Close the latch before reading the slot count: a unit that
                // settles in between reopens it, so the waits below cannot
                // miss the wake.
                yield* slotsFreed.close
                if (heldSlots >= concurrency) {
                  yield* slotsFreed.await
                  continue
                }

                // Claiming and forking are one uninterruptible step
                // (ADR-0021): once `claimBatch` succeeds, responsibility for
                // every claimed record rests with this worker — with the unit
                // fibers while they run, and with the teardown drain for the
                // windows interruption can reach first.
                const claimedCount = yield* Effect.uninterruptible(
                  Effect.gen(function* () {
                    const claimed = yield* claimDueJobs(storage, queues, concurrency - heldSlots, workerId)
                    yield* Effect.sync(() => {
                      heldSlots += claimed.length
                      for (const record of claimed) {
                        activeClaims.set(record.jobId, record)
                      }
                      for (const unit of planExecution(handlers, claimed)) {
                        forkUnit(unit)
                      }
                    })
                    return claimed.length
                  }),
                )

                if (claimedCount === 0) {
                  if (heldSlots === 0) {
                    // Idle is a whole-worker condition: every slot is free,
                    // nothing is in flight, and storage had nothing due.
                    yield* Queue.offerAll(queue, [idleEvent])
                    wasIdle = true
                  } else {
                    // Busy, not idle: claim again when a unit settles or the
                    // poll interval elapses, whichever comes first.
                    yield* Effect.raceFirst(slotsFreed.await, Effect.sleep(yield* QffectPollInterval))
                  }
                }
              }
            }).pipe(
              // Interruption is teardown, not failure; anything else — a
              // claim or maintenance storage error — fails the stream.
              Effect.catchCause((cause) =>
                Cause.hasInterruptsOnly(cause)
                  ? Effect.failCause(cause)
                  : Queue.failCause(queue, cause).pipe(Effect.asVoid),
              ),
            )

            // The closing drain: stop claiming first, then interrupt the unit
            // fibers and await their exits — each started unit masks its
            // settlement, so awaiting exits is awaiting settlement or
            // claim-loss reporting — then release-sweep whatever the drained
            // units still owed. Releases are token-conditional, so sweeping a
            // record a unit already settled is a no-op, and a worker whose
            // units all reported sweeps nothing.
            let closed = false
            let loopFiber: Fiber.Fiber<void, QffectWorkerError> | undefined
            yield* Effect.addFinalizer(() =>
              Effect.gen(function* () {
                // Marking the worker closed and reading the loop fiber is one
                // synchronous step, so a teardown that lands between the
                // finalizer registration and the fork below finds either no
                // fiber and forbids the fork, or the fiber it must drain.
                const fiber = yield* Effect.sync(() => {
                  closed = true
                  return loopFiber
                })
                if (fiber !== undefined) {
                  // Waits out an in-flight uninterruptible claim+fork step,
                  // so a refill that raced the interruption still hands its
                  // records to the drain below.
                  yield* Fiber.interrupt(fiber)
                }
                yield* Fiber.interruptAll([...unitFibers])
                const records = [...activeClaims.values()]
                if (records.length === 0) {
                  return
                }
                yield* releaseClaims(storage, records).pipe(
                  // Teardown consumers may already be gone, so the queue
                  // failure can go unobserved; the log is the only guaranteed
                  // signal that these records now wait on expired-lease
                  // recovery.
                  Effect.catchCause((cause) =>
                    Effect.logWarning(
                      'qffect worker teardown failed to release claimed records; expired-lease recovery will reclaim them',
                      cause,
                    ).pipe(Effect.andThen(Queue.failCause(queue, cause)), Effect.asVoid),
                  ),
                )
              }),
            )
            yield* Effect.sync(() => {
              if (!closed) {
                loopFiber = runFork(claimLoop)
              }
            })
          }),
        { bufferSize: concurrency, strategy: 'suspend' },
      )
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

/**
 * One `claimBatch` per claim attempt, demand-sized by the worker's free slots
 * (ADR-0022): storage selects the whole claim set as one atomic operation,
 * and one lease token covers every record it returns — settlement still
 * matches per record by job id, worker id, and token (ADR-0020).
 */
const claimDueJobs = Effect.fn('Qffect.claimDueJobs')(function* (
  storage: QffectStorageService,
  queues: readonly QueueClaimPolicy[],
  limit: number,
  workerId: string,
) {
  const leaseDuration = yield* QffectLeaseDuration
  const now = yield* DateTime.now
  const leaseToken = yield* makeRuntimeToken('qffect-lease')
  return yield* storage.claimBatch({
    queues,
    now,
    workerId,
    leaseToken,
    leaseExpiresAt: DateTime.addDuration(now, leaseDuration),
    maxCount: limit,
  })
})

/**
 * Partitions one claim set into `ExecutionUnit`s: records for batch handlers
 * group by job name in claim order and chunk into groups of at most
 * `batch.maxSize`; everything else stays an individual unit. Grouping is per
 * claim — a refill's records never merge with records from earlier claims.
 */
const planExecution = (
  handlers: ReadonlyMap<string, AnyWorkerHandler>,
  claimed: readonly ClaimedJobRecord[],
): readonly ExecutionUnit[] => {
  const units: ExecutionUnit[] = []
  const groups = new Map<string, { readonly handler: AnyBatchJobHandler; readonly records: ClaimedJobRecord[] }>()
  for (const record of claimed) {
    const handler = handlers.get(record.jobName)
    if (handler === undefined) {
      units.push({ _tag: 'UnknownJob', record })
    } else if (isBatchHandler(handler)) {
      const group = groups.get(record.jobName) ?? { handler, records: [] }
      group.records.push(record)
      groups.set(record.jobName, group)
    } else {
      units.push({ _tag: 'SingleJob', handler, record })
    }
  }
  for (const group of groups.values()) {
    for (const records of Arr.chunksOf(group.records, group.handler.batch.maxSize)) {
      units.push({ _tag: 'BatchCall', handler: group.handler, records })
    }
  }
  return units
}

/** The execution timeout a worker enforces for a handler, whichever shape it is (ADR-0025). */
const handlerExecutionTimeout = (handler: AnyWorkerHandler): Duration.Input | undefined =>
  isBatchHandler(handler) ? handler.batch.timeout : handler.timeout

/**
 * Bounds one handler call by its declared timeout (ADR-0025). On expiry the
 * run is interrupted and its exit *awaited* — qffect never settles a record
 * whose handler may still be applying side effects — and only then does the
 * effect fail with a typed `JobTimeoutError`, so the record settles through the
 * ordinary expected-failure path (retry under the policy snapshot, terminal on
 * exhaustion). Interruption is therefore cooperative: a masked handler extends
 * the effective bound until its mask ends. An absent timeout leaves the run
 * unbounded, byte-for-byte the prior behavior. `Effect.timeoutOrElse` is itself
 * the `raceFirst(run, sleep)` this layers onto the unit's existing race.
 */
const withExecutionTimeout = <A>(
  run: Effect.Effect<A, unknown>,
  timeout: Duration.Input | undefined,
  jobName: string,
): Effect.Effect<A, unknown> =>
  timeout === undefined
    ? run
    : Effect.timeoutOrElse(run, {
        duration: timeout,
        // Validated positive and finite at worker startup, so `toMillis` here
        // cannot throw and the budget is a clean number for the error payload.
        orElse: () => Effect.fail(new JobTimeoutError({ jobName, timeoutMillis: Duration.toMillis(timeout) })),
      })

const runExecutionUnit = (
  storage: QffectStorageService,
  unit: ExecutionUnit,
): Effect.Effect<readonly WorkerEvent[], QffectWorkerError> => {
  switch (unit._tag) {
    case 'SingleJob':
      return runClaimedJob(unit.handler, storage, unit.record)
    case 'BatchCall':
      return runClaimedBatch(unit.handler, storage, unit.records)
    case 'UnknownJob':
      return runUnknownJob(storage, unit.record)
  }
}

/**
 * Releases a claim for a job name outside this worker's registry. Shared
 * storage can hold records enqueued by runtimes with a wider registry;
 * releasing leaves the data to a worker authoritative enough to interpret it.
 * Uninterruptible like every settlement write: a torn release would hold
 * queue capacity until the lease expired.
 */
const runUnknownJob = Effect.fn('Qffect.runUnknownJob')((storage: QffectStorageService, record: ClaimedJobRecord) =>
  Effect.uninterruptible(
    Effect.gen(function* () {
      const releasedAt = yield* DateTime.now
      const pollInterval = yield* QffectPollInterval
      const outcome = yield* storage.release({
        ...claimFor(record),
        releasedAt,
        runAt: DateTime.addDuration(releasedAt, pollInterval),
      })
      return [outcome === 'stale' ? lostEvent(record) : lostEvent(record, 'unknown-job')]
    }),
  ),
)

/**
 * Runs one claimed job and records its outcome. Everything except the job
 * itself is uninterruptible: once a record is claimed, the storage write that
 * settles it (complete, retry, fail, or release) must happen even when the
 * worker fiber is interrupted — otherwise the record would stay `running` and
 * consume queue capacity forever.
 */
const runClaimedJob = Effect.fn('Qffect.runClaimedJob')(
  (handler: AnyJobHandler, storage: QffectStorageService, record: ClaimedJobRecord) =>
    Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const startedAt = yield* DateTime.now
        const ctx = jobContextFor(record, startedAt)

        const outcome = yield* restore(
          Effect.raceFirst(
            withExecutionTimeout(restore(decodeAndRunJob(handler, record, ctx)), handler.timeout, record.jobName).pipe(
              Effect.withSpan(`qffect run ${record.jobName}`, { attributes: jobSpanAttributes(record) }),
              Effect.matchCauseEffect({
                onFailure: (cause) => Effect.succeed({ _tag: 'JobFailed' as const, cause }),
                onSuccess: () => Effect.succeed({ _tag: 'JobSucceeded' as const }),
              }),
            ),
            keepClaimsAlive(storage, [record]).pipe(Effect.map(() => ({ _tag: 'ClaimLost' as const }))),
          ),
        ).pipe(Effect.onInterrupt(() => releaseClaims(storage, [record])))

        const terminal = yield* handleRunOutcome(storage, record, outcome)

        return [claimedEvent(record), startedEvent(record), terminal] satisfies readonly WorkerEvent[]
      }),
    ),
)

/**
 * Runs one batch handler call over a claim-ordered group of records for one
 * job and settles every record independently (ADR-0020). The same
 * interruptibility discipline as `runClaimedJob` applies, to the whole group:
 * only the decode/run race is interruptible, every settlement write is not.
 */
const runClaimedBatch = Effect.fn('Qffect.runClaimedBatch')(
  (handler: AnyBatchJobHandler, storage: QffectStorageService, records: Arr.NonEmptyReadonlyArray<ClaimedJobRecord>) =>
    Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const startedAt = yield* DateTime.now
        const events: WorkerEvent[] = records.flatMap((record) => [claimedEvent(record), startedEvent(record)])

        // Decode every record before the handler runs. A record whose payload
        // no longer decodes settles through the ordinary expected-failure
        // path and never reaches the handler, so one bad record cannot poison
        // the decoded rest of the group.
        const decoded: { readonly record: ClaimedJobRecord; readonly item: BatchJobItem<never> }[] = []
        for (const record of records) {
          const input = yield* Effect.result(Schema.decodeUnknownEffect(handler.job.input)(record.input))
          if (Result.isSuccess(input)) {
            // The handler map erased the job's input type; the decode above
            // re-validated the value against the job's own codec, so the cast
            // only re-crosses the type boundary the map erased — exactly as
            // in the individual path.
            decoded.push({ record, item: { input: input.success as never, ctx: jobContextFor(record, startedAt) } })
          } else {
            events.push(yield* recordFailure(storage, record, Cause.fail(input.failure)))
          }
        }

        const items = decoded.map((entry) => entry.item)
        if (!Arr.isReadonlyArrayNonEmpty(items)) {
          return events
        }
        const decodedRecords = decoded.map((entry) => entry.record)

        // The `unknown` requirements narrowing re-crosses the other erased
        // boundary, exactly as `decodeAndRunJob` documents: the public
        // `processJobs` signature re-states the real requirements union on
        // the stream, and the handler effect runs in a unit fiber forked
        // with the polling fiber's captured context, so those services
        // resolve from the consumer-provided context.
        const run = handler.run({ items }) as Effect.Effect<readonly BatchJobResult<unknown>[], unknown>
        const outcome: BatchRunOutcome = yield* restore(
          Effect.raceFirst(
            withExecutionTimeout(restore(run), handler.batch.timeout, handler.job.name).pipe(
              Effect.withSpan(`qffect run-batch ${handler.job.name}`, {
                attributes: {
                  'qffect.job.name': handler.job.name,
                  'qffect.queue.name': handler.job.queue.name,
                  'qffect.batch.size': items.length,
                },
              }),
              Effect.matchCauseEffect({
                onFailure: (cause) => Effect.succeed({ _tag: 'BatchFailed' as const, cause }),
                onSuccess: (results) => Effect.succeed({ _tag: 'BatchReturned' as const, results }),
              }),
            ),
            keepClaimsAlive(storage, decodedRecords).pipe(Effect.map(() => ({ _tag: 'ClaimLost' as const }))),
          ),
        ).pipe(Effect.onInterrupt(() => releaseClaims(storage, decodedRecords)))

        switch (outcome._tag) {
          case 'BatchReturned': {
            const validated = validateBatchResults(decodedRecords, outcome.results)
            if (validated._tag === 'Malformed') {
              // The handler accepted responsibility for the batch and
              // returned a value qffect cannot interpret safely — a bug, so
              // every decoded record fails terminally as a defect.
              const cause = Cause.die(
                new Error(`Batch handler for job ${handler.job.name} returned malformed results: ${validated.issue}`),
              )
              for (const record of decodedRecords) {
                events.push(yield* recordFailure(storage, record, cause))
              }
              return events
            }
            for (const { record, result } of validated.settlements) {
              events.push(
                yield* Result.isSuccess(result)
                  ? recordCompletion(storage, record)
                  : recordFailure(storage, record, Cause.fail(result.failure)),
              )
            }
            return events
          }
          case 'BatchFailed': {
            if (Cause.hasInterruptsOnly(outcome.cause)) {
              // Mirror the individual path: an interrupted run releases its
              // claims without consuming attempts, then resumes interruption.
              yield* releaseClaims(storage, decodedRecords)
              return yield* Effect.interrupt
            }
            // A handler-level failure is every item's failure; each record
            // still settles independently (their attempt counters may
            // differ).
            for (const record of decodedRecords) {
              events.push(yield* recordFailure(storage, record, outcome.cause))
            }
            return events
          }
          case 'ClaimLost': {
            // Partial loss is whole loss: a worker that no longer owns part
            // of the group must not keep applying side effects for the rest.
            // Releases are token-conditional, so releasing genuinely stale
            // records is a safe no-op, and every record reports `job.lost`.
            yield* releaseClaims(storage, decodedRecords)
            for (const record of decodedRecords) {
              events.push(lostEvent(record))
            }
            return events
          }
        }
      }),
    ),
)

type BatchResultsValidation =
  | {
      readonly _tag: 'Valid'
      readonly settlements: readonly {
        readonly record: ClaimedJobRecord
        readonly result: Result.Result<void, unknown>
      }[]
    }
  | { readonly _tag: 'Malformed'; readonly issue: string }

/**
 * Proves a batch handler's return value names exactly the records it
 * received — no missing, duplicate, unknown, or non-`Result` entries — and
 * pairs each record with its result in claim order. Runs before any item
 * settles, so a malformed value defects the whole call instead of settling
 * an arbitrary prefix.
 */
const validateBatchResults = (
  records: readonly ClaimedJobRecord[],
  results: readonly BatchJobResult<unknown>[],
): BatchResultsValidation => {
  const resultsById = new Map<JobId, Result.Result<void, unknown>>()
  for (const entry of results) {
    if (!Result.isResult(entry.result)) {
      return { _tag: 'Malformed', issue: `the entry for job ${entry.jobId} carries no Result` }
    }
    if (resultsById.has(entry.jobId)) {
      return { _tag: 'Malformed', issue: `duplicate result for job ${entry.jobId}` }
    }
    resultsById.set(entry.jobId, entry.result)
  }
  const known = new Set(records.map((record) => record.jobId))
  for (const jobId of resultsById.keys()) {
    if (!known.has(jobId)) {
      return { _tag: 'Malformed', issue: `a result names job ${jobId}, which is not in this batch` }
    }
  }
  const settlements: { readonly record: ClaimedJobRecord; readonly result: Result.Result<void, unknown> }[] = []
  for (const record of records) {
    const result = resultsById.get(record.jobId)
    if (result === undefined) {
      return { _tag: 'Malformed', issue: `no result for job ${record.jobId}` }
    }
    settlements.push({ record, result })
  }
  return { _tag: 'Valid', settlements }
}

const handleRunOutcome = Effect.fn('Qffect.handleRunOutcome')(function* (
  storage: QffectStorageService,
  record: ClaimedJobRecord,
  outcome: ClaimedJobRunOutcome,
): Effect.fn.Return<WorkerEvent, QffectWorkerError> {
  switch (outcome._tag) {
    case 'JobSucceeded':
      return yield* recordCompletion(storage, record)
    case 'JobFailed':
      return yield* Cause.hasInterruptsOnly(outcome.cause)
        ? releaseClaim(storage, record)
        : recordFailure(storage, record, outcome.cause)
    case 'ClaimLost':
      return lostEvent(record)
  }
})

const claimFor = (record: ClaimedJobRecord) => ({
  jobId: record.jobId,
  workerId: record.workerId,
  leaseToken: record.leaseToken,
})

/**
 * Heartbeats every supplied claim on the heartbeat cadence and returns when
 * any of them comes back `stale`. For a batch, partial loss is whole loss:
 * a worker that no longer owns part of a group must not keep applying side
 * effects as if it owned all of it (ADR-0020).
 */
const keepClaimsAlive = Effect.fn('Qffect.keepClaimsAlive')(function* (
  storage: QffectStorageService,
  records: readonly ClaimedJobRecord[],
): Effect.fn.Return<void, QffectWorkerError> {
  const interval = yield* QffectHeartbeatInterval
  const leaseDuration = yield* QffectLeaseDuration
  while (true) {
    yield* Effect.sleep(interval)
    const now = yield* DateTime.now
    const leaseExpiresAt = DateTime.addDuration(now, leaseDuration)
    for (const record of records) {
      const outcome = yield* storage.heartbeat({
        ...claimFor(record),
        now,
        leaseExpiresAt,
      })
      if (outcome === 'stale') {
        return
      }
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
    // handler effect runs in a unit fiber forked with the polling fiber's
    // captured context, so those services resolve at call time.
    yield* handler.run({ input: input as never, ctx }) as Effect.Effect<void, unknown>
  })

/** Returns an interrupted claim to `queued` without consuming an attempt, then resumes interruption. */
const releaseClaim = Effect.fn('Qffect.releaseClaim')(function* (
  storage: QffectStorageService,
  record: ClaimedJobRecord,
): Effect.fn.Return<never, QffectWorkerError> {
  yield* releaseClaims(storage, [record])
  return yield* Effect.interrupt
})

/**
 * Returns still-owned claims to `queued`, due immediately, without consuming
 * an attempt. Every write is conditional on the claim's lease token, so
 * releasing a record another worker already reclaimed is a safe no-op.
 */
const releaseClaims = Effect.fn('Qffect.releaseClaims')(function* (
  storage: QffectStorageService,
  records: readonly ClaimedJobRecord[],
): Effect.fn.Return<void, QffectWorkerError> {
  yield* Effect.uninterruptible(
    Effect.gen(function* () {
      const releasedAt = yield* DateTime.now
      yield* Effect.forEach(
        records,
        (record) => storage.release({ ...claimFor(record), releasedAt, runAt: releasedAt }),
        { concurrency: 'unbounded', discard: true },
      )
    }),
  )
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

  // The due time comes from the policy snapshot persisted at enqueue time,
  // Effect's clock, and Effect's random service (for jittered policies) —
  // never from the definitions this worker happens to link (ADR-0019). The
  // computed timestamp is persisted and emitted, so the actual jittered
  // retry time stays durable and inspectable.
  const now = yield* DateTime.now
  const delay = yield* computeRetryDelay(record.retryPolicy, record.attempt)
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

const jobContextFor = (record: ClaimedJobRecord, startedAt: DateTime.Utc): JobContext => ({
  jobId: record.jobId,
  jobName: record.jobName,
  queueName: record.queueName,
  attempt: record.attempt,
  enqueuedAt: record.enqueuedAt,
  startedAt,
  ...(record.idempotencyKey !== undefined ? { idempotencyKey: record.idempotencyKey } : undefined),
})

const claimedEvent = (record: StoredJobRecord): WorkerEvent => ({
  type: 'job.claimed',
  jobId: record.jobId,
  jobName: record.jobName,
  queueName: record.queueName,
})

const startedEvent = (record: StoredJobRecord): WorkerEvent => ({
  type: 'job.started',
  jobId: record.jobId,
  jobName: record.jobName,
  queueName: record.queueName,
  attempt: record.attempt,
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
  readonly priority?: number
  readonly idempotencyKey?: string
}): Record<string, unknown> => ({
  'qffect.job.id': record.jobId,
  'qffect.job.name': record.jobName,
  'qffect.queue.name': record.queueName,
  ...(record.attempt !== undefined ? { 'qffect.job.attempt': record.attempt } : undefined),
  ...(record.priority !== undefined ? { 'qffect.job.priority': record.priority } : undefined),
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
