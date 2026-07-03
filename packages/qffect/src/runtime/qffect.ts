import { Array as Arr, Config, Context, Effect, Layer, Stream } from 'effect'
import type {
  InvalidDefinitionError,
  InvalidRuntimePolicyError,
  QffectInspectionError,
  QffectEnqueueError,
  QffectQueueControlError,
  QffectStorageError,
  QffectWorkerError,
} from '../errors'
import type {
  AnyJobDefinition,
  AnyWorkerHandler,
  EnqueueAllEntry,
  EnqueueOptions,
  EnqueueResult,
  JobDefinition,
  JobHandler,
  QueueDefinition,
  WorkerEvent,
  WorkerOptions,
} from '../model'
import { QffectRuntimePolicies } from '../policy'
import { QffectStorage } from '../storage'
import type { PruneStorageResult, QueueSnapshot } from '../storage'
import { enqueue, enqueueAll } from './enqueue'
import {
  inspectQueues,
  streamQueueSnapshots,
  type InspectQueuesOptions,
  type QueueSnapshotStreamOptions,
} from './inspection'
import { pruneTerminalRecords } from './maintenance'
import { pauseQueue, resumeQueue } from './queue-control'
import { makeRegistry } from './registry'
import { validateDefinitions } from './validate'
import { processJobs, type WorkerHandlerOptions } from './worker'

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
  ) => Effect.Effect<EnqueueResult, QffectEnqueueError>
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
  ) => Effect.Effect<Arr.NonEmptyReadonlyArray<EnqueueResult>, QffectEnqueueError>
  /**
   * The worker as a `Stream` of `WorkerEvent`s. Nothing is claimed until the
   * stream is consumed. The handlers — individual or batch, one per job — are
   * the worker's registry; their requirements union surfaces as the stream's
   * `R`: handler effects run in the fiber that consumes the stream, so
   * services (and `Context.Reference` overrides) provided around that fiber
   * reach the handlers at call time.
   *
   * Storage failures are worker-fatal after the adapter's transient retry
   * budget is exhausted. A failed claim, maintenance pass, settlement write,
   * or one running unit's heartbeat write fails the whole worker stream with a
   * typed `QffectStorageError`. In-flight handlers are interrupted, still-held
   * claims are release-swept during teardown, and any records the sweep cannot
   * release are recovered through expired-lease claiming by this or another
   * worker.
   * Supervise with Effect retry policy at the process boundary, for example
   * `Effect.retry(qffect.runWorker({ ... }), { schedule:
   * Schedule.exponential('1 second') })`.
   */
  readonly processJobs: <const Handlers extends ReadonlyArray<AnyWorkerHandler>>(
    options: WorkerOptions & { readonly handlers: Handlers },
  ) => Stream.Stream<WorkerEvent, QffectWorkerError, JobHandler.Requirements<Handlers[number]>>
  /**
   * The long-running managed worker: drains `processJobs` until interrupted.
   *
   * Storage failures are worker-fatal after the adapter's transient retry
   * budget is exhausted. A failed claim, maintenance pass, settlement write,
   * or one running unit's heartbeat write fails the whole worker with a typed
   * `QffectStorageError`. In-flight handlers are interrupted, still-held
   * claims are release-swept during teardown, and any records the sweep cannot
   * release are recovered through expired-lease claiming by this or another
   * worker.
   * Supervise this effect with a retry schedule, for example
   * `Effect.retry(qffect.runWorker({ ... }), { schedule:
   * Schedule.exponential('1 second') })`.
   */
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
  /** Reads a storage-backed queue progress snapshot for the registered queues, or the selected queue/job names. */
  readonly inspectQueues: (options?: InspectQueuesOptions) => Effect.Effect<QueueSnapshot, QffectStorageError>
  /** Repeats `inspectQueues` on the provided interval and emits each storage-backed snapshot. */
  readonly streamQueueSnapshots: (
    options: QueueSnapshotStreamOptions,
  ) => Stream.Stream<QueueSnapshot, QffectInspectionError>
  /**
   * Pauses a queue across the whole fleet (ADR-0028). Validates the queue
   * against the registry, then sets durable, fleet-shared paused state: while a
   * queue is paused, no worker in any process claims from it — neither due
   * records nor expired-lease recovery — while producers keep enqueuing and
   * running records settle normally. Idempotent: pausing a paused queue is a
   * no-op. There is no auto-resume; the queue stays paused until `resumeQueue`.
   */
  readonly pauseQueue: (queue: QueueDefinition) => Effect.Effect<void, QffectQueueControlError>
  /**
   * Resumes a paused queue across the whole fleet (ADR-0028). Validates the
   * queue against the registry, then clears the paused state so claiming and
   * expired-lease recovery resume on the next claim of every worker. Idempotent:
   * resuming an active queue is a no-op.
   */
  readonly resumeQueue: (queue: QueueDefinition) => Effect.Effect<void, QffectQueueControlError>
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
        inspectQueues: (inspectOptions?: InspectQueuesOptions) => inspectQueues(registry, storage, inspectOptions),
        streamQueueSnapshots: (snapshotOptions: QueueSnapshotStreamOptions) =>
          streamQueueSnapshots(registry, storage, snapshotOptions),
        pauseQueue: (queue: QueueDefinition) => pauseQueue(registry, storage, queue),
        resumeQueue: (queue: QueueDefinition) => resumeQueue(registry, storage, queue),
      }
    }),
}) {
  /**
   * Builds the runtime layer: validates the registered definitions, resolves
   * `QFFECT_*` runtime policies through `QffectRuntimePolicies.layerConfig`.
   * Requires a `QffectStorage` layer (`qffect/memory`, `qffect/postgres`, or a
   * custom adapter). `QffectIdGenerator` is a `Context.Reference` carrying its
   * own default, so no generator layer is installed here.
   */
  static layer(
    options: QffectOptions,
  ): Layer.Layer<Qffect, Config.ConfigError | InvalidDefinitionError | InvalidRuntimePolicyError, QffectStorage> {
    // The policy layer is *merged* (not just provided): workers read the
    // policy references from their own fiber context at call time, so the
    // config-resolved values must travel with the layer output.
    return Layer.effect(Qffect, Qffect.make(options)).pipe(Layer.provideMerge(QffectRuntimePolicies.layerConfig))
  }
}
