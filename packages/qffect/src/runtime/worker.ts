import { Array as Arr, Cause, DateTime, Effect, Fiber, Latch, Queue, Ref, Stream } from 'effect'
import { ulid } from 'uniku/ulid'
import { UnknownQueueError } from '../errors'
import type { QffectWorkerError } from '../errors'
import { recordClaimMetrics, trackClaimDuration } from '../metrics'
import { isBatchHandler } from '../model'
import type { AnyBatchJobHandler, AnyWorkerHandler, JobId, WorkerEvent, WorkerOptions } from '../model'
import { QffectLeaseDuration, QffectPollInterval, QffectPriorityStarvationThreshold } from '../policy'
import type { ClaimedJobRecord, QffectStorageService, QueueClaimPolicy } from '../storage'
import { executionUnitStartedEvents, releaseClaims, runExecutionUnit, type ExecutionUnit } from './execution'
import { runDueMaintenance } from './maintenance'
import type { Registry } from './registry'
import { resolveWorkerConcurrency, validateWorkerHandlers, validateWorkerTiming } from './validate'

/**
 * The erased shape of the worker entrypoints' options, as the runtime
 * internals consume it. The public methods are generic so the handlers'
 * requirements union can flow out through the stream's `R`; internally the
 * handlers are held type-erased, exactly as the registry holds definitions.
 */
export type WorkerHandlerOptions = WorkerOptions & { readonly handlers: ReadonlyArray<AnyWorkerHandler> }

// Worker ids and lease tokens reuse the same ULID generator that backs job ids
// (uniku, clock-seeded): one unique-id mechanism, and 80 bits of entropy
// instead of a single `Random.nextInt`. The prefix keeps the two kinds legible
// in logs and telemetry.
const makeRuntimeToken = Effect.fn('Qffect.makeRuntimeToken')(function* (prefix: string) {
  const now = yield* DateTime.now
  return `${prefix}-${ulid({ msecs: DateTime.toEpochMillis(now) })}`
})

export const processJobs = (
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
      // queue is bounded by two events per worker slot with the `suspend`
      // strategy: `job.claimed`/`job.started` can be observed before the
      // handler settles, and a unit's slots free only once its terminal events have been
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
            // claim step and leave when their unit reports settlement or a
            // unit-local interrupt release.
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
            let closed = false

            const removeActiveClaims = (recordsToRemove: readonly ClaimedJobRecord[]): Effect.Effect<void> =>
              Effect.sync(() => {
                for (const record of recordsToRemove) {
                  activeClaims.delete(record.jobId)
                }
              })

            const freeHeldSlots = (recordsToFree: readonly ClaimedJobRecord[]): Effect.Effect<void> =>
              Effect.gen(function* () {
                yield* Effect.sync(() => {
                  heldSlots -= recordsToFree.length
                })
                yield* slotsFreed.open
              })

            const forkUnit = (unit: ExecutionUnit): void => {
              const records = unit._tag === 'BatchCall' ? unit.records : [unit.record]
              const fiber = runFork(
                Effect.gen(function* () {
                  const startedAt = yield* DateTime.now
                  yield* Queue.offerAll(queue, executionUnitStartedEvents(unit))
                  return yield* runExecutionUnit(storage, unit, startedAt)
                }).pipe(
                  Effect.matchCauseEffect({
                    onFailure: (cause) =>
                      Effect.gen(function* () {
                        // An interrupt-only unit exit outside teardown means
                        // the unit already released its claims and re-raised
                        // interruption for its own fiber. Everything else —
                        // typed worker errors, defects, or teardown
                        // interruption — fails the worker stream.
                        if (Cause.hasInterruptsOnly(cause) && !closed) {
                          yield* removeActiveClaims(records)
                          yield* freeHeldSlots(records)
                          return
                        }
                        yield* Queue.failCause(queue, cause).pipe(Effect.asVoid)
                      }),
                    onSuccess: (events) =>
                      Effect.gen(function* () {
                        yield* removeActiveClaims(records)
                        // Refill is gated on terminal event delivery: this
                        // offer suspends while the consumer is not pulling,
                        // and the unit's slots stay held until it completes.
                        yield* Queue.offerAll(queue, events)
                        yield* freeHeldSlots(records)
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
        { bufferSize: concurrency * 2, strategy: 'suspend' },
      )
    }),
  )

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
  // ADR-0027: a finite threshold becomes the cutoff a record must have waited
  // since to claim ahead of higher priorities; `'unbounded'` leaves it off, so
  // the adapter keeps ADR-0023's strict priority order.
  const starvationThreshold = yield* QffectPriorityStarvationThreshold
  const agedBefore =
    starvationThreshold === 'unbounded' ? undefined : DateTime.subtractDuration(now, starvationThreshold)
  const claimed = yield* trackClaimDuration(
    storage.claimBatch({
      queues,
      now,
      workerId,
      leaseToken,
      leaseExpiresAt: DateTime.addDuration(now, leaseDuration),
      maxCount: limit,
      ...(agedBefore !== undefined ? { agedBefore } : undefined),
    }),
  )
  yield* recordClaimMetrics(claimed)
  return claimed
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
