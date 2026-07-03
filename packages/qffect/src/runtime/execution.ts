import { Array as Arr, Cause, DateTime, Duration, Effect, Result, Schedule, Schema } from 'effect'
import { JobTimeoutError } from '../errors'
import type { QffectWorkerError } from '../errors'
import {
  recordCompletedMetrics,
  recordFailedMetrics,
  recordJobStartedMetrics,
  recordLostJobCount,
  recordLostMetrics,
  recordReleasedMetrics,
  recordRetryingMetrics,
  trackJobRunDuration,
} from '../metrics'
import { isPermanentFailure } from '../model'
import type {
  AnyBatchJobHandler,
  AnyJobHandler,
  BatchJobItem,
  BatchJobResult,
  ExecutionId,
  JobContext,
  JobId,
  JobProgressUpdate,
  WorkerEvent,
} from '../model'
import { QffectHeartbeatInterval, QffectLeaseDuration, QffectPollInterval } from '../policy'
import { computeRetryDelay } from '../retry'
import type { ClaimedJobRecord, ClaimTransitionResult, QffectStorageService, StoredJobRecord } from '../storage'
import { claimedEvent, failedEvent, jobFailureFromCause, jobSpanAttributes, lostEvent, startedEvent } from './events'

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
export type ExecutionUnit =
  | { readonly _tag: 'SingleJob'; readonly handler: AnyJobHandler; readonly record: ClaimedJobRecord }
  | {
      readonly _tag: 'BatchCall'
      readonly handler: AnyBatchJobHandler
      readonly records: Arr.NonEmptyReadonlyArray<ClaimedJobRecord>
    }
  | { readonly _tag: 'UnknownJob'; readonly record: ClaimedJobRecord }

type RunnableExecutionUnit = Extract<ExecutionUnit, { readonly _tag: 'SingleJob' | 'BatchCall' }>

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

export const runExecutionUnit = (
  storage: QffectStorageService,
  unit: ExecutionUnit,
): Effect.Effect<readonly WorkerEvent[], QffectWorkerError> => {
  if (unit._tag === 'UnknownJob') {
    return runUnknownJob(storage, unit.record)
  }

  return Effect.gen(function* () {
    const startedAt = yield* DateTime.now
    const records = recordsForRunnableUnit(unit)
    const claimLeaseExpiresAt = earliestLeaseExpiresAt(records)

    // A handler may only start while the unit's claim-time lease is still
    // unexpired; from `leaseExpiresAt` onward another worker may already own
    // the records. This gate lives at the shared single/batch dispatch point
    // because `job.started` event delivery happens just before it and can
    // suspend under stream backpressure before any handler metrics or side
    // effects should begin.
    if (DateTime.Order(claimLeaseExpiresAt, startedAt) <= 0) {
      return yield* releaseLostClaims(storage, records)
    }

    switch (unit._tag) {
      case 'SingleJob':
        return yield* runClaimedJob(unit.handler, storage, unit.record, startedAt)
      case 'BatchCall':
        return yield* runClaimedBatch(unit.handler, storage, unit.records, startedAt)
    }
  })
}

const recordsForRunnableUnit = (unit: RunnableExecutionUnit): Arr.NonEmptyReadonlyArray<ClaimedJobRecord> =>
  unit._tag === 'BatchCall' ? unit.records : [unit.record]

const earliestLeaseExpiresAt = (records: Arr.NonEmptyReadonlyArray<ClaimedJobRecord>): DateTime.Utc =>
  records.reduce(
    (earliest, record) => (DateTime.Order(record.leaseExpiresAt, earliest) < 0 ? record.leaseExpiresAt : earliest),
    records[0].leaseExpiresAt,
  )

export const executionUnitStartedEvents = (unit: ExecutionUnit): readonly WorkerEvent[] => {
  switch (unit._tag) {
    case 'SingleJob':
      return [claimedEvent(unit.record), startedEvent(unit.record)]
    case 'BatchCall':
      return unit.records.flatMap((record) => [claimedEvent(record), startedEvent(record)])
    case 'UnknownJob':
      return []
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
      yield* recordLostMetrics(record, outcome === 'stale' ? 'stale-claim' : 'unknown-job')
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
  (handler: AnyJobHandler, storage: QffectStorageService, record: ClaimedJobRecord, startedAt: DateTime.Utc) =>
    Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        yield* recordJobStartedMetrics(record, startedAt)
        const ctx = jobContextFor(storage, record, startedAt)

        const outcome = yield* restore(
          Effect.raceFirst(
            trackJobRunDuration(
              withExecutionTimeout(restore(decodeAndRunJob(handler, record, ctx)), handler.timeout, record.jobName),
              record,
              'single',
            ).pipe(
              Effect.withSpan(`qffect run ${record.jobName}`, { attributes: jobSpanAttributes(record) }),
              Effect.matchCauseEffect({
                onFailure: (cause) => Effect.succeed({ _tag: 'JobFailed' as const, cause }),
                onSuccess: () => Effect.succeed({ _tag: 'JobSucceeded' as const }),
              }),
            ),
            // A heartbeat QffectStorageError is deliberately worker-fatal;
            // see QffectService.processJobs for the supervision contract.
            keepClaimsAlive(storage, [record]).pipe(Effect.map(() => ({ _tag: 'ClaimLost' as const }))),
          ),
        ).pipe(Effect.onInterrupt(() => releaseClaims(storage, [record])))

        return yield* handleRunOutcome(storage, record, outcome)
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
  (
    handler: AnyBatchJobHandler,
    storage: QffectStorageService,
    records: Arr.NonEmptyReadonlyArray<ClaimedJobRecord>,
    startedAt: DateTime.Utc,
  ) =>
    Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        yield* Effect.forEach(records, (record) => recordJobStartedMetrics(record, startedAt), { discard: true })
        const events: WorkerEvent[] = []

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
            decoded.push({
              record,
              item: { input: input.success as never, ctx: jobContextFor(storage, record, startedAt) },
            })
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
            trackJobRunDuration(
              withExecutionTimeout(restore(run), handler.batch.timeout, handler.job.name),
              { jobName: handler.job.name, queueName: handler.job.queue.name },
              'batch',
            ).pipe(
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
            // A heartbeat QffectStorageError is deliberately worker-fatal;
            // see QffectService.processJobs for the supervision contract.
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
            return yield* releaseLostClaims(storage, decodedRecords)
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
): Effect.fn.Return<readonly WorkerEvent[], QffectWorkerError> {
  switch (outcome._tag) {
    case 'JobSucceeded':
      return [yield* recordCompletion(storage, record)]
    case 'JobFailed': {
      const event = yield* Cause.hasInterruptsOnly(outcome.cause)
        ? releaseClaim(storage, record)
        : recordFailure(storage, record, outcome.cause)
      return [event]
    }
    case 'ClaimLost':
      return yield* releaseLostClaims(storage, [record])
  }
})

const claimFor = (record: ClaimedJobRecord) => ({
  jobId: record.jobId,
  workerId: record.workerId,
  leaseToken: record.leaseToken,
})

const executionIdFor = (record: ClaimedJobRecord): ExecutionId =>
  `qffect-execution:${record.jobId}:${record.leaseToken}`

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
  // One heartbeat sweep over the claims, reporting whether any came back
  // `stale` — the first lost claim ends the whole sweep (partial loss is whole
  // loss).
  const heartbeatSweep = Effect.gen(function* () {
    const now = yield* DateTime.now
    const leaseExpiresAt = DateTime.addDuration(now, leaseDuration)
    for (const record of records) {
      const outcome = yield* storage.heartbeat({ ...claimFor(record), now, leaseExpiresAt })
      if (outcome === 'stale') {
        return 'stale' as const
      }
    }
    return 'alive' as const
  })
  // Sweep on the heartbeat cadence until a claim is lost. The leading sleep
  // keeps the first sweep one interval after the claim — the pre-start
  // freshness gate above ensures the lease still covers that window — then
  // `Schedule.spaced` paces the rest.
  yield* Effect.sleep(interval)
  yield* Effect.repeat(heartbeatSweep, {
    schedule: Schedule.spaced(interval),
    until: (outcome) => outcome === 'stale',
  })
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
 * an attempt. Every write is conditional on the claim's lease token. The
 * running-jobs gauge is decremented exactly once per claimed record: release
 * accounting records the decrement only for `applied` releases, while `stale`
 * releases record no release metrics because another settlement or lost-claim
 * path already owned, or will own, that record's exit.
 */
export const releaseClaims = Effect.fn('Qffect.releaseClaims')(function* (
  storage: QffectStorageService,
  records: readonly ClaimedJobRecord[],
): Effect.fn.Return<
  readonly { readonly record: ClaimedJobRecord; readonly outcome: ClaimTransitionResult }[],
  QffectWorkerError
> {
  return yield* Effect.uninterruptible(
    Effect.gen(function* () {
      const releasedAt = yield* DateTime.now
      return yield* Effect.forEach(
        records,
        (record) =>
          Effect.gen(function* () {
            const outcome = yield* storage.release({ ...claimFor(record), releasedAt, runAt: releasedAt })
            if (outcome === 'applied') {
              yield* recordReleasedMetrics(record)
            }
            return { record, outcome } as const
          }),
        { concurrency: 'unbounded' },
      )
    }),
  )
})

const releaseLostClaims = Effect.fn('Qffect.releaseLostClaims')(function* (
  storage: QffectStorageService,
  records: readonly ClaimedJobRecord[],
): Effect.fn.Return<readonly WorkerEvent[], QffectWorkerError> {
  const released = yield* releaseClaims(storage, records)
  const events: WorkerEvent[] = []
  for (const { record, outcome } of released) {
    yield* outcome === 'stale' ? recordLostMetrics(record, 'claim-lost') : recordLostJobCount(record, 'claim-lost')
    events.push(lostEvent(record))
  }
  return events
})

const recordCompletion = Effect.fn('Qffect.recordCompletion')(function* (
  storage: QffectStorageService,
  record: ClaimedJobRecord,
): Effect.fn.Return<WorkerEvent, QffectWorkerError> {
  const completedAt = yield* DateTime.now
  const outcome = yield* storage.complete({ ...claimFor(record), completedAt })
  if (outcome === 'stale') {
    yield* recordLostMetrics(record, 'stale-claim')
    return lostEvent(record)
  }
  yield* recordCompletedMetrics(record)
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
      yield* recordLostMetrics(record, 'stale-claim')
      return lostEvent(record)
    }
    yield* recordFailedMetrics(record, failure)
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
    yield* recordLostMetrics(record, 'stale-claim')
    return lostEvent(record)
  }
  yield* recordRetryingMetrics(record)
  return {
    type: 'job.retrying',
    jobId: record.jobId,
    jobName: record.jobName,
    queueName: record.queueName,
    attempt: record.attempt,
    nextRunAt,
  }
})

const jobContextFor = (
  storage: QffectStorageService,
  record: ClaimedJobRecord,
  startedAt: DateTime.Utc,
): JobContext => ({
  jobId: record.jobId,
  executionId: executionIdFor(record),
  jobName: record.jobName,
  queueName: record.queueName,
  attempt: record.attempt,
  enqueuedAt: record.enqueuedAt,
  startedAt,
  ...(record.idempotencyKey !== undefined ? { idempotencyKey: record.idempotencyKey } : undefined),
  updateProgress: (progress) => updateJobProgress(storage, record, progress),
})

const updateJobProgress = (
  storage: QffectStorageService,
  record: ClaimedJobRecord,
  progress: JobProgressUpdate,
): Effect.Effect<void> =>
  Effect.gen(function* () {
    const updatedAt = yield* DateTime.now
    yield* storage.updateProgress({ ...claimFor(record), updatedAt, progress })
  }).pipe(
    Effect.catchCause((cause) => Effect.logWarning('qffect job progress update failed', cause)),
    Effect.asVoid,
  )
