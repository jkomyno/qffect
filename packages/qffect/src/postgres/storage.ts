import { and, asc, eq, gt, inArray, isNotNull, lt, lte, or, sql, type SQL } from 'drizzle-orm'
import * as PgDrizzle from 'drizzle-orm/effect-postgres'
import { Array as Arr, DateTime, Effect } from 'effect'
import { QffectStorageError } from '../errors'
import type { EnqueueResult, JobFailure, JobId, JobProgressUpdate } from '../model'
import { makeStorageTransientRetrySchedule, QffectStorageTransientRetryPolicy } from '../policy'
import {
  QffectStorage,
  type ClaimBatchStorageRequest,
  type ClaimedJobRecord,
  type ClaimTransitionResult,
  type CompleteStorageRequest,
  type EnqueueBatchStorageRequest,
  type FailStorageRequest,
  type HeartbeatStorageRequest,
  type PruneStorageRequest,
  type PruneStorageResult,
  type QueueClaimPolicy,
  type QueueJobSnapshot,
  type QueueSnapshot,
  type QueueSnapshotCounts,
  type QueueSnapshotRequest,
  type RunningJobSnapshot,
  type ReleaseStorageRequest,
  type RetryStorageRequest,
  type TerminalStatePruneRequest,
  type UpdateJobProgressStorageRequest,
  emptyQueueSnapshotCounts,
  makeQueueSnapshot,
} from '../storage'
import { catchStorageError, isRetryableStorageCause, transitionResult } from './errors'
import { decodeClaimedJob, toDbDate, toInsert, toStoredFailure, toStoredProgress } from './rows'
import { qffectJobs } from './schema'

const claimMatches = (
  request: { readonly jobId: JobId; readonly workerId: string; readonly leaseToken: string },
  validAt: DateTime.Utc,
) =>
  and(
    eq(qffectJobs.jobId, request.jobId),
    eq(qffectJobs.state, 'running'),
    eq(qffectJobs.workerId, request.workerId),
    eq(qffectJobs.leaseToken, request.leaseToken),
    gt(qffectJobs.leaseExpiresAt, toDbDate(validAt)),
  )

const clearClaim = {
  workerId: null,
  leaseToken: null,
  leaseExpiresAt: null,
  lastHeartbeatAt: null,
} as const

const expiredLeaseFailure: JobFailure = {
  kind: 'interrupted',
  message: 'Lease expired before the job settled',
}

// Composes the per-job-name idempotency scope into one collision-free map key.
// Length-prefixing the job name keeps the boundary unambiguous for any value.
const idempotencyMapKey = (jobName: string, key: string): string => `${jobName.length}:${jobName}:${key}`

const byQueueName = (left: QueueClaimPolicy, right: QueueClaimPolicy) => left.name.localeCompare(right.name)

// Stable name order, deduplicated by name (last entry wins, mirroring the
// memory adapter's claim path and the capacity map below), so each queue is
// locked, capacity-counted, and drained exactly once per claim attempt.
const queuesByName = (queues: readonly QueueClaimPolicy[]): readonly QueueClaimPolicy[] =>
  [...new Map(queues.map((queue) => [queue.name, queue] as const)).values()].toSorted(byQueueName)

// The shared policy brings the budget (times, base delay, jitter) — the
// policy layer keeps its worst case below `leaseDuration - heartbeatInterval`
// so heartbeat retries can never outlive the lease they renew. Only the
// `while` predicate stays adapter-owned: which Postgres failures count as
// transient is something only this adapter can know.
//
// The policy is read from the calling fiber on every operation — not
// snapshotted at layer construction — so an override provided closest to the
// call wins over broader layers, exactly like the other policy references.
const retryTransient = <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
  Effect.flatMap(QffectStorageTransientRetryPolicy, (policy) =>
    Effect.retry(effect, {
      times: policy.times,
      schedule: makeStorageTransientRetrySchedule(policy),
      while: isRetryableStorageCause,
    }),
  )

export const makeStorage = Effect.fn('QffectStoragePostgres.makeStorage')(function* () {
  const db = yield* PgDrizzle.makeWithDefaults()

  return QffectStorage.of({
    enqueueBatch: Effect.fn('QffectStoragePostgres.enqueueBatch')(function* ({
      records,
    }: EnqueueBatchStorageRequest): Effect.fn.Return<Arr.NonEmptyReadonlyArray<EnqueueResult>, QffectStorageError> {
      return yield* db
        .transaction((tx) =>
          Effect.gen(function* () {
            const values = yield* Effect.forEach(records, (record) => toInsert(record))

            // One multi-row insert, conflict-guarded on (jobName,
            // idempotencyKey): `on conflict do nothing` skips a row whose key
            // already exists — a retained record, or an earlier row of this
            // same statement (first-wins within the batch) — while the partial
            // index leaves keyless rows to insert unconditionally. A duplicate
            // job id is not on this index, so it raises a constraint violation
            // and rolls the whole batch back.
            const inserted = yield* tx
              .insert(qffectJobs)
              .values(values)
              .onConflictDoNothing({
                target: [qffectJobs.jobName, qffectJobs.idempotencyKey],
                where: isNotNull(qffectJobs.idempotencyKey),
              })
              .returning({ jobId: qffectJobs.jobId })

            const insertedIds = new Set(inserted.map((row) => row.jobId))
            const conflicted = records.filter((record) => !insertedIds.has(record.jobId))

            // Resolve the keys the insert skipped to their surviving job ids in
            // one select. The within-batch winners are visible here because the
            // select runs in the same transaction as the insert.
            const survivingByKey = new Map<string, JobId>()
            if (conflicted.length > 0) {
              const existing = yield* tx
                .select({
                  jobId: qffectJobs.jobId,
                  jobName: qffectJobs.jobName,
                  idempotencyKey: qffectJobs.idempotencyKey,
                })
                .from(qffectJobs)
                .where(
                  or(
                    ...conflicted.map((record) =>
                      and(
                        eq(qffectJobs.jobName, record.jobName),
                        eq(qffectJobs.idempotencyKey, record.idempotencyKey ?? ''),
                      ),
                    ),
                  ),
                )
              for (const row of existing) {
                if (row.idempotencyKey !== null) {
                  survivingByKey.set(idempotencyMapKey(row.jobName, row.idempotencyKey), row.jobId)
                }
              }
            }

            // The result is positional: one outcome per request record, in
            // request order (as `claimBatch` restores claim order after
            // `returning`).
            const results: EnqueueResult[] = []
            for (const record of records) {
              if (insertedIds.has(record.jobId)) {
                results.push({ jobId: record.jobId, outcome: 'enqueued' })
                continue
              }
              const surviving =
                record.idempotencyKey === undefined
                  ? undefined
                  : survivingByKey.get(idempotencyMapKey(record.jobName, record.idempotencyKey))
              if (surviving === undefined) {
                return yield* new QffectStorageError({
                  operation: 'enqueueBatch',
                  message: `Idempotency conflict did not resolve for job ${record.jobId}`,
                })
              }
              results.push({ jobId: surviving, outcome: 'idempotent' })
            }
            if (!Arr.isReadonlyArrayNonEmpty(results)) {
              // Unreachable: one result per record, and the request is non-empty.
              return yield* new QffectStorageError({
                operation: 'enqueueBatch',
                message: 'Enqueue batch produced no results',
              })
            }
            return results
          }),
        )
        .pipe(retryTransient)
        .pipe(catchStorageError('enqueueBatch'))
    }),

    claimBatch: Effect.fn('QffectStoragePostgres.claimBatch')(function* (
      request: ClaimBatchStorageRequest,
    ): Effect.fn.Return<readonly ClaimedJobRecord[], QffectStorageError> {
      const queues = queuesByName(request.queues)
      return yield* db
        .transaction((tx) =>
          Effect.gen(function* () {
            const claimed: ClaimedJobRecord[] = []

            // The claimable population for a queue: due `queued` records and
            // expired-lease `running` records, the two ADR-0023 lets compete.
            const claimable = (queue: QueueClaimPolicy): SQL | undefined =>
              and(
                eq(qffectJobs.queueName, queue.name),
                or(
                  and(eq(qffectJobs.state, 'queued'), lte(qffectJobs.runAt, toDbDate(request.now))),
                  and(eq(qffectJobs.state, 'running'), lte(qffectJobs.leaseExpiresAt, toDbDate(request.now))),
                ),
              )

            // Claim order within a queue (ADR-0023): smaller priority claims
            // earlier, every column ascending. The aged phase (ADR-0027) orders
            // by wait alone, oldest first.
            const priorityOrder: readonly SQL[] = [
              asc(qffectJobs.priority),
              asc(qffectJobs.runAt),
              asc(qffectJobs.enqueuedAt),
              asc(qffectJobs.jobId),
            ]
            const ageOrder: readonly SQL[] = [asc(qffectJobs.runAt), asc(qffectJobs.enqueuedAt), asc(qffectJobs.jobId)]

            for (const queue of queues) {
              if (claimed.length >= request.maxCount) {
                break
              }
              yield* tx.execute(sql`select pg_advisory_xact_lock(746339, hashtext(${queue.name}))`)
              const running = yield* tx.$count(
                qffectJobs,
                and(
                  eq(qffectJobs.queueName, queue.name),
                  eq(qffectJobs.state, 'running'),
                  gt(qffectJobs.leaseExpiresAt, toDbDate(request.now)),
                ),
              )
              // A holder so the two starvation phases share one queue capacity:
              // together they never exceed the queue's free slots or `maxCount`.
              const cap = { value: queue.concurrency - running }

              // One refill loop of this queue under `where`/`orderBy`, draining
              // its remaining capacity. The aged and priority phases reuse it.
              const drainPhase = (where: SQL | undefined, orderBy: readonly SQL[]) =>
                Effect.gen(function* () {
                  while (cap.value > 0 && claimed.length < request.maxCount) {
                    const take = Math.min(cap.value, request.maxCount - claimed.length)
                    const candidates = yield* tx
                      .select()
                      .from(qffectJobs)
                      .where(where)
                      .orderBy(...orderBy)
                      .limit(take)
                      .for('update', { skipLocked: true })

                    if (candidates.length === 0) {
                      break
                    }

                    // Expired leases whose attempts are exhausted fail here, as
                    // the single-claim path always did; they consume neither
                    // capacity nor a slot of `maxCount`.
                    const exhausted = candidates.filter(
                      (candidate) => candidate.state === 'running' && candidate.attempt >= candidate.maxAttempts,
                    )
                    if (exhausted.length > 0) {
                      const failure = yield* toStoredFailure(expiredLeaseFailure)
                      yield* tx
                        .update(qffectJobs)
                        .set({
                          ...clearClaim,
                          state: 'failed',
                          failedAt: toDbDate(request.now),
                          failure,
                        })
                        .where(
                          and(
                            inArray(
                              qffectJobs.jobId,
                              exhausted.map((candidate) => candidate.jobId),
                            ),
                            eq(qffectJobs.state, 'running'),
                            lte(qffectJobs.leaseExpiresAt, toDbDate(request.now)),
                          ),
                        )
                    }

                    // Fresh `queued` rows keep their attempt; expired `running`
                    // rows consume one on reclaim. Both flips share the lease
                    // fields, so the split is only over the attempt column.
                    const claimWith = {
                      state: 'running',
                      workerId: request.workerId,
                      leaseToken: request.leaseToken,
                      leaseExpiresAt: toDbDate(request.leaseExpiresAt),
                      lastHeartbeatAt: toDbDate(request.now),
                      failure: null,
                    } as const
                    const queuedIds = candidates
                      .filter((candidate) => candidate.state === 'queued')
                      .map((candidate) => candidate.jobId)
                    const expiredIds = candidates
                      .filter((candidate) => candidate.state === 'running' && candidate.attempt < candidate.maxAttempts)
                      .map((candidate) => candidate.jobId)
                    const rows = [
                      ...(queuedIds.length > 0
                        ? yield* tx
                            .update(qffectJobs)
                            .set(claimWith)
                            .where(inArray(qffectJobs.jobId, queuedIds))
                            .returning()
                        : []),
                      ...(expiredIds.length > 0
                        ? yield* tx
                            .update(qffectJobs)
                            .set({ ...claimWith, attempt: sql`${qffectJobs.attempt} + 1` })
                            .where(inArray(qffectJobs.jobId, expiredIds))
                            .returning()
                        : []),
                    ]

                    // `returning` order is unspecified; restore the order the
                    // candidate selection established.
                    const candidateOrder = new Map(
                      candidates.map((candidate, index) => [candidate.jobId, index] as const),
                    )
                    rows.sort(
                      (left, right) => (candidateOrder.get(left.jobId) ?? 0) - (candidateOrder.get(right.jobId) ?? 0),
                    )
                    for (const row of rows) {
                      claimed.push(yield* decodeClaimedJob(row))
                    }
                    cap.value -= rows.length

                    if (candidates.length < take) {
                      // The selection came up short, so nothing more matches
                      // `where` on this queue; a further iteration only re-proves it.
                      break
                    }
                  }
                })

              if (request.agedBefore === undefined) {
                // No starvation override: one strict-priority drain (ADR-0023).
                yield* drainPhase(claimable(queue), priorityOrder)
              } else {
                // ADR-0027: records claimable since at or before the cutoff
                // drain oldest-first, then the rest in priority order. The two
                // `run_at` filters partition the claimable set, so the phases
                // never overlap and concatenate into the effective order.
                const cutoff = toDbDate(request.agedBefore)
                yield* drainPhase(and(claimable(queue), lte(qffectJobs.runAt, cutoff)), ageOrder)
                yield* drainPhase(and(claimable(queue), gt(qffectJobs.runAt, cutoff)), priorityOrder)
              }
            }

            return claimed
          }),
        )
        .pipe(retryTransient)
        .pipe(catchStorageError('claimBatch'))
    }),

    heartbeat: Effect.fn('QffectStoragePostgres.heartbeat')(function* (
      request: HeartbeatStorageRequest,
    ): Effect.fn.Return<ClaimTransitionResult, QffectStorageError> {
      const rows = yield* db
        .update(qffectJobs)
        .set({
          workerId: request.workerId,
          leaseExpiresAt: toDbDate(request.leaseExpiresAt),
          lastHeartbeatAt: toDbDate(request.now),
        })
        .where(claimMatches(request, request.now))
        .returning({ jobId: qffectJobs.jobId })
        .pipe(retryTransient)
        .pipe(catchStorageError('heartbeat'))

      return yield* transitionResult('heartbeat', request.jobId, rows)
    }),

    updateProgress: Effect.fn('QffectStoragePostgres.updateProgress')(function* (
      request: UpdateJobProgressStorageRequest,
    ): Effect.fn.Return<ClaimTransitionResult, QffectStorageError> {
      const progress = yield* toStoredProgress(request.progress)
      const rows = yield* db
        .update(qffectJobs)
        .set({
          progress,
          progressUpdatedAt: toDbDate(request.updatedAt),
        })
        .where(claimMatches(request, request.updatedAt))
        .returning({ jobId: qffectJobs.jobId })
        .pipe(retryTransient)
        .pipe(catchStorageError('update progress'))

      return yield* transitionResult('update progress', request.jobId, rows)
    }),

    complete: Effect.fn('QffectStoragePostgres.complete')(function* (
      request: CompleteStorageRequest,
    ): Effect.fn.Return<ClaimTransitionResult, QffectStorageError> {
      const rows = yield* db
        .update(qffectJobs)
        .set({
          ...clearClaim,
          state: 'completed',
          completedAt: toDbDate(request.completedAt),
        })
        .where(claimMatches(request, request.completedAt))
        .returning({ jobId: qffectJobs.jobId })
        .pipe(retryTransient)
        .pipe(catchStorageError('complete'))

      return yield* transitionResult('complete', request.jobId, rows)
    }),

    retry: Effect.fn('QffectStoragePostgres.retry')(function* (
      request: RetryStorageRequest,
    ): Effect.fn.Return<ClaimTransitionResult, QffectStorageError> {
      const rows = yield* db
        .update(qffectJobs)
        .set({
          ...clearClaim,
          state: 'queued',
          attempt: request.attempt,
          runAt: toDbDate(request.runAt),
          failure: null,
        })
        .where(claimMatches(request, request.retriedAt))
        .returning({ jobId: qffectJobs.jobId })
        .pipe(retryTransient)
        .pipe(catchStorageError('retry'))

      return yield* transitionResult('retry', request.jobId, rows)
    }),

    fail: Effect.fn('QffectStoragePostgres.fail')(function* (
      request: FailStorageRequest,
    ): Effect.fn.Return<ClaimTransitionResult, QffectStorageError> {
      const failure = yield* toStoredFailure(request.failure)
      const rows = yield* db
        .update(qffectJobs)
        .set({
          ...clearClaim,
          state: 'failed',
          failedAt: toDbDate(request.failedAt),
          failure,
        })
        .where(claimMatches(request, request.failedAt))
        .returning({ jobId: qffectJobs.jobId })
        .pipe(retryTransient)
        .pipe(catchStorageError('fail'))

      return yield* transitionResult('fail', request.jobId, rows)
    }),

    pruneTerminalRecords: Effect.fn('QffectStoragePostgres.pruneTerminalRecords')(function* (
      request: PruneStorageRequest,
    ): Effect.fn.Return<PruneStorageResult, QffectStorageError> {
      return yield* db
        .transaction((tx) => {
          // One pass per state: age-expired records first, then — oldest-first
          // across all job names — whatever still exceeds the count backstop,
          // never more than `batchLimit` deletions per state. Only terminal
          // rows match the predicates, so live claims are never touched.
          const pruneState = (
            state: 'completed' | 'failed',
            terminalAt: typeof qffectJobs.completedAt,
            bounds: TerminalStatePruneRequest,
          ) =>
            Effect.gen(function* () {
              let remaining = request.batchLimit
              let deleted = 0

              if (bounds.before !== undefined && remaining > 0) {
                const rows = yield* tx
                  .delete(qffectJobs)
                  .where(
                    inArray(
                      qffectJobs.jobId,
                      tx
                        .select({ jobId: qffectJobs.jobId })
                        .from(qffectJobs)
                        .where(and(eq(qffectJobs.state, state), lt(terminalAt, toDbDate(bounds.before))))
                        .orderBy(asc(terminalAt), asc(qffectJobs.jobId))
                        .limit(remaining),
                    ),
                  )
                  .returning({ jobId: qffectJobs.jobId })
                deleted += rows.length
                remaining -= rows.length
              }

              if (bounds.maxCount !== undefined && remaining > 0) {
                // Exact count is required to evict oldest-first under the
                // batch limit. It scans the whole terminal population, but
                // the partial retention index keeps it an index-only scan.
                const total = yield* tx.$count(qffectJobs, eq(qffectJobs.state, state))
                const overflow = total - bounds.maxCount
                if (overflow > 0) {
                  const rows = yield* tx
                    .delete(qffectJobs)
                    .where(
                      inArray(
                        qffectJobs.jobId,
                        tx
                          .select({ jobId: qffectJobs.jobId })
                          .from(qffectJobs)
                          .where(eq(qffectJobs.state, state))
                          .orderBy(asc(terminalAt), asc(qffectJobs.jobId))
                          .limit(Math.min(overflow, remaining)),
                      ),
                    )
                    .returning({ jobId: qffectJobs.jobId })
                  deleted += rows.length
                }
              }

              return deleted
            })

          return Effect.gen(function* () {
            // One pass at a time keeps the count-bound math exact when
            // several workers share the cadence. The lock is try-only:
            // maintenance runs inline in the poll loop, so a worker that
            // loses the race skips the pass and keeps claiming jobs instead
            // of stalling behind the winner — pruning is idempotent, and a
            // skipped pass is just "less work than requested" (ADR-0018).
            const lock = yield* tx.execute<{ readonly acquired: boolean }>(
              sql`select pg_try_advisory_xact_lock(746339, hashtext('qffect-prune')) as acquired`,
            )
            if (lock[0]?.acquired !== true) {
              return { deletedCompleted: 0, deletedFailed: 0 }
            }
            const deletedCompleted = yield* pruneState('completed', qffectJobs.completedAt, request.completed)
            const deletedFailed = yield* pruneState('failed', qffectJobs.failedAt, request.failed)
            return { deletedCompleted, deletedFailed }
          })
        })
        .pipe(retryTransient)
        .pipe(catchStorageError('prune terminal records'))
    }),

    release: Effect.fn('QffectStoragePostgres.release')(function* (
      request: ReleaseStorageRequest,
    ): Effect.fn.Return<ClaimTransitionResult, QffectStorageError> {
      const rows = yield* db
        .update(qffectJobs)
        .set({
          ...clearClaim,
          state: 'queued',
          runAt: toDbDate(request.runAt),
        })
        .where(claimMatches(request, request.releasedAt))
        .returning({ jobId: qffectJobs.jobId })
        .pipe(retryTransient)
        .pipe(catchStorageError('release'))

      return yield* transitionResult('release', request.jobId, rows)
    }),

    inspectQueues: Effect.fn('QffectStoragePostgres.inspectQueues')(function* (
      request: QueueSnapshotRequest,
    ): Effect.fn.Return<QueueSnapshot, QffectStorageError> {
      const where = snapshotWhere(request)
      const now = toDbDate(request.now)
      const runningWhere =
        where === undefined ? eq(qffectJobs.state, 'running') : and(where, eq(qffectJobs.state, 'running'))
      const rows = yield* db
        .select({
          queueName: qffectJobs.queueName,
          jobName: qffectJobs.jobName,
          total: sql<number>`count(*)::int`,
          queued: sql<number>`count(*) filter (where ${qffectJobs.state} = 'queued')::int`,
          due: sql<number>`count(*) filter (where ${qffectJobs.state} = 'queued' and ${qffectJobs.runAt} <= ${now})::int`,
          delayed: sql<number>`count(*) filter (where ${qffectJobs.state} = 'queued' and ${qffectJobs.runAt} > ${now})::int`,
          running: sql<number>`count(*) filter (where ${qffectJobs.state} = 'running')::int`,
          activeRunning: sql<number>`count(*) filter (where ${qffectJobs.state} = 'running' and ${qffectJobs.leaseExpiresAt} > ${now})::int`,
          expiredRunning: sql<number>`count(*) filter (where ${qffectJobs.state} = 'running' and (${qffectJobs.leaseExpiresAt} <= ${now} or ${qffectJobs.leaseExpiresAt} is null))::int`,
          completed: sql<number>`count(*) filter (where ${qffectJobs.state} = 'completed')::int`,
          failed: sql<number>`count(*) filter (where ${qffectJobs.state} = 'failed')::int`,
          nextRunAt: sql<Date | null>`min(${qffectJobs.runAt}) filter (where ${qffectJobs.state} = 'queued')`,
          oldestQueuedAt: sql<Date | null>`min(${qffectJobs.enqueuedAt}) filter (where ${qffectJobs.state} = 'queued')`,
        })
        .from(qffectJobs)
        .where(where)
        .groupBy(qffectJobs.queueName, qffectJobs.jobName)
        .orderBy(asc(qffectJobs.queueName), asc(qffectJobs.jobName))
        .pipe(retryTransient)
        .pipe(catchStorageError('inspect queues'))

      const runningRows = yield* db
        .select({
          jobId: qffectJobs.jobId,
          queueName: qffectJobs.queueName,
          jobName: qffectJobs.jobName,
          attempt: qffectJobs.attempt,
          workerId: qffectJobs.workerId,
          leaseExpiresAt: qffectJobs.leaseExpiresAt,
          lastHeartbeatAt: qffectJobs.lastHeartbeatAt,
          progress: qffectJobs.progress,
          progressUpdatedAt: qffectJobs.progressUpdatedAt,
        })
        .from(qffectJobs)
        .where(runningWhere)
        .orderBy(asc(qffectJobs.queueName), asc(qffectJobs.jobName), asc(qffectJobs.jobId))
        .pipe(retryTransient)
        .pipe(catchStorageError('inspect running jobs'))

      const runningByGroup = new Map<string, RunningJobSnapshot[]>()
      for (const row of runningRows) {
        const key = snapshotGroupKey(row.queueName, row.jobName)
        const group = runningByGroup.get(key) ?? []
        group.push({
          jobId: row.jobId,
          queueName: row.queueName,
          jobName: row.jobName,
          attempt: row.attempt,
          ...(row.workerId !== null ? { workerId: row.workerId } : undefined),
          ...(row.leaseExpiresAt !== null ? { leaseExpiresAt: DateTime.makeUnsafe(row.leaseExpiresAt) } : undefined),
          ...(row.lastHeartbeatAt !== null ? { lastHeartbeatAt: DateTime.makeUnsafe(row.lastHeartbeatAt) } : undefined),
          active: row.leaseExpiresAt !== null && row.leaseExpiresAt.getTime() > now.getTime(),
          ...(row.progress !== null && row.progressUpdatedAt !== null
            ? {
                progress: {
                  ...(row.progress as JobProgressUpdate),
                  updatedAt: DateTime.makeUnsafe(row.progressUpdatedAt),
                },
              }
            : undefined),
        })
        runningByGroup.set(key, group)
      }

      const groups: QueueJobSnapshot[] = rows.map((row) => {
        const counts = countsFromSnapshotRow(row)
        return {
          queueName: row.queueName,
          jobName: row.jobName,
          counts,
          ...(row.nextRunAt !== null ? { nextRunAt: DateTime.makeUnsafe(row.nextRunAt) } : undefined),
          ...(row.oldestQueuedAt !== null ? { oldestQueuedAt: DateTime.makeUnsafe(row.oldestQueuedAt) } : undefined),
          runningJobs: runningByGroup.get(snapshotGroupKey(row.queueName, row.jobName)) ?? [],
        }
      })
      return makeQueueSnapshot(request.now, groups)
    }),
  })
})

const snapshotGroupKey = (queueName: string, jobName: string): string => `${queueName}\0${jobName}`

const snapshotWhere = (request: QueueSnapshotRequest): SQL | undefined => {
  const filters: SQL[] = []
  if (request.queueNames !== undefined) {
    filters.push(request.queueNames.length === 0 ? sql`false` : inArray(qffectJobs.queueName, [...request.queueNames]))
  }
  if (request.jobNames !== undefined) {
    filters.push(request.jobNames.length === 0 ? sql`false` : inArray(qffectJobs.jobName, [...request.jobNames]))
  }
  return filters.length === 0 ? undefined : and(...filters)
}

const countsFromSnapshotRow = (row: {
  readonly total: number
  readonly queued: number
  readonly due: number
  readonly delayed: number
  readonly running: number
  readonly activeRunning: number
  readonly expiredRunning: number
  readonly completed: number
  readonly failed: number
}): QueueSnapshotCounts => ({
  ...emptyQueueSnapshotCounts(),
  total: row.total,
  queued: row.queued,
  due: row.due,
  delayed: row.delayed,
  running: row.running,
  activeRunning: row.activeRunning,
  expiredRunning: row.expiredRunning,
  completed: row.completed,
  failed: row.failed,
  terminal: row.completed + row.failed,
  backlog: row.queued + row.expiredRunning,
})
