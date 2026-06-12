import { and, asc, eq, gt, inArray, isNotNull, lt, lte, or, sql } from 'drizzle-orm'
import * as PgDrizzle from 'drizzle-orm/effect-postgres'
import { DateTime, Effect } from 'effect'
import { QffectStorageError } from '../errors'
import type { EnqueueResult, JobFailure, JobId } from '../model'
import { makeStorageTransientRetrySchedule, QffectStorageTransientRetryPolicy } from '../policy'
import {
  QffectStorage,
  type ClaimBatchStorageRequest,
  type ClaimedJobRecord,
  type ClaimTransitionResult,
  type CompleteStorageRequest,
  type EnqueueStorageRequest,
  type FailStorageRequest,
  type HeartbeatStorageRequest,
  type PruneStorageRequest,
  type PruneStorageResult,
  type QueueClaimPolicy,
  type ReleaseStorageRequest,
  type RetryStorageRequest,
  type TerminalStatePruneRequest,
} from '../storage'
import { catchStorageError, isRetryableStorageCause, toStorageError, transitionResult } from './errors'
import { decodeClaimedJob, toDbDate, toInsert, toStoredFailure } from './rows'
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

const byQueueName = (left: QueueClaimPolicy, right: QueueClaimPolicy) => left.name.localeCompare(right.name)

const queuesByName = (queues: readonly QueueClaimPolicy[]) => {
  const sorted: QueueClaimPolicy[] = []
  for (const queue of queues) {
    const index = sorted.findIndex((existing) => byQueueName(queue, existing) < 0)
    if (index === -1) {
      sorted.push(queue)
    } else {
      sorted.splice(index, 0, queue)
    }
  }
  return sorted
}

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
    enqueue: Effect.fn('QffectStoragePostgres.enqueue')(function* ({
      record,
    }: EnqueueStorageRequest): Effect.fn.Return<EnqueueResult, QffectStorageError> {
      const values = yield* toInsert(record)
      if (record.idempotencyKey === undefined) {
        yield* db
          .insert(qffectJobs)
          .values(values)
          .pipe(Effect.mapError((cause) => toStorageError('enqueue', cause)))
        return { jobId: record.jobId, outcome: 'enqueued' }
      }

      const inserted = yield* db
        .insert(qffectJobs)
        .values(values)
        .onConflictDoNothing({
          target: [qffectJobs.jobName, qffectJobs.idempotencyKey],
          where: isNotNull(qffectJobs.idempotencyKey),
        })
        .returning({ jobId: qffectJobs.jobId })
        .pipe(Effect.mapError((cause) => toStorageError('enqueue', cause)))

      if (inserted.length === 1) {
        return { jobId: record.jobId, outcome: 'enqueued' }
      }

      const [existing] = yield* db
        .select({ jobId: qffectJobs.jobId })
        .from(qffectJobs)
        .where(and(eq(qffectJobs.jobName, record.jobName), eq(qffectJobs.idempotencyKey, record.idempotencyKey)))
        .limit(1)
        .pipe(Effect.mapError((cause) => toStorageError('enqueue idempotent lookup', cause)))

      if (existing === undefined) {
        return yield* new QffectStorageError({
          operation: 'enqueue',
          message: `Idempotency conflict did not resolve for job ${record.jobId}`,
        })
      }

      return { jobId: existing.jobId, outcome: 'idempotent' }
    }),

    claimBatch: Effect.fn('QffectStoragePostgres.claimBatch')(function* (
      request: ClaimBatchStorageRequest,
    ): Effect.fn.Return<readonly ClaimedJobRecord[], QffectStorageError> {
      const queues = queuesByName(request.queues)
      return yield* db
        .transaction((tx) =>
          Effect.gen(function* () {
            const claimed: ClaimedJobRecord[] = []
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
              let freeCapacity = queue.concurrency - running

              while (freeCapacity > 0 && claimed.length < request.maxCount) {
                const take = Math.min(freeCapacity, request.maxCount - claimed.length)
                const candidates = yield* tx
                  .select()
                  .from(qffectJobs)
                  .where(
                    and(
                      eq(qffectJobs.queueName, queue.name),
                      or(
                        and(eq(qffectJobs.state, 'queued'), lte(qffectJobs.runAt, toDbDate(request.now))),
                        and(eq(qffectJobs.state, 'running'), lte(qffectJobs.leaseExpiresAt, toDbDate(request.now))),
                      ),
                    ),
                  )
                  .orderBy(
                    // Claim order within a queue (ADR-0023): smaller priority
                    // claims earlier, every column ascending.
                    asc(qffectJobs.priority),
                    asc(qffectJobs.runAt),
                    asc(qffectJobs.enqueuedAt),
                    asc(qffectJobs.jobId),
                  )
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

                // `returning` order is unspecified; restore the claim order
                // the candidate selection established.
                const claimOrder = new Map(candidates.map((candidate, index) => [candidate.jobId, index] as const))
                rows.sort((left, right) => (claimOrder.get(left.jobId) ?? 0) - (claimOrder.get(right.jobId) ?? 0))
                for (const row of rows) {
                  claimed.push(yield* decodeClaimedJob(row))
                }
                freeCapacity -= rows.length

                if (candidates.length < take) {
                  // The selection came up short, so nothing claimable is left
                  // on this queue; a further iteration could only re-prove it.
                  break
                }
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
  })
})
