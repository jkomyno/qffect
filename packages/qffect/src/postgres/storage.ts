import { and, asc, eq, gt, inArray, isNotNull, lt, or, sql, type SQL } from 'drizzle-orm'
import * as PgDrizzle from 'drizzle-orm/effect-postgres'
import { Array as Arr, DateTime, Effect, Order } from 'effect'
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
  type QueueSnapshotBaseCounts,
  type QueueSnapshotCounts,
  type QueueSnapshotRequest,
  type RunningJobSnapshot,
  type ReleaseStorageRequest,
  type RetryStorageRequest,
  type SetQueuePausedStorageRequest,
  type TerminalStatePruneRequest,
  type UpdateJobProgressStorageRequest,
  deriveQueueSnapshotCounts,
  makeQueueSnapshot,
} from '../storage'
import { catchStorageError, isRetryableStorageCause, transitionResult } from './errors'
import { decodeClaimedJob, rawRows, toDbDate, toInsert, toStoredFailure, toStoredProgress } from './rows'
import { advisoryLockKeys, qffectJobs, qffectQueues } from './schema'

// Settlement and liveness operations intentionally fence differently.
// Settlement (complete/retry/fail/release) only needs the owner triple: every
// reclaim rotates `lease_token`, and PostgreSQL row locks serialize writers, so
// an expired but unstolen owner can settle finished work while a stolen claim
// returns `stale`. Heartbeat/progress are liveness writes for work still in
// progress, so they additionally require an active lease and must not resurrect
// an expired run that `claimBatch` may recover.
const claimOwnerMatches = (request: {
  readonly jobId: JobId
  readonly workerId: string
  readonly leaseToken: string
}) =>
  and(
    eq(qffectJobs.jobId, request.jobId),
    eq(qffectJobs.state, 'running'),
    eq(qffectJobs.workerId, request.workerId),
    eq(qffectJobs.leaseToken, request.leaseToken),
  )

const claimMatches = (
  request: { readonly jobId: JobId; readonly workerId: string; readonly leaseToken: string },
  validAt: DateTime.Utc,
) => and(claimOwnerMatches(request), gt(qffectJobs.leaseExpiresAt, toDbDate(validAt)))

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

type ClaimPhaseOrder = 'priority' | 'age'

type ClaimPhaseRow = Record<string, unknown> & {
  readonly outcome: 'claimed' | 'failed' | 'skipped'
  readonly jobId: string | null
  readonly jobName: string | null
  readonly queueName: string | null
  readonly input: unknown
  readonly state: string | null
  readonly attempt: number | null
  readonly maxAttempts: number | null
  readonly retryPolicy: unknown
  readonly priority: number | null
  readonly enqueuedAt: Date | null
  readonly runAt: Date | null
  readonly completedAt: Date | null
  readonly failedAt: Date | null
  readonly idempotencyKey: string | null
  readonly failure: unknown
  readonly progress: unknown
  readonly progressUpdatedAt: Date | null
  readonly workerId: string | null
  readonly leaseToken: string | null
  readonly leaseExpiresAt: Date | null
  readonly lastHeartbeatAt: Date | null
}

const claimOrderFor = (alias: 'q' | 'c' | 'unqualified', order: ClaimPhaseOrder): SQL => {
  if (alias === 'q') {
    return order === 'priority'
      ? sql`q.priority asc, q.run_at asc, q.enqueued_at asc, q.job_id asc`
      : sql`q.run_at asc, q.enqueued_at asc, q.job_id asc`
  }
  if (alias === 'c') {
    return order === 'priority'
      ? sql`c.priority asc, c.run_at asc, c.enqueued_at asc, c.job_id asc`
      : sql`c.run_at asc, c.enqueued_at asc, c.job_id asc`
  }
  return order === 'priority'
    ? sql`priority asc, run_at asc, enqueued_at asc, job_id asc`
    : sql`run_at asc, enqueued_at asc, job_id asc`
}

const claimRowSelection = sql`
  claimed."jobId" as "jobId",
  claimed."jobName" as "jobName",
  claimed."queueName" as "queueName",
  claimed.input as input,
  claimed.state as state,
  claimed.attempt as attempt,
  claimed."maxAttempts" as "maxAttempts",
  claimed."retryPolicy" as "retryPolicy",
  claimed.priority as priority,
  claimed."enqueuedAt" as "enqueuedAt",
  claimed."runAt" as "runAt",
  claimed."completedAt" as "completedAt",
  claimed."failedAt" as "failedAt",
  claimed."idempotencyKey" as "idempotencyKey",
  claimed.failure as failure,
  claimed.progress as progress,
  claimed."progressUpdatedAt" as "progressUpdatedAt",
  claimed."workerId" as "workerId",
  claimed."leaseToken" as "leaseToken",
  claimed."leaseExpiresAt" as "leaseExpiresAt",
  claimed."lastHeartbeatAt" as "lastHeartbeatAt"
`

const claimReturning = sql`
  j.job_id as "jobId",
  j.job_name as "jobName",
  j.queue_name as "queueName",
  j.input as input,
  j.state as state,
  j.attempt as attempt,
  j.max_attempts as "maxAttempts",
  j.retry_policy as "retryPolicy",
  j.priority as priority,
  j.enqueued_at as "enqueuedAt",
  j.run_at as "runAt",
  j.completed_at as "completedAt",
  j.failed_at as "failedAt",
  j.idempotency_key as "idempotencyKey",
  j.failure as failure,
  j.progress as progress,
  j.progress_updated_at as "progressUpdatedAt",
  j.worker_id as "workerId",
  j.lease_token as "leaseToken",
  j.lease_expires_at as "leaseExpiresAt",
  j.last_heartbeat_at as "lastHeartbeatAt"
`

const claimedRowFromPhase = (row: ClaimPhaseRow): Record<string, unknown> => ({
  jobId: row.jobId,
  jobName: row.jobName,
  queueName: row.queueName,
  input: row.input,
  state: row.state,
  attempt: row.attempt,
  maxAttempts: row.maxAttempts,
  retryPolicy: row.retryPolicy,
  priority: row.priority,
  enqueuedAt: row.enqueuedAt,
  runAt: row.runAt,
  completedAt: row.completedAt,
  failedAt: row.failedAt,
  idempotencyKey: row.idempotencyKey,
  failure: row.failure,
  progress: row.progress,
  progressUpdatedAt: row.progressUpdatedAt,
  workerId: row.workerId,
  leaseToken: row.leaseToken,
  leaseExpiresAt: row.leaseExpiresAt,
  lastHeartbeatAt: row.lastHeartbeatAt,
})

const jobIdFromClaimedRawRow = Effect.fn('QffectStoragePostgres.jobIdFromClaimedRawRow')(function* (
  row: Record<string, unknown>,
  decodeError: QffectStorageError,
): Effect.fn.Return<JobId, QffectStorageError> {
  const jobId = row.jobId
  if (typeof jobId !== 'string') {
    return yield* new QffectStorageError({
      operation: 'claimBatch',
      message: 'PostgreSQL claimed row could not be decoded and did not expose a string jobId',
      cause: { decodeError, rawJobId: jobId },
    })
  }
  return jobId
})

const claimedRowDecodeFailure = (jobId: JobId, decodeError: QffectStorageError): JobFailure => ({
  kind: 'defect',
  message: `Claimed PostgreSQL job ${jobId} could not be decoded after claim: ${decodeError.message}`,
  defect: {
    jobId,
    operation: decodeError.operation,
    message: decodeError.message,
    cause: decodeError.cause,
  },
})

// Composes the per-job-name idempotency scope into one collision-free map key.
// Length-prefixing the job name keeps the boundary unambiguous for any value.
const idempotencyMapKey = (jobName: string, key: string): string => `${jobName.length}:${jobName}:${key}`

const byQueueName: Order.Order<QueueClaimPolicy> = Order.mapInput(Order.String, (queue: QueueClaimPolicy) => queue.name)

// Code-unit name order, deduplicated by name (last entry wins, mirroring the
// memory adapter's claim path and the capacity map below), so each queue is
// locked, capacity-counted, and drained exactly once per claim attempt. This
// matches claim-order tiebreaks and PostgreSQL's pinned `COLLATE "C"` for
// ASCII queue names.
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
            // Duplicate job ids are caller bugs and fail before idempotency
            // deduplication, matching the memory adapter's all-or-nothing
            // validation order.
            const seenIds = new Set<JobId>()
            for (const record of records) {
              if (seenIds.has(record.jobId)) {
                return yield* new QffectStorageError({
                  operation: 'enqueueBatch',
                  message: `Duplicate job id ${record.jobId}`,
                })
              }
              seenIds.add(record.jobId)
            }

            const existingRows = yield* tx
              .select({ jobId: qffectJobs.jobId })
              .from(qffectJobs)
              .where(
                inArray(
                  qffectJobs.jobId,
                  records.map((record) => record.jobId),
                ),
              )
            const existingIds = new Set(existingRows.map((row) => row.jobId))
            const duplicate = records.find((record) => existingIds.has(record.jobId))
            if (duplicate !== undefined) {
              return yield* new QffectStorageError({
                operation: 'enqueueBatch',
                message: `Duplicate job id ${duplicate.jobId}`,
              })
            }

            const values = yield* Effect.forEach(records, (record) => toInsert(record))

            // One multi-row insert, conflict-guarded on (jobName,
            // idempotencyKey): `on conflict do nothing` skips a row whose key
            // already exists — a retained record, or an earlier row of this
            // same statement (first-wins within the batch) — while the partial
            // index leaves keyless rows to insert unconditionally. Duplicate
            // job ids were rejected above; the primary key remains the
            // concurrent-insert backstop and rolls the whole batch back.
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
      const rawClaimed = yield* db
        .transaction((tx) =>
          Effect.gen(function* () {
            const claimed: Record<string, unknown>[] = []
            const failedExhausted = yield* toStoredFailure(expiredLeaseFailure)
            const failedExhaustedJson = JSON.stringify(failedExhausted)

            for (const queue of queues) {
              if (claimed.length >= request.maxCount) {
                break
              }
              // READ COMMITTED fixes a statement's snapshot before the
              // statement can block on a statement-local advisory lock. Take
              // the transaction-scoped queue lock in its own statement so each
              // later drain statement counts running jobs from a snapshot taken
              // after competing claim transactions have committed. Queues are
              // visited in sorted order by `queuesByName`, preserving deadlock
              // freedom when a request claims across multiple queues.
              yield* tx.execute(sql`select pg_advisory_xact_lock(${advisoryLockKeys.claim}, hashtext(${queue.name}))`)

              // A holder so the two starvation phases share one queue capacity:
              // together they never exceed the queue's free slots or `maxCount`.
              const cap = { value: request.maxCount - claimed.length }

              // One refill loop of this queue under `where`/`orderBy`, draining
              // its remaining capacity. The aged and priority phases reuse it.
              const drainPhase = (phaseFilter: SQL, order: ClaimPhaseOrder) =>
                Effect.gen(function* () {
                  while (cap.value > 0 && claimed.length < request.maxCount) {
                    const take = Math.min(cap.value, request.maxCount - claimed.length)
                    const rows = rawRows(
                      yield* tx.execute<ClaimPhaseRow>(sql`
                        with active_running as (
                          select count(*)::integer as running
                          from qffect_jobs
                          where queue_name = ${queue.name}
                            and state = 'running'
                            and lease_expires_at > ${toDbDate(request.now)}
                        ),
                        capacity as (
                          select greatest(0, least(${take}, ${queue.concurrency} - active_running.running))::integer as take
                          from active_running
                        ),
                        queued_candidates as (
                          select q.job_id, q.state, q.attempt, q.max_attempts, q.priority, q.run_at, q.enqueued_at
                          from qffect_jobs q
                          cross join capacity
                          where capacity.take > 0
                            and q.queue_name = ${queue.name}
                            and q.state = 'queued'
                            and q.run_at <= ${toDbDate(request.now)}
                            -- This statement is already per queue: q.queue_name is pinned
                            -- to the queue.name parameter above, so pq.queue_name =
                            -- queue.name is semantically identical to pq.queue_name =
                            -- q.queue_name. Keeping the anti-join uncorrelated prevents
                            -- the row-estimate collapse that forces a full backlog scan
                            -- plus sort instead of an early-stopping ordered index scan.
                            and not exists (select 1 from qffect_queues pq where pq.queue_name = ${queue.name})
                            ${phaseFilter}
                          order by ${claimOrderFor('q', order)}
                          limit (select take from capacity)
                          for update of q skip locked
                        ),
                        expired_candidates as (
                          select q.job_id, q.state, q.attempt, q.max_attempts, q.priority, q.run_at, q.enqueued_at
                          from qffect_jobs q
                          cross join capacity
                          where capacity.take > 0
                            and q.queue_name = ${queue.name}
                            and q.state = 'running'
                            and q.lease_expires_at <= ${toDbDate(request.now)}
                            -- This statement is already per queue: q.queue_name is pinned
                            -- to the queue.name parameter above, so pq.queue_name =
                            -- queue.name is semantically identical to pq.queue_name =
                            -- q.queue_name. Keeping the anti-join uncorrelated prevents
                            -- the row-estimate collapse that forces a full backlog scan
                            -- plus sort instead of an early-stopping ordered index scan.
                            and not exists (select 1 from qffect_queues pq where pq.queue_name = ${queue.name})
                            ${phaseFilter}
                          order by ${claimOrderFor('q', order)}
                          limit (select take from capacity)
                          for update of q skip locked
                        ),
                        ordered_candidates as (
                          select *
                          from (
                            select * from queued_candidates
                            union all
                            select * from expired_candidates
                          ) candidates
                          order by ${claimOrderFor('unqualified', order)}
                          limit (select take from capacity)
                        ),
                        exhausted_candidates as (
                          select *
                          from ordered_candidates
                          where state = 'running'
                            and attempt >= max_attempts
                        ),
                        failed as (
                          update qffect_jobs j
                          set
                            worker_id = null,
                            lease_token = null,
                            lease_expires_at = null,
                            last_heartbeat_at = null,
                            state = 'failed',
                            failed_at = ${toDbDate(request.now)},
                            failure = ${failedExhaustedJson}::jsonb
                          where j.job_id in (select job_id from exhausted_candidates)
                            and j.state = 'running'
                            and j.lease_expires_at <= ${toDbDate(request.now)}
                          returning j.job_id
                        ),
                        claimable_candidates as (
                          select *
                          from ordered_candidates
                          where state <> 'running'
                            or attempt < max_attempts
                        ),
                        claimed as (
                          update qffect_jobs j
                          set
                            state = 'running',
                            worker_id = ${request.workerId},
                            lease_token = ${request.leaseToken},
                            lease_expires_at = ${toDbDate(request.leaseExpiresAt)},
                            last_heartbeat_at = ${toDbDate(request.now)},
                            failure = null,
                            progress = null,
                            progress_updated_at = null,
                            attempt = case when j.state = 'running' then j.attempt + 1 else j.attempt end
                          where j.job_id in (select job_id from claimable_candidates)
                          returning ${claimReturning}
                        )
                        select
                          case
                            when claimed."jobId" is not null then 'claimed'
                            when failed.job_id is not null then 'failed'
                            else 'skipped'
                          end as "outcome",
                          ${claimRowSelection}
                        from ordered_candidates c
                        left join claimed on claimed."jobId" = c.job_id
                        left join failed on failed.job_id = c.job_id
                        order by ${claimOrderFor('c', order)}
                      `),
                    )

                    if (rows.length === 0) {
                      break
                    }

                    for (const row of rows) {
                      if (row.outcome === 'skipped') {
                        return yield* new QffectStorageError({
                          operation: 'claimBatch',
                          message: 'PostgreSQL claim selected a candidate but neither claimed nor failed it',
                        })
                      }
                      if (row.outcome === 'claimed') {
                        claimed.push(claimedRowFromPhase(row))
                      }
                    }
                    cap.value -= rows.filter((row) => row.outcome === 'claimed').length

                    if (rows.length < take) {
                      // The selection came up short, so nothing more matches
                      // `where` on this queue; a further iteration only re-proves it.
                      break
                    }
                  }
                })

              if (request.agedBefore === undefined) {
                // No starvation override: one strict-priority drain (ADR-0023).
                yield* drainPhase(sql``, 'priority')
              } else {
                // ADR-0027: records claimable since at or before the cutoff
                // drain oldest-first, then the rest in priority order. The two
                // `run_at` filters partition the claimable set, so the phases
                // never overlap and concatenate into the effective order.
                const cutoff = toDbDate(request.agedBefore)
                yield* drainPhase(sql`and q.run_at <= ${cutoff}`, 'age')
                yield* drainPhase(sql`and q.run_at > ${cutoff}`, 'priority')
              }
            }

            return claimed
          }),
        )
        .pipe(retryTransient)
        .pipe(catchStorageError('claimBatch'))

      const failUndecodableClaimedRow = Effect.fn('QffectStoragePostgres.failUndecodableClaimedRow')(function* (
        row: Record<string, unknown>,
        decodeError: QffectStorageError,
      ): Effect.fn.Return<void, QffectStorageError> {
        const jobId = yield* jobIdFromClaimedRawRow(row, decodeError)
        const failure = yield* toStoredFailure(claimedRowDecodeFailure(jobId, decodeError))

        // Fail instead of release: releasing an undecodable row would put it
        // straight back at the head of claim order and livelock the queue.
        // Terminal failure leaves it for inspect/replay/delete admin flows.
        yield* db
          .update(qffectJobs)
          .set({
            ...clearClaim,
            state: 'failed',
            failedAt: toDbDate(request.now),
            failure,
          })
          .where(claimOwnerMatches({ jobId, workerId: request.workerId, leaseToken: request.leaseToken }))
          .returning({ jobId: qffectJobs.jobId })
          .pipe(retryTransient)
          .pipe(catchStorageError('fail undecodable claimed row'))
      })

      const claimed: ClaimedJobRecord[] = []
      for (const row of rawClaimed) {
        const decoded = yield* decodeClaimedJob(row).pipe(
          Effect.catch((decodeError) =>
            Effect.gen(function* () {
              yield* failUndecodableClaimedRow(row, decodeError)
              return undefined
            }),
          ),
        )
        if (decoded !== undefined) {
          claimed.push(decoded)
        }
      }
      return claimed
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
        .where(claimOwnerMatches(request))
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
          progress: null,
          progressUpdatedAt: null,
        })
        .where(claimOwnerMatches(request))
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
        .where(claimOwnerMatches(request))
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
            // The first advisory-lock key names the prune family, so the
            // second key only needs one process-wide subject.
            const lock = rawRows(
              yield* tx.execute<{ readonly acquired: boolean }>(
                sql`select pg_try_advisory_xact_lock(${advisoryLockKeys.prune}, 0) as acquired`,
              ),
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
          progress: null,
          progressUpdatedAt: null,
        })
        .where(claimOwnerMatches(request))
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
      const inspection = yield* db
        .transaction((tx) =>
          Effect.gen(function* () {
            // All inspection reads must share one PostgreSQL snapshot so
            // counts, running-job rows, and paused queues are internally
            // consistent. `read only` documents and enforces that inspection
            // never writes.
            yield* tx.execute(sql`set transaction isolation level repeatable read read only`)

            const rows = yield* tx
              .select({
                queueName: qffectJobs.queueName,
                jobName: qffectJobs.jobName,
                due: sql<number>`count(*) filter (where ${qffectJobs.state} = 'queued' and ${qffectJobs.runAt} <= ${now})::int`,
                delayed: sql<number>`count(*) filter (where ${qffectJobs.state} = 'queued' and ${qffectJobs.runAt} > ${now})::int`,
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

            const runningRows = yield* tx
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

            // Paused state is queue-level (ADR-0028): select the paused names
            // among the inspected queues straight from the control table the
            // claim enforces, so a fully drained paused queue with no job
            // group still reports. The `jobNames` selector never narrows it.
            const pausedRows = yield* tx
              .select({ queueName: qffectQueues.queueName, pausedAt: qffectQueues.pausedAt })
              .from(qffectQueues)
              .where(pausedQueuesWhere(request))

            return { pausedRows, rows, runningRows }
          }),
        )
        .pipe(retryTransient)
        .pipe(catchStorageError('inspect queues'))

      const runningByGroup = new Map<string, RunningJobSnapshot[]>()
      for (const row of inspection.runningRows) {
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

      const groups: QueueJobSnapshot[] = inspection.rows.map((row) => {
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
      return makeQueueSnapshot(
        request.now,
        groups,
        inspection.pausedRows.map((row) => ({ queueName: row.queueName, pausedAt: DateTime.makeUnsafe(row.pausedAt) })),
      )
    }),

    setQueuePaused: Effect.fn('QffectStoragePostgres.setQueuePaused')(function* (
      request: SetQueuePausedStorageRequest,
    ): Effect.fn.Return<void, QffectStorageError> {
      // One mutator, idempotent by construction (ADR-0028): pausing inserts a
      // row whose presence means paused, ignoring a conflict on an already-paused
      // queue; resuming deletes the row, a no-op when the queue is already active.
      const write = request.paused
        ? db
            .insert(qffectQueues)
            .values({ queueName: request.queueName, pausedAt: toDbDate(request.now) })
            .onConflictDoNothing({ target: qffectQueues.queueName })
        : db.delete(qffectQueues).where(eq(qffectQueues.queueName, request.queueName))
      yield* write.pipe(retryTransient).pipe(catchStorageError('set queue paused'))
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

// Paused state is queue-level, so only the queue selector narrows it (a
// `jobNames`-only inspection still reports every paused queue). An explicit
// empty queue selection matches no queue, like `snapshotWhere`.
const pausedQueuesWhere = (request: QueueSnapshotRequest): SQL | undefined => {
  if (request.queueNames === undefined) {
    return undefined
  }
  return request.queueNames.length === 0 ? sql`false` : inArray(qffectQueues.queueName, [...request.queueNames])
}

const countsFromSnapshotRow = (row: {
  readonly due: number
  readonly delayed: number
  readonly activeRunning: number
  readonly expiredRunning: number
  readonly completed: number
  readonly failed: number
}): QueueSnapshotCounts => deriveQueueSnapshotCounts(row satisfies QueueSnapshotBaseCounts)
