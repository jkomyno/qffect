import { DateTime, Duration, Effect, Metric } from 'effect'
import type { EnqueueResult, JobFailure } from './model'
import type { ClaimedJobRecord, PruneStorageResult, QueueSnapshot, QueueSnapshotCounts } from './storage'

type JobMetricRecord = Pick<ClaimedJobRecord, 'enqueuedAt' | 'jobName' | 'queueName'>
type JobMetricTarget = Pick<ClaimedJobRecord, 'jobName' | 'queueName'>
type LostJobReason = 'claim-lost' | 'stale-claim' | 'unknown-job'

const jobAttributes = (target: JobMetricTarget) => ({
  'qffect.job.name': target.jobName,
  'qffect.queue.name': target.queueName,
})

const withJobAttributes = <Input, State>(
  metric: Metric.Metric<Input, State>,
  target: JobMetricTarget,
): Metric.Metric<Input, State> => Metric.withAttributes(metric, jobAttributes(target))

export const QffectEnqueueResultsTotal = Metric.counter('qffect_enqueue_results_total', {
  description: 'Total qffect enqueue results by job, queue, and outcome.',
  incremental: true,
})

export const QffectEnqueuedJobsTotal = Metric.counter('qffect_jobs_enqueued_total', {
  description: 'Total qffect jobs newly enqueued.',
  incremental: true,
})

export const QffectClaimedJobsTotal = Metric.counter('qffect_jobs_claimed_total', {
  description: 'Total qffect jobs claimed by workers.',
  incremental: true,
})

export const QffectCompletedJobsTotal = Metric.counter('qffect_jobs_completed_total', {
  description: 'Total qffect jobs completed successfully.',
  incremental: true,
})

export const QffectRetryingJobsTotal = Metric.counter('qffect_jobs_retrying_total', {
  description: 'Total qffect jobs scheduled for another attempt.',
  incremental: true,
})

export const QffectFailedJobsTotal = Metric.counter('qffect_jobs_failed_total', {
  description: 'Total qffect jobs failed terminally.',
  incremental: true,
})

export const QffectLostJobsTotal = Metric.counter('qffect_jobs_lost_total', {
  description: 'Total qffect jobs whose claim was lost before settlement.',
  incremental: true,
})

export const QffectPrunedJobsTotal = Metric.counter('qffect_jobs_pruned_total', {
  description: 'Total terminal qffect jobs pruned from storage.',
  incremental: true,
})

export const QffectRunningJobsGauge = Metric.gauge('qffect_jobs_running', {
  description: 'Current qffect jobs held by this metrics registry after claim and before settlement or release.',
})

export const QffectQueueLatency = Metric.timer('qffect_queue_latency', {
  description: 'Time between qffect enqueue and worker start.',
})

export const QffectRunDuration = Metric.timer('qffect_job_run_duration', {
  description: 'Duration of qffect handler execution.',
})

export const QffectClaimDuration = Metric.timer('qffect_claim_duration', {
  description: 'Duration of qffect storage claim attempts.',
})

export const QffectSnapshotJobsGauge = Metric.gauge('qffect_queue_snapshot_jobs', {
  description: 'Storage-backed qffect queue snapshot counts by queue, job, and state.',
})

export const recordEnqueueMetrics = Effect.fn('Qffect.recordEnqueueMetrics')(function* (
  target: JobMetricTarget,
  results: readonly EnqueueResult[],
) {
  let enqueuedCount = 0
  const outcomeCounts = new Map<EnqueueResult['outcome'], number>()
  for (const result of results) {
    if (result.outcome === 'enqueued') {
      enqueuedCount += 1
    }
    outcomeCounts.set(result.outcome, (outcomeCounts.get(result.outcome) ?? 0) + 1)
  }

  if (enqueuedCount > 0) {
    yield* Metric.update(withJobAttributes(QffectEnqueuedJobsTotal, target), enqueuedCount)
  }
  for (const [outcome, count] of outcomeCounts) {
    yield* Metric.update(
      Metric.withAttributes(QffectEnqueueResultsTotal, {
        ...jobAttributes(target),
        'qffect.enqueue.outcome': outcome,
      }),
      count,
    )
  }
})

export const recordClaimMetrics = Effect.fn('Qffect.recordClaimMetrics')(function* (
  records: readonly ClaimedJobRecord[],
) {
  yield* Effect.forEach(
    records,
    (record) =>
      Effect.all(
        [
          Metric.update(withJobAttributes(QffectClaimedJobsTotal, record), 1),
          Metric.modify(withJobAttributes(QffectRunningJobsGauge, record), 1),
        ],
        { discard: true },
      ),
    { discard: true },
  )
})

export const recordJobStartedMetrics = Effect.fn('Qffect.recordJobStartedMetrics')(function* (
  record: JobMetricRecord,
  startedAt: DateTime.Utc,
) {
  const latencyMillis = Math.max(0, DateTime.toEpochMillis(startedAt) - DateTime.toEpochMillis(record.enqueuedAt))
  yield* Metric.update(withJobAttributes(QffectQueueLatency, record), Duration.millis(latencyMillis))
})

export const trackClaimDuration = <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
  effect.pipe(Effect.trackDuration(QffectClaimDuration))

export const trackJobRunDuration = <A, E, R>(
  effect: Effect.Effect<A, E, R>,
  target: JobMetricTarget,
  executionShape: 'batch' | 'single',
): Effect.Effect<A, E, R> =>
  effect.pipe(
    Effect.trackDuration(
      Metric.withAttributes(QffectRunDuration, {
        ...jobAttributes(target),
        'qffect.execution.shape': executionShape,
      }),
    ),
  )

export const recordCompletedMetrics = Effect.fn('Qffect.recordCompletedMetrics')(function* (record: JobMetricTarget) {
  yield* Effect.all(
    [
      Metric.update(withJobAttributes(QffectCompletedJobsTotal, record), 1),
      Metric.modify(withJobAttributes(QffectRunningJobsGauge, record), -1),
    ],
    { discard: true },
  )
})

export const recordRetryingMetrics = Effect.fn('Qffect.recordRetryingMetrics')(function* (record: JobMetricTarget) {
  yield* Effect.all(
    [
      Metric.update(withJobAttributes(QffectRetryingJobsTotal, record), 1),
      Metric.modify(withJobAttributes(QffectRunningJobsGauge, record), -1),
    ],
    { discard: true },
  )
})

export const recordFailedMetrics = Effect.fn('Qffect.recordFailedMetrics')(function* (
  record: JobMetricTarget,
  failure: JobFailure,
) {
  yield* Effect.all(
    [
      Metric.update(
        Metric.withAttributes(QffectFailedJobsTotal, {
          ...jobAttributes(record),
          'qffect.failure.kind': failure.kind,
        }),
        1,
      ),
      Metric.modify(withJobAttributes(QffectRunningJobsGauge, record), -1),
    ],
    { discard: true },
  )
})

export const recordLostJobCount = Effect.fn('Qffect.recordLostJobCount')(function* (
  record: JobMetricTarget,
  reason: LostJobReason,
) {
  yield* Metric.update(
    Metric.withAttributes(QffectLostJobsTotal, {
      ...jobAttributes(record),
      'qffect.lost.reason': reason,
    }),
    1,
  )
})

export const recordLostMetrics = Effect.fn('Qffect.recordLostMetrics')(function* (
  record: JobMetricTarget,
  reason: LostJobReason,
) {
  yield* Effect.all(
    [recordLostJobCount(record, reason), Metric.modify(withJobAttributes(QffectRunningJobsGauge, record), -1)],
    { discard: true },
  )
})

export const recordReleasedMetrics = Effect.fn('Qffect.recordReleasedMetrics')(function* (record: JobMetricTarget) {
  yield* Metric.modify(withJobAttributes(QffectRunningJobsGauge, record), -1)
})

export const recordPrunedMetrics = Effect.fn('Qffect.recordPrunedMetrics')(function* (result: PruneStorageResult) {
  if (result.deletedCompleted > 0) {
    yield* Metric.update(
      Metric.withAttributes(QffectPrunedJobsTotal, { 'qffect.job.state': 'completed' }),
      result.deletedCompleted,
    )
  }
  if (result.deletedFailed > 0) {
    yield* Metric.update(
      Metric.withAttributes(QffectPrunedJobsTotal, { 'qffect.job.state': 'failed' }),
      result.deletedFailed,
    )
  }
})

const snapshotCountStates = [
  'backlog',
  'queued',
  'due',
  'delayed',
  'running',
  'activeRunning',
  'expiredRunning',
  'completed',
  'failed',
  'terminal',
  'total',
] as const satisfies readonly (keyof QueueSnapshotCounts)[]

export const recordQueueSnapshotMetrics = Effect.fn('Qffect.recordQueueSnapshotMetrics')(function* (
  snapshot: QueueSnapshot,
) {
  yield* Effect.forEach(
    snapshot.groups,
    (group) =>
      Effect.forEach(
        snapshotCountStates,
        (state) =>
          Metric.update(
            Metric.withAttributes(QffectSnapshotJobsGauge, {
              'qffect.queue.name': group.queueName,
              'qffect.job.name': group.jobName,
              'qffect.snapshot.state': state,
            }),
            group.counts[state],
          ),
        { discard: true },
      ),
    { discard: true },
  )
})
