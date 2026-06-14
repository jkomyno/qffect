import type { Duration } from 'effect'
import { DateTime, Effect, Schedule, Stream } from 'effect'
import { InvalidInspectionOptionsError } from '../errors'
import type { QffectInspectionError } from '../errors'
import { recordQueueSnapshotMetrics } from '../metrics'
import { findPositiveDurationIssue } from '../retry'
import type { QffectStorageService, QueueSnapshot, QueueSnapshotSelector } from '../storage'
import { emptyQueueSnapshotCounts, makeQueueSnapshot } from '../storage'
import type { Registry } from './registry'

export interface InspectQueuesOptions extends QueueSnapshotSelector {}

export interface QueueSnapshotStreamOptions extends InspectQueuesOptions {
  readonly interval: Duration.Input
}

export const inspectQueues = Effect.fn('Qffect.inspectQueues')(function* (
  registry: Registry,
  storage: QffectStorageService,
  options?: InspectQueuesOptions,
) {
  const now = yield* DateTime.now
  const queueNames = options?.queueNames ?? [...registry.queues.keys()]
  const snapshot = yield* storage.inspectQueues({
    now,
    queueNames,
    ...(options?.jobNames !== undefined ? { jobNames: options.jobNames } : undefined),
  })
  const enriched = addRegisteredZeroGroups(registry, snapshot, queueNames, options?.jobNames)
  yield* recordQueueSnapshotMetrics(enriched)
  return enriched
})

export const streamQueueSnapshots = (
  registry: Registry,
  storage: QffectStorageService,
  options: QueueSnapshotStreamOptions,
): Stream.Stream<QueueSnapshot, QffectInspectionError> =>
  Stream.unwrap(
    Effect.gen(function* () {
      yield* validateQueueSnapshotStreamOptions(options)
      return Stream.fromEffectSchedule(inspectQueues(registry, storage, options), Schedule.spaced(options.interval))
    }),
  )

const validateQueueSnapshotStreamOptions = Effect.fn('Qffect.validateQueueSnapshotStreamOptions')(function* (
  options: QueueSnapshotStreamOptions,
) {
  const intervalIssue = findPositiveDurationIssue(options.interval)
  if (intervalIssue !== undefined) {
    return yield* new InvalidInspectionOptionsError({ subject: 'interval', reason: intervalIssue })
  }
})

const addRegisteredZeroGroups = (
  registry: Registry,
  snapshot: QueueSnapshot,
  queueNames: readonly string[],
  jobNames: readonly string[] | undefined,
): QueueSnapshot => {
  const selectedQueues = new Set(queueNames)
  const selectedJobs = jobNames === undefined ? undefined : new Set(jobNames)
  const present = new Set(snapshot.groups.map((group) => `${group.queueName}\0${group.jobName}`))
  const groups = [...snapshot.groups]

  for (const job of registry.jobs.values()) {
    if (!selectedQueues.has(job.queue.name)) {
      continue
    }
    if (selectedJobs !== undefined && !selectedJobs.has(job.name)) {
      continue
    }
    const key = `${job.queue.name}\0${job.name}`
    if (present.has(key)) {
      continue
    }
    groups.push({
      queueName: job.queue.name,
      jobName: job.name,
      counts: emptyQueueSnapshotCounts(),
      runningJobs: [],
    })
  }

  // Preserve the storage-reported paused queues (ADR-0028): adding registered
  // zero groups changes only the group set, never the queue-level control state.
  return makeQueueSnapshot(snapshot.inspectedAt, groups, snapshot.pausedQueues)
}
