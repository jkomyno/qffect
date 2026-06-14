import { DateTime, Effect, Layer, Redacted } from 'effect'
import { QffectStorage, type PruneStorageResult, type QueueSnapshot } from 'qffect'
import { QffectStoragePostgres } from 'qffect/postgres'
import type {
  DashboardControlCapabilities,
  DashboardControlResult,
  DashboardCounts,
  DashboardJobSummary,
  DashboardOpsStatus,
  DashboardQueueGroup,
  DashboardSnapshot,
} from '../domain'
import {
  deleteDemoTerminalJob,
  enqueueDemoBurst,
  injectDemoFailures,
  pruneDemoTerminalRecords,
  readDemoSnapshot,
  replayDemoJob,
  resetDemoSource,
  setDemoQueuePaused,
  setDemoWorkerRunning,
  startDemoLongRunningJob,
} from './demo-source'

interface DashboardSource {
  readonly readSnapshot: () => Promise<DashboardSnapshot>
  readonly pauseQueue: (queueName: string) => Promise<DashboardControlResult>
  readonly resumeQueue: (queueName: string) => Promise<DashboardControlResult>
  readonly replayJob: (jobId: string) => Promise<DashboardControlResult>
  readonly deleteTerminalJob: (jobId: string) => Promise<DashboardControlResult>
  readonly pruneTerminalRecords: (limit?: number) => Promise<DashboardControlResult>
  readonly enqueueBurst: (count?: number, queueName?: string) => Promise<DashboardControlResult>
  readonly injectFailures: (count?: number) => Promise<DashboardControlResult>
  readonly startLongRunningJob: () => Promise<DashboardControlResult>
  readonly setWorkerRunning: (workerRunning: boolean) => Promise<DashboardControlResult>
  readonly reset: () => Promise<DashboardControlResult>
}

const demoCapabilities: DashboardControlCapabilities = {
  pauseResume: true,
  replay: true,
  deleteTerminal: true,
  prune: true,
  enqueueBurst: true,
  injectFailures: true,
  longRunningJob: true,
  workerToggle: true,
  reset: true,
}

const postgresCapabilities: DashboardControlCapabilities = {
  pauseResume: true,
  replay: false,
  deleteTerminal: false,
  prune: false,
  enqueueBurst: false,
  injectFailures: false,
  longRunningJob: false,
  workerToggle: false,
  reset: false,
}

const disabledCapabilities: DashboardControlCapabilities = {
  pauseResume: false,
  replay: false,
  deleteTerminal: false,
  prune: false,
  enqueueBurst: false,
  injectFailures: false,
  longRunningJob: false,
  workerToggle: false,
  reset: false,
}

const withReadOnly = (capabilities: DashboardControlCapabilities, readOnly: boolean): DashboardControlCapabilities =>
  readOnly ? disabledCapabilities : capabilities

const serverReadOnly = (): boolean =>
  globalThis.process?.env.QFFECT_DASHBOARD_READONLY === 'true' ||
  globalThis.process?.env.VITE_QFFECT_DASHBOARD_READONLY === 'true'

const sourceMode = (): 'demo' | 'postgres' =>
  globalThis.process?.env.QFFECT_DASHBOARD_SOURCE === 'postgres' ||
  globalThis.process?.env.QFFECT_DASHBOARD_POSTGRES_URL !== undefined
    ? 'postgres'
    : 'demo'

const postgresUrl = (): string | undefined => globalThis.process?.env.QFFECT_DASHBOARD_POSTGRES_URL

const iso = (value: DateTime.Utc): string => DateTime.toDateUtc(value).toISOString()

const nowIso = (): string => new Date().toISOString()

const countsFromQueueSnapshot = (counts: QueueSnapshot['totals']): DashboardCounts => ({
  backlog: counts.backlog,
  queued: counts.queued,
  due: counts.due,
  delayed: counts.delayed,
  running: counts.running,
  activeRunning: counts.activeRunning,
  expiredRunning: counts.expiredRunning,
  completed: counts.completed,
  failed: counts.failed,
  terminal: counts.terminal,
  total: counts.total,
})

const jobFromRunning = (
  job: QueueSnapshot['groups'][number]['runningJobs'][number],
  inspectedAt: string,
): DashboardJobSummary => {
  const lastHeartbeatAt = job.lastHeartbeatAt === undefined ? undefined : iso(job.lastHeartbeatAt)
  const leaseExpiresAt = job.leaseExpiresAt === undefined ? undefined : iso(job.leaseExpiresAt)
  const observedAt = lastHeartbeatAt ?? inspectedAt
  const maxAttempts = Math.max(job.attempt, 1)

  return {
    jobId: job.jobId,
    queueName: job.queueName,
    jobName: job.jobName,
    state: 'running',
    priority: 0,
    attempt: job.attempt,
    maxAttempts,
    enqueuedAt: observedAt,
    runAt: observedAt,
    workerId: job.workerId,
    leaseExpiresAt,
    lastHeartbeatAt,
    progressPercent: job.progress?.percent,
    payloadPreview: 'Running job payload is intentionally not exposed by queue snapshots.',
    retryPolicy: { maxAttempts, delayMs: 0, backoff: 'fixed' },
    attempts: [
      {
        attempt: job.attempt,
        state: 'running',
        startedAt: lastHeartbeatAt,
        workerId: job.workerId,
      },
    ],
  }
}

const snapshotFromQueueSnapshot = (
  snapshot: QueueSnapshot,
  options: {
    readonly mode: 'postgres'
    readonly readOnly: boolean
    readonly prune?: PruneStorageResult
  },
): DashboardSnapshot => {
  const inspectedAt = iso(snapshot.inspectedAt)
  const queueGroups: DashboardQueueGroup[] = snapshot.groups.map((group) => ({
    id: `${group.queueName}\0${group.jobName}`,
    queueName: group.queueName,
    jobName: group.jobName,
    paused: snapshot.pausedQueues.includes(group.queueName),
    counts: countsFromQueueSnapshot(group.counts),
    nextRunAt: group.nextRunAt === undefined ? undefined : iso(group.nextRunAt),
    oldestQueuedAt: group.oldestQueuedAt === undefined ? undefined : iso(group.oldestQueuedAt),
    runningJobs: group.runningJobs.map((job) => ({
      jobId: job.jobId,
      queueName: job.queueName,
      jobName: job.jobName,
      attempt: job.attempt,
      workerId: job.workerId,
      leaseExpiresAt: job.leaseExpiresAt === undefined ? undefined : iso(job.leaseExpiresAt),
      lastHeartbeatAt: job.lastHeartbeatAt === undefined ? undefined : iso(job.lastHeartbeatAt),
      active: job.active,
      progress:
        job.progress === undefined
          ? undefined
          : {
              message: job.progress.message,
              current: job.progress.current,
              total: job.progress.total,
              percent: job.progress.percent,
              updatedAt: iso(job.progress.updatedAt),
            },
    })),
  }))
  const jobs = snapshot.groups.flatMap((group) => group.runningJobs.map((job) => jobFromRunning(job, inspectedAt)))
  const ops: DashboardOpsStatus = {
    mode: options.mode,
    readOnly: options.readOnly,
    schemaStatus: 'ok',
    migrationVersion: 0,
    latestKnownMigrationVersion: 0,
    workerRunning: jobs.length > 0,
    capabilities: withReadOnly(postgresCapabilities, options.readOnly),
    ...(options.prune === undefined
      ? undefined
      : {
          lastPrune: {
            completed: options.prune.deletedCompleted,
            failed: options.prune.deletedFailed,
            prunedAt: nowIso(),
          },
        }),
    notes: [
      'PostgreSQL mode reads qffect-owned queue snapshots through the public storage service.',
      'Pause and resume mutate qffect queue control state; running jobs continue to settle.',
      'Full retained job rows, replay, and terminal deletion require a future qffect admin inspection API.',
    ],
  }
  return {
    inspectedAt,
    totals: countsFromQueueSnapshot(snapshot.totals),
    pausedQueues: snapshot.pausedQueues,
    queueGroups,
    jobs,
    failureGroups: [],
    workers: makeWorkersFromJobs(jobs),
    ops,
  }
}

const makeWorkersFromJobs = (jobs: readonly DashboardJobSummary[]): DashboardSnapshot['workers'] => {
  const workers = new Map<string, DashboardJobSummary[]>()
  const now = nowIso()
  for (const job of jobs) {
    if (job.workerId !== undefined) {
      workers.set(job.workerId, [...(workers.get(job.workerId) ?? []), job])
    }
  }
  return [...workers.entries()].map(([workerId, workerJobs]) => {
    const progress = progressValues(workerJobs)
    return {
      workerId,
      activeJobs: workerJobs.length,
      expiredClaims: workerJobs.filter((job) => job.leaseExpiresAt !== undefined && job.leaseExpiresAt <= now).length,
      queueNames: [...new Set(workerJobs.map((job) => job.queueName))].toSorted(),
      lastHeartbeatAt: workerJobs
        .flatMap((job) => (job.lastHeartbeatAt === undefined ? [] : [job.lastHeartbeatAt]))
        .toSorted()
        .at(-1),
      averageProgress:
        progress.length === 0
          ? undefined
          : Math.round(progress.reduce((sum, value) => sum + value, 0) / progress.length),
    }
  })
}

const progressValues = (jobs: readonly DashboardJobSummary[]): readonly number[] =>
  jobs.flatMap((job) => (job.progressPercent === undefined ? [] : [job.progressPercent]))

const readDemoSnapshotWithPolicy = (): DashboardSnapshot => {
  const readOnly = serverReadOnly()
  const snapshot = readDemoSnapshot()
  return {
    ...snapshot,
    ops: {
      ...snapshot.ops,
      readOnly,
      capabilities: withReadOnly(demoCapabilities, readOnly),
    },
  }
}

const demoResult = (result: DashboardControlResult): DashboardControlResult => ({
  ...result,
  snapshot: readDemoSnapshotWithPolicy(),
})

const guardReadOnly = async (
  snapshot: () => Promise<DashboardSnapshot>,
): Promise<DashboardControlResult | undefined> => {
  if (!serverReadOnly()) {
    return undefined
  }
  return {
    ok: false,
    message: 'Dashboard is running in server-side read-only mode.',
    snapshot: await snapshot(),
  }
}

const unsupported = async (
  message: string,
  snapshot: () => Promise<DashboardSnapshot>,
): Promise<DashboardControlResult> => ({
  ok: false,
  message,
  snapshot: await snapshot(),
})

const storageLayer = (): Layer.Layer<QffectStorage, unknown> => {
  const url = postgresUrl()
  if (url === undefined || url.length === 0) {
    throw new Error('QFFECT_DASHBOARD_POSTGRES_URL is required for postgres dashboard mode')
  }
  return QffectStoragePostgres.layerUrl(Redacted.make(url), { runMigrations: false })
}

const runWithPostgresStorage = <A>(effect: Effect.Effect<A, unknown, QffectStorage>): Promise<A> =>
  Effect.runPromise(effect.pipe(Effect.provide(storageLayer())))

const readPostgresSnapshot = (prune?: PruneStorageResult): Promise<DashboardSnapshot> =>
  runWithPostgresStorage(
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      const now = yield* DateTime.now
      const snapshot = yield* storage.inspectQueues({ now })
      return snapshotFromQueueSnapshot(snapshot, { mode: 'postgres', readOnly: serverReadOnly(), prune })
    }),
  )

const postgresControlResult = async (message: string, prune?: PruneStorageResult): Promise<DashboardControlResult> => ({
  ok: true,
  message,
  snapshot: await readPostgresSnapshot(prune),
})

const postgresSource: DashboardSource = {
  readSnapshot: () => readPostgresSnapshot(),
  pauseQueue: async (queueName) => {
    const readOnly = await guardReadOnly(readPostgresSnapshot)
    if (readOnly !== undefined) {
      return readOnly
    }
    await runWithPostgresStorage(
      Effect.gen(function* () {
        const storage = yield* QffectStorage
        const now = yield* DateTime.now
        yield* storage.setQueuePaused({ queueName, paused: true, now })
      }),
    )
    return postgresControlResult(`Paused ${queueName}. Running jobs continue to settle.`)
  },
  resumeQueue: async (queueName) => {
    const readOnly = await guardReadOnly(readPostgresSnapshot)
    if (readOnly !== undefined) {
      return readOnly
    }
    await runWithPostgresStorage(
      Effect.gen(function* () {
        const storage = yield* QffectStorage
        const now = yield* DateTime.now
        yield* storage.setQueuePaused({ queueName, paused: false, now })
      }),
    )
    return postgresControlResult(`Resumed ${queueName}. New due claims are eligible again.`)
  },
  replayJob: (jobId) =>
    unsupported(`Replay for ${jobId} requires a qffect terminal-job inspection API.`, readPostgresSnapshot),
  deleteTerminalJob: (jobId) =>
    unsupported(`Deleting ${jobId} requires a qffect terminal-job inspection API.`, readPostgresSnapshot),
  pruneTerminalRecords: () =>
    unsupported(
      'Retention pruning requires an application Qffect service so runtime policy is honored.',
      readPostgresSnapshot,
    ),
  enqueueBurst: () => unsupported('Demo burst enqueue is not available in PostgreSQL mode.', readPostgresSnapshot),
  injectFailures: () => unsupported('Failure injection is not available in PostgreSQL mode.', readPostgresSnapshot),
  startLongRunningJob: () =>
    unsupported('Long-running demo jobs are not available in PostgreSQL mode.', readPostgresSnapshot),
  setWorkerRunning: () =>
    unsupported('Worker start/stop is not controlled by the dashboard in PostgreSQL mode.', readPostgresSnapshot),
  reset: () => unsupported('Reset is not available in PostgreSQL mode.', readPostgresSnapshot),
}

const demoSource: DashboardSource = {
  readSnapshot: async () => readDemoSnapshotWithPolicy(),
  pauseQueue: async (queueName) => {
    const readOnly = await guardReadOnly(demoSource.readSnapshot)
    return readOnly ?? demoResult(setDemoQueuePaused(queueName, true))
  },
  resumeQueue: async (queueName) => {
    const readOnly = await guardReadOnly(demoSource.readSnapshot)
    return readOnly ?? demoResult(setDemoQueuePaused(queueName, false))
  },
  replayJob: async (jobId) => {
    const readOnly = await guardReadOnly(demoSource.readSnapshot)
    return readOnly ?? demoResult(replayDemoJob(jobId))
  },
  deleteTerminalJob: async (jobId) => {
    const readOnly = await guardReadOnly(demoSource.readSnapshot)
    return readOnly ?? demoResult(deleteDemoTerminalJob(jobId))
  },
  pruneTerminalRecords: async (limit) => {
    const readOnly = await guardReadOnly(demoSource.readSnapshot)
    return readOnly ?? demoResult(pruneDemoTerminalRecords(limit))
  },
  enqueueBurst: async (count, queueName) => {
    const readOnly = await guardReadOnly(demoSource.readSnapshot)
    return readOnly ?? demoResult(enqueueDemoBurst(count, queueName))
  },
  injectFailures: async (count) => {
    const readOnly = await guardReadOnly(demoSource.readSnapshot)
    return readOnly ?? demoResult(injectDemoFailures(count))
  },
  startLongRunningJob: async () => {
    const readOnly = await guardReadOnly(demoSource.readSnapshot)
    return readOnly ?? demoResult(startDemoLongRunningJob())
  },
  setWorkerRunning: async (workerRunning) => {
    const readOnly = await guardReadOnly(demoSource.readSnapshot)
    return readOnly ?? demoResult(setDemoWorkerRunning(workerRunning))
  },
  reset: async () => {
    const readOnly = await guardReadOnly(demoSource.readSnapshot)
    return readOnly ?? demoResult(resetDemoSource())
  },
}

export const dashboardSource = (): DashboardSource => (sourceMode() === 'postgres' ? postgresSource : demoSource)
