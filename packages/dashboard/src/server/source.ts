import * as Pg from '@effect/sql-pg/PgClient'
import { DateTime, Effect, Layer, ManagedRuntime, Redacted } from 'effect'
import {
  Qffect,
  QffectStorage,
  defineQueue,
  type PruneStorageResult,
  type QueueDefinition,
  type QueueSnapshot,
} from 'qffect'
import {
  QffectStoragePostgres,
  type QffectPostgresDeleteTerminalJobResult,
  type QffectPostgresInspectedJob,
  type QffectPostgresReplayTerminalJobResult,
  type QffectPostgresSchemaStatus,
  type QffectPostgresThroughput,
} from 'qffect/postgres'
import {
  emptyDashboardCounts,
  emptyDashboardThroughput,
  type DashboardControlCapabilities,
  type DashboardControlResult,
  type DashboardCounts,
  type DashboardJobSummary,
  type DashboardOpsStatus,
  type DashboardQueueGroup,
  type DashboardSnapshot,
  type DashboardThroughput,
} from '../domain'
import { dashboardSourceMode, databaseUrl, isDashboardReadOnly } from '../env'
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

export interface DashboardSource {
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

type PostgresRunStorage = <A, E>(effect: Effect.Effect<A, E, QffectStorage | Pg.PgClient>) => Promise<A>

type PostgresControlSnapshotEffect = (
  prune?: PruneStorageResult,
) => Effect.Effect<DashboardSnapshot, unknown, QffectStorage | Pg.PgClient>

interface PostgresAdminEffects {
  readonly inspectSchemaStatus: () => Effect.Effect<QffectPostgresSchemaStatus, unknown, Pg.PgClient>
  readonly replayTerminalJob: (
    jobId: string,
  ) => Effect.Effect<QffectPostgresReplayTerminalJobResult, unknown, Pg.PgClient>
  readonly deleteTerminalJob: (
    jobId: string,
  ) => Effect.Effect<QffectPostgresDeleteTerminalJobResult, unknown, Pg.PgClient>
}

const postgresAdminEffects: PostgresAdminEffects = {
  inspectSchemaStatus: () => QffectStoragePostgres.inspectSchemaStatus(),
  replayTerminalJob: (jobId) => QffectStoragePostgres.replayTerminalJob({ jobId }),
  deleteTerminalJob: (jobId) => QffectStoragePostgres.deleteTerminalJob({ jobId }),
}

const makePostgresControlSnapshotEffect =
  (adminEffects: PostgresAdminEffects): PostgresControlSnapshotEffect =>
  (prune?: PruneStorageResult) =>
    Effect.gen(function* () {
      const schema = yield* adminEffects.inspectSchemaStatus()
      return yield* readPostgresStorageSnapshotEffect(schema, prune)
    })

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
  replay: true,
  deleteTerminal: true,
  prune: true,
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

const serverReadOnly = (): boolean => isDashboardReadOnly(sourceMode())

const sourceMode = (): 'demo' | 'postgres' => dashboardSourceMode()

const iso = (value: DateTime.Utc): string => DateTime.toDateUtc(value).toISOString()

const nowIso = (): string => new Date().toISOString()

const errorMessage = (error: unknown): string => (error instanceof Error ? error.message : 'PostgreSQL control failed')

const previewJson = (value: unknown): string => {
  const encoded = JSON.stringify(value)
  if (encoded === undefined) {
    return String(value)
  }
  return encoded.length > 220 ? `${encoded.slice(0, 217)}...` : encoded
}

const throughputFromPostgres = (throughput: QffectPostgresThroughput): DashboardThroughput => ({
  windowSeconds: throughput.windowSeconds,
  completed: throughput.completed,
  failed: throughput.failed,
})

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

const retryPolicyFromJob = (job: QffectPostgresInspectedJob): DashboardJobSummary['retryPolicy'] => {
  const backoff = job.retryPolicy?.backoff
  if (backoff?.strategy === 'exponential') {
    return {
      maxAttempts: job.retryPolicy?.attempts ?? job.maxAttempts,
      delayMs: backoff.baseDelayMillis,
      backoff: 'exponential',
    }
  }
  return {
    maxAttempts: job.retryPolicy?.attempts ?? job.maxAttempts,
    delayMs: backoff?.delayMillis ?? 0,
    backoff: 'fixed',
  }
}

const jobFromPostgresRecord = (job: QffectPostgresInspectedJob): DashboardJobSummary => {
  const completedAt = job.completedAt === undefined ? undefined : iso(job.completedAt)
  const failedAt = job.failedAt === undefined ? undefined : iso(job.failedAt)
  const lastHeartbeatAt = job.lastHeartbeatAt === undefined ? undefined : iso(job.lastHeartbeatAt)
  const leaseExpiresAt = job.leaseExpiresAt === undefined ? undefined : iso(job.leaseExpiresAt)
  const settledAt = completedAt ?? failedAt
  const progressPercent = job.progress?.percent

  return {
    jobId: job.jobId,
    queueName: job.queueName,
    jobName: job.jobName,
    state: job.state,
    priority: job.priority,
    attempt: job.attempt,
    maxAttempts: job.retryPolicy?.attempts ?? job.maxAttempts,
    enqueuedAt: iso(job.enqueuedAt),
    runAt: iso(job.runAt),
    ...(job.idempotencyKey !== undefined ? { idempotencyKey: job.idempotencyKey } : undefined),
    ...(job.workerId !== undefined ? { workerId: job.workerId } : undefined),
    ...(leaseExpiresAt !== undefined ? { leaseExpiresAt } : undefined),
    ...(lastHeartbeatAt !== undefined ? { lastHeartbeatAt } : undefined),
    ...(progressPercent !== undefined ? { progressPercent } : undefined),
    ...(job.failure !== undefined ? { failureKind: job.failure.kind, failureMessage: job.failure.message } : undefined),
    payloadPreview: previewJson(job.input),
    retryPolicy: retryPolicyFromJob(job),
    attempts: [
      {
        attempt: job.attempt,
        state: job.state,
        ...(job.state !== 'queued' ? { startedAt: lastHeartbeatAt ?? iso(job.runAt) } : undefined),
        ...(settledAt !== undefined ? { settledAt } : undefined),
        ...(job.workerId !== undefined ? { workerId: job.workerId } : undefined),
        ...(job.failure !== undefined
          ? { failureKind: job.failure.kind, failureMessage: job.failure.message }
          : undefined),
      },
    ],
  }
}

const makeFailureGroupsFromJobs = (
  jobs: readonly DashboardJobSummary[],
): readonly DashboardSnapshot['failureGroups'][number][] => {
  const groups = new Map<string, DashboardSnapshot['failureGroups'][number]>()
  for (const job of jobs) {
    if (job.state !== 'failed' || job.failureKind === undefined || job.failureMessage === undefined) {
      continue
    }
    const key = `${job.queueName}\0${job.jobName}\0${job.failureKind}\0${job.failureMessage}`
    const existing = groups.get(key)
    const seenAt = job.attempts[0]?.settledAt ?? job.enqueuedAt
    if (existing === undefined) {
      groups.set(key, {
        id: key,
        queueName: job.queueName,
        jobName: job.jobName,
        kind: job.failureKind,
        message: job.failureMessage,
        count: 1,
        firstSeenAt: seenAt,
        lastSeenAt: seenAt,
        latestJobIds: [job.jobId],
      })
      continue
    }
    groups.set(key, {
      ...existing,
      count: existing.count + 1,
      firstSeenAt: seenAt < existing.firstSeenAt ? seenAt : existing.firstSeenAt,
      lastSeenAt: seenAt > existing.lastSeenAt ? seenAt : existing.lastSeenAt,
      latestJobIds: [job.jobId, ...existing.latestJobIds].slice(0, 5),
    })
  }
  return [...groups.values()].toSorted(
    (left, right) => right.count - left.count || left.jobName.localeCompare(right.jobName),
  )
}

export const snapshotFromQueueSnapshot = (
  snapshot: QueueSnapshot,
  options: {
    readonly mode: 'postgres'
    readonly readOnly: boolean
    readonly prune?: PruneStorageResult
    readonly jobs: readonly QffectPostgresInspectedJob[]
    readonly jobsTruncated?: boolean
    readonly schema: QffectPostgresSchemaStatus
    readonly throughput?: DashboardThroughput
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
  const jobs =
    options.jobs.length === 0
      ? snapshot.groups.flatMap((group) => group.runningJobs.map((job) => jobFromRunning(job, inspectedAt)))
      : options.jobs.map(jobFromPostgresRecord)
  const ops: DashboardOpsStatus = {
    mode: options.mode,
    readOnly: options.readOnly,
    schemaStatus: options.schema.schemaStatus,
    migrationVersion: options.schema.migrationVersion,
    latestKnownMigrationVersion: options.schema.latestKnownMigrationVersion,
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
      'Pause and resume use the Qffect queue-control runtime path; running jobs continue to settle.',
      'Retained job rows, replay, terminal deletion, and schema status are read through qffect/postgres admin effects.',
      ...(options.jobsTruncated === true
        ? [
            'Retained job, failure, and worker lists show the newest 5,000 retained rows; aggregate queue totals stay complete.',
          ]
        : []),
      ...(options.schema.message === undefined ? [] : [options.schema.message]),
    ],
  }
  return {
    inspectedAt,
    totals: countsFromQueueSnapshot(snapshot.totals),
    pausedQueues: snapshot.pausedQueues,
    queueGroups,
    jobs,
    failureGroups: makeFailureGroupsFromJobs(jobs),
    workers: makeWorkersFromJobs(jobs),
    throughput: options.throughput ?? emptyDashboardThroughput(),
    ops,
  }
}

export const makePostgresWarningSnapshot = (
  schema: QffectPostgresSchemaStatus,
  inspectedAt: DateTime.Utc,
  readOnly: boolean,
): DashboardSnapshot => ({
  inspectedAt: iso(inspectedAt),
  totals: emptyDashboardCounts(),
  pausedQueues: [],
  queueGroups: [],
  jobs: [],
  failureGroups: [],
  workers: [],
  throughput: emptyDashboardThroughput(),
  ops: {
    mode: 'postgres',
    readOnly,
    schemaStatus: schema.schemaStatus,
    migrationVersion: schema.migrationVersion,
    latestKnownMigrationVersion: schema.latestKnownMigrationVersion,
    capabilities: disabledCapabilities,
    notes: [
      'PostgreSQL schema status is degraded; queue data and mutating controls are disabled until the schema is fixed.',
      ...(schema.message === undefined ? [] : [schema.message]),
    ],
  },
})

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

type PostgresRuntimeServices = QffectStorage | Pg.PgClient

const pgLayer = (url: string): Layer.Layer<Pg.PgClient, unknown> => Pg.layer({ url: Redacted.make(url) })

const postgresStorageLayer = (url: string): Layer.Layer<PostgresRuntimeServices, unknown> => {
  const pg = pgLayer(url)
  return Layer.mergeAll(pg, QffectStoragePostgres.layer({ runMigrations: false }).pipe(Layer.provide(pg)))
}

const makePostgresRuntime = (url: string) => ManagedRuntime.make(postgresStorageLayer(url))

type PostgresRuntime = ReturnType<typeof makePostgresRuntime>

let postgresRuntimeMemo: { readonly url: string; readonly runtime: PostgresRuntime } | undefined

const currentPostgresRuntime = async (): Promise<PostgresRuntime> => {
  // `databaseUrl()` validates QFFECT_DASHBOARD_POSTGRES_URL and throws a
  // ConfigError when it is missing or malformed, so postgres mode fails fast
  // with a clear message before the runtime is built.
  const url = Redacted.value(databaseUrl())
  const existing = postgresRuntimeMemo
  if (existing?.url === url) {
    return existing.runtime
  }

  const runtime = makePostgresRuntime(url)
  postgresRuntimeMemo = { url, runtime }
  await existing?.runtime.dispose()
  return runtime
}

const runWithPostgresRuntime = <A, E>(
  runtime: PostgresRuntime,
  effect: Effect.Effect<A, E, PostgresRuntimeServices>,
): Promise<A> => runtime.runPromise(effect)

const runWithPostgresStorage = async <A, E>(effect: Effect.Effect<A, E, PostgresRuntimeServices>): Promise<A> =>
  runWithPostgresRuntime(await currentPostgresRuntime(), effect)

const readPostgresStorageSnapshotEffect = (
  schema: QffectPostgresSchemaStatus,
  prune?: PruneStorageResult,
): Effect.Effect<DashboardSnapshot, unknown, QffectStorage | Pg.PgClient> =>
  Effect.gen(function* () {
    const storage = yield* QffectStorage
    const now = yield* DateTime.now
    const jobPreviewLimit = 5_000
    const [snapshot, jobs, throughput] = yield* Effect.all([
      storage.inspectQueues({ now }),
      QffectStoragePostgres.inspectJobs({ limit: jobPreviewLimit + 1 }),
      QffectStoragePostgres.inspectThroughput({ now }),
    ])
    const jobsTruncated = jobs.length > jobPreviewLimit
    return snapshotFromQueueSnapshot(snapshot, {
      mode: 'postgres',
      readOnly: serverReadOnly(),
      prune,
      jobs: jobs.slice(0, jobPreviewLimit),
      jobsTruncated,
      schema,
      throughput: throughputFromPostgres(throughput),
    })
  })

const readPostgresSnapshot = async (prune?: PruneStorageResult): Promise<DashboardSnapshot> => {
  const runtime = await currentPostgresRuntime()
  const schema = await runWithPostgresRuntime(runtime, QffectStoragePostgres.inspectSchemaStatus())
  if (schema.schemaStatus !== 'ok') {
    return runWithPostgresRuntime(
      runtime,
      Effect.gen(function* () {
        const now = yield* DateTime.now
        return makePostgresWarningSnapshot(schema, now, serverReadOnly())
      }),
    )
  }
  return runWithPostgresRuntime(runtime, readPostgresStorageSnapshotEffect(schema, prune))
}

const queueNamesFromSnapshot = (snapshot: QueueSnapshot): readonly string[] =>
  [...new Set([...snapshot.groups.map((group) => group.queueName), ...snapshot.pausedQueues])].toSorted()

const queueDefinitionsFromSnapshot = (
  snapshot: QueueSnapshot,
  selectedQueue?: QueueDefinition,
): readonly QueueDefinition[] =>
  queueNamesFromSnapshot(snapshot).map((name) =>
    selectedQueue?.name === name ? selectedQueue : defineQueue({ name, concurrency: 1 }),
  )

const qffectLayerForQueues = (
  storage: QffectStorage['Service'],
  queues: readonly QueueDefinition[],
): Layer.Layer<Qffect, unknown> =>
  Qffect.layer({
    jobs: [],
    queues,
  }).pipe(Layer.provide(Layer.succeed(QffectStorage, storage)))

const withPostgresControlSnapshot = Effect.fn('QffectDashboard.withPostgresControlSnapshot')(function* (
  readControlSnapshot: PostgresControlSnapshotEffect,
  result: { readonly ok: boolean; readonly message: string },
  prune?: PruneStorageResult,
): Effect.fn.Return<DashboardControlResult, unknown, QffectStorage | Pg.PgClient> {
  return {
    ...result,
    snapshot: yield* readControlSnapshot(prune),
  }
})

export const makePostgresSourceForTest = (
  runStorage: PostgresRunStorage,
  readSnapshot: (prune?: PruneStorageResult) => Promise<DashboardSnapshot>,
  adminEffects: PostgresAdminEffects = postgresAdminEffects,
  readControlSnapshot: PostgresControlSnapshotEffect = makePostgresControlSnapshotEffect(adminEffects),
): DashboardSource => ({
  readSnapshot: () => readSnapshot(),
  pauseQueue: async (queueName) => {
    const readOnly = await guardReadOnly(readSnapshot)
    if (readOnly !== undefined) {
      return readOnly
    }
    return runStorage(
      Effect.gen(function* () {
        const storage = yield* QffectStorage
        const now = yield* DateTime.now
        const snapshot = yield* storage.inspectQueues({ now })
        const queueNames = queueNamesFromSnapshot(snapshot)
        if (!queueNames.includes(queueName)) {
          return yield* withPostgresControlSnapshot(readControlSnapshot, {
            ok: false,
            message: `Queue "${queueName}" is not known to this PostgreSQL source.`,
          })
        }
        const queue = defineQueue({ name: queueName, concurrency: 1 })
        const result = yield* Effect.gen(function* () {
          const qffect = yield* Qffect
          yield* qffect.pauseQueue(queue)
          return { ok: true, message: `Paused ${queueName}. Running jobs continue to settle.` }
        }).pipe(
          Effect.provide(qffectLayerForQueues(storage, queueDefinitionsFromSnapshot(snapshot, queue))),
          Effect.catch((error) => Effect.succeed({ ok: false, message: errorMessage(error) })),
        )
        return yield* withPostgresControlSnapshot(readControlSnapshot, result)
      }),
    )
  },
  resumeQueue: async (queueName) => {
    const readOnly = await guardReadOnly(readSnapshot)
    if (readOnly !== undefined) {
      return readOnly
    }
    return runStorage(
      Effect.gen(function* () {
        const storage = yield* QffectStorage
        const now = yield* DateTime.now
        const snapshot = yield* storage.inspectQueues({ now })
        const queueNames = queueNamesFromSnapshot(snapshot)
        if (!queueNames.includes(queueName)) {
          return yield* withPostgresControlSnapshot(readControlSnapshot, {
            ok: false,
            message: `Queue "${queueName}" is not known to this PostgreSQL source.`,
          })
        }
        const queue = defineQueue({ name: queueName, concurrency: 1 })
        const result = yield* Effect.gen(function* () {
          const qffect = yield* Qffect
          yield* qffect.resumeQueue(queue)
          return { ok: true, message: `Resumed ${queueName}. New due claims are eligible again.` }
        }).pipe(
          Effect.provide(qffectLayerForQueues(storage, queueDefinitionsFromSnapshot(snapshot, queue))),
          Effect.catch((error) => Effect.succeed({ ok: false, message: errorMessage(error) })),
        )
        return yield* withPostgresControlSnapshot(readControlSnapshot, result)
      }),
    )
  },
  replayJob: async (jobId) => {
    const readOnly = await guardReadOnly(readSnapshot)
    if (readOnly !== undefined) {
      return readOnly
    }
    return runStorage(
      Effect.gen(function* () {
        const replay = yield* adminEffects.replayTerminalJob(jobId)
        const result =
          replay.outcome === 'replayed'
            ? { ok: true, message: `Replayed ${jobId} as ${replay.jobId}.` }
            : replay.outcome === 'missing-retry-policy'
              ? { ok: false, message: `Cannot replay ${jobId}: retained row has no retry-policy snapshot.` }
              : replay.outcome === 'not-terminal'
                ? { ok: false, message: `${jobId} is not terminal and cannot be replayed.` }
                : { ok: false, message: `${jobId} was not found.` }
        return yield* withPostgresControlSnapshot(readControlSnapshot, result)
      }),
    )
  },
  deleteTerminalJob: async (jobId) => {
    const readOnly = await guardReadOnly(readSnapshot)
    if (readOnly !== undefined) {
      return readOnly
    }
    return runStorage(
      Effect.gen(function* () {
        const deleted = yield* adminEffects.deleteTerminalJob(jobId)
        const result =
          deleted.outcome === 'deleted'
            ? { ok: true, message: `Deleted terminal ${deleted.state} job ${jobId}.` }
            : deleted.outcome === 'not-terminal'
              ? { ok: false, message: `${jobId} is not terminal and cannot be deleted.` }
              : { ok: false, message: `${jobId} was not found.` }
        return yield* withPostgresControlSnapshot(readControlSnapshot, result)
      }),
    )
  },
  pruneTerminalRecords: async () => {
    const readOnly = await guardReadOnly(readSnapshot)
    if (readOnly !== undefined) {
      return readOnly
    }
    return runStorage(
      Effect.gen(function* () {
        const storage = yield* QffectStorage
        const now = yield* DateTime.now
        const snapshot = yield* storage.inspectQueues({ now })
        const pruned = yield* Effect.gen(function* () {
          const qffect = yield* Qffect
          return yield* qffect.pruneTerminalRecords
        }).pipe(Effect.provide(qffectLayerForQueues(storage, queueDefinitionsFromSnapshot(snapshot))))
        return yield* withPostgresControlSnapshot(
          readControlSnapshot,
          {
            ok: true,
            message: `Pruned ${pruned.deletedCompleted} completed and ${pruned.deletedFailed} failed records.`,
          },
          pruned,
        )
      }),
    )
  },
  enqueueBurst: () => unsupported('Demo burst enqueue is not available in PostgreSQL mode.', readSnapshot),
  injectFailures: () => unsupported('Failure injection is not available in PostgreSQL mode.', readSnapshot),
  startLongRunningJob: () => unsupported('Long-running demo jobs are not available in PostgreSQL mode.', readSnapshot),
  setWorkerRunning: () =>
    unsupported('Worker start/stop is not controlled by the dashboard in PostgreSQL mode.', readSnapshot),
  reset: () => unsupported('Reset is not available in PostgreSQL mode.', readSnapshot),
})

const postgresSource: DashboardSource = makePostgresSourceForTest(runWithPostgresStorage, readPostgresSnapshot)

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
