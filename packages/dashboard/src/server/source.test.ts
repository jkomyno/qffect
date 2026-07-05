import { afterEach, describe, expect, it, vi } from 'vitest'
import { DateTime, Effect, Layer } from 'effect'
import { QffectIdGenerator, QffectStorage, emptyQueueSnapshotCounts, makeQueueSnapshot } from 'qffect'
import type { QffectPostgresInspectedJob } from 'qffect/postgres'
import type * as Pg from '@effect/sql-pg/PgClient'
import {
  dashboardSource,
  makePostgresSourceForTest,
  makePostgresWarningSnapshot,
  snapshotFromQueueSnapshot,
} from './source'
import type { DashboardSnapshot } from '../domain'

afterEach(() => {
  vi.unstubAllEnvs()
})

describe('dashboard source policy', () => {
  it('enforces read-only mode at the server source boundary', async () => {
    vi.stubEnv('QFFECT_DASHBOARD_READONLY', 'true')
    vi.stubEnv('QFFECT_DASHBOARD_SOURCE', 'demo')

    const before = await dashboardSource().readSnapshot()
    const result = await dashboardSource().pauseQueue('ingest')
    const after = result.snapshot

    expect(result.ok).toBe(false)
    expect(result.message).toContain('read-only')
    expect(before.pausedQueues).toEqual(after.pausedQueues)
    expect(after.ops.readOnly).toBe(true)
    expect(after.ops.capabilities.pauseResume).toBe(false)
  })

  it('maps PostgreSQL snapshots without reporting worker liveness for queued-only records', () => {
    const fixed = DateTime.makeUnsafe('2026-06-15T00:00:00.000Z')
    const queueSnapshot = makeQueueSnapshot(fixed, [
      {
        queueName: 'email',
        jobName: 'send',
        counts: { ...emptyQueueSnapshotCounts(), total: 1, queued: 1, backlog: 1, due: 1 },
        runningJobs: [],
      },
    ])
    const job = {
      jobId: 'queued-job',
      jobName: 'send',
      queueName: 'email',
      input: { to: 'ada@example.com' },
      state: 'queued',
      attempt: 1,
      maxAttempts: 1,
      retryPolicy: { attempts: 1 },
      priority: 0,
      enqueuedAt: fixed,
      runAt: fixed,
    } satisfies QffectPostgresInspectedJob

    const snapshot = snapshotFromQueueSnapshot(queueSnapshot, {
      mode: 'postgres',
      readOnly: false,
      jobs: [job],
      schema: {
        schemaStatus: 'ok',
        migrationVersion: 8,
        latestKnownMigrationVersion: 8,
      },
    })

    expect(snapshot.ops.workerRunning).toBeUndefined()
    expect(snapshot.jobs).toHaveLength(1)
    expect(snapshot.jobs[0]?.payloadPreview).toBe('{"to":"ada@example.com"}')
  })

  it('carries throughput through the postgres mapping, defaulting to zeros', () => {
    const fixed = DateTime.makeUnsafe('2026-06-15T00:00:00.000Z')
    const queueSnapshot = makeQueueSnapshot(fixed, [])
    const schema = { schemaStatus: 'ok' as const, migrationVersion: 8, latestKnownMigrationVersion: 8 }

    const withThroughput = snapshotFromQueueSnapshot(queueSnapshot, {
      mode: 'postgres',
      readOnly: false,
      jobs: [],
      schema,
      throughput: { windowSeconds: 60, completed: 42, failed: 3 },
    })
    expect(withThroughput.throughput).toEqual({ windowSeconds: 60, completed: 42, failed: 3 })

    const withoutThroughput = snapshotFromQueueSnapshot(queueSnapshot, {
      mode: 'postgres',
      readOnly: false,
      jobs: [],
      schema,
    })
    expect(withoutThroughput.throughput).toEqual({ windowSeconds: 60, completed: 0, failed: 0 })
  })

  it('discloses when retained job-derived lists are truncated', () => {
    const fixed = DateTime.makeUnsafe('2026-06-15T00:00:00.000Z')
    const queueSnapshot = makeQueueSnapshot(fixed, [])
    const snapshot = snapshotFromQueueSnapshot(queueSnapshot, {
      mode: 'postgres',
      readOnly: true,
      jobs: [],
      jobsTruncated: true,
      schema: { schemaStatus: 'ok', migrationVersion: 8, latestKnownMigrationVersion: 8 },
    })

    expect(snapshot.ops.notes).toContain(
      'Retained job, failure, and worker lists show the newest 5,000 retained rows; aggregate queue totals stay complete.',
    )
  })

  it('maps degraded PostgreSQL schema status to a warning snapshot with controls disabled', () => {
    const fixed = DateTime.makeUnsafe('2026-06-15T00:00:00.000Z')
    const snapshot = makePostgresWarningSnapshot(
      {
        schemaStatus: 'warning',
        migrationVersion: 7,
        latestKnownMigrationVersion: 8,
        message: 'PostgreSQL schema is behind this qffect release.',
      },
      fixed,
      false,
    )

    expect(snapshot.ops.schemaStatus).toBe('warning')
    expect(snapshot.ops.migrationVersion).toBe(7)
    expect(snapshot.ops.latestKnownMigrationVersion).toBe(8)
    expect(snapshot.ops.workerRunning).toBeUndefined()
    expect(snapshot.ops.capabilities.pauseResume).toBe(false)
    expect(snapshot.ops.notes).toContain('PostgreSQL schema is behind this qffect release.')
  })

  it('returns read-only Postgres control results without invoking the runner', async () => {
    vi.stubEnv('QFFECT_DASHBOARD_READONLY', 'true')
    const snapshot = readOnlyFixture()
    const runnerCalls = vi.fn<() => void>()
    const runner = <A, E>(effect: Effect.Effect<A, E, QffectStorage | Pg.PgClient>): Promise<A> => {
      runnerCalls()
      return runWithFixtureEffects(snapshot)(effect)
    }
    const source = makePostgresSourceForTest(
      runner,
      async () => snapshot,
      fixtureAdminEffects,
      () => Effect.succeed(snapshot),
    )

    const result = await source.replayJob('terminal-job')

    expect(result.ok).toBe(false)
    expect(result.message).toContain('read-only')
    expect(result.snapshot.ops.readOnly).toBe(true)
    expect(runnerCalls).not.toHaveBeenCalled()
  })

  it('keeps Postgres controls read-only regardless of env opt-out attempts', async () => {
    vi.stubEnv('QFFECT_DASHBOARD_SOURCE', 'postgres')
    vi.stubEnv('QFFECT_DASHBOARD_READONLY', 'false')
    vi.stubEnv('VITE_QFFECT_DASHBOARD_READONLY', 'false')
    const snapshot = readOnlyFixture()
    const runnerCalls = vi.fn<() => void>()
    const runner = <A, E>(effect: Effect.Effect<A, E, QffectStorage | Pg.PgClient>): Promise<A> => {
      runnerCalls()
      return runWithFixtureEffects(snapshot)(effect)
    }
    const source = makePostgresSourceForTest(
      runner,
      async () => snapshot,
      fixtureAdminEffects,
      () => Effect.succeed(snapshot),
    )

    const result = await source.pauseQueue('email')

    expect(result.ok).toBe(false)
    expect(result.message).toContain('read-only')
    expect(runnerCalls).not.toHaveBeenCalled()
  })

  it('wires Postgres pause, resume, replay, delete, and prune controls through the dashboard source boundary', async () => {
    // Leave env in demo mode to open the server-side guard; postgres mode can
    // never write, and this test exercises postgres control plumbing directly.
    const snapshot = postgresFixture()
    const controlWrites: string[] = []
    const source = makePostgresSourceForTest(
      runWithFixtureEffects(snapshot, controlWrites),
      async () => snapshot,
      fixtureAdminEffects,
      () => Effect.succeed(snapshot),
    )

    const paused = await source.pauseQueue('email')
    const resumed = await source.resumeQueue('email')
    const replay = await source.replayJob('terminal-job')
    const deleted = await source.deleteTerminalJob('terminal-job')
    const pruned = await source.pruneTerminalRecords()

    expect(paused.ok).toBe(true)
    expect(paused.message).toContain('Paused email')
    expect(paused.snapshot).toBe(snapshot)
    expect(resumed.ok).toBe(true)
    expect(resumed.message).toContain('Resumed email')
    expect(resumed.snapshot).toBe(snapshot)
    expect(replay.ok).toBe(true)
    expect(replay.message).toContain('replayed-job')
    expect(replay.snapshot).toBe(snapshot)
    expect(deleted.ok).toBe(true)
    expect(deleted.message).toContain('Deleted terminal failed job terminal-job')
    expect(deleted.snapshot).toBe(snapshot)
    expect(pruned.ok).toBe(true)
    expect(pruned.message).toContain('Pruned 2 completed and 3 failed records')
    expect(pruned.snapshot).toBe(snapshot)
    expect(controlWrites).toEqual(['pause:email', 'resume:email'])
  })

  it('rejects unknown Postgres queue pause and resume controls without throwing', async () => {
    const snapshot = postgresFixture()
    const controlWrites: string[] = []
    const source = makePostgresSourceForTest(
      runWithFixtureEffects(snapshot, controlWrites),
      async () => snapshot,
      fixtureAdminEffects,
      () => Effect.succeed(snapshot),
    )

    const paused = await source.pauseQueue('missing')
    const resumed = await source.resumeQueue('missing')

    expect(paused.ok).toBe(false)
    expect(paused.message).toContain('is not known')
    expect(paused.snapshot).toBe(snapshot)
    expect(resumed.ok).toBe(false)
    expect(resumed.message).toContain('is not known')
    expect(resumed.snapshot).toBe(snapshot)
    expect(controlWrites).toEqual([])
  })
})

const postgresFixture = (): DashboardSnapshot => ({
  ...makePostgresWarningSnapshot(
    {
      schemaStatus: 'ok',
      migrationVersion: 8,
      latestKnownMigrationVersion: 8,
    },
    DateTime.makeUnsafe('2026-06-15T00:00:00.000Z'),
    false,
  ),
  pausedQueues: ['email'],
})

const pausedQueueEntries = (snapshot: DashboardSnapshot) =>
  snapshot.pausedQueues.map((queueName) => ({
    queueName,
    pausedAt: DateTime.makeUnsafe(snapshot.inspectedAt),
  }))

const readOnlyFixture = (): DashboardSnapshot => ({
  ...postgresFixture(),
  ops: {
    ...postgresFixture().ops,
    readOnly: true,
  },
})

const fixtureAdminEffects = {
  inspectSchemaStatus: () =>
    Effect.succeed({
      schemaStatus: 'ok' as const,
      migrationVersion: 8,
      latestKnownMigrationVersion: 8,
    }),
  replayTerminalJob: (jobId: string) =>
    Effect.succeed({
      outcome: 'replayed' as const,
      sourceJobId: jobId,
      jobId: 'replayed-job',
    }),
  deleteTerminalJob: (jobId: string) =>
    Effect.succeed({
      outcome: 'deleted' as const,
      jobId,
      state: 'failed' as const,
    }),
}

const runWithFixtureEffects =
  (snapshot: DashboardSnapshot, controlWrites: string[] = []) =>
  <A, E>(effect: Effect.Effect<A, E, QffectStorage | Pg.PgClient>): Promise<A> => {
    const storage = QffectStorage.of({
      enqueueBatch: () => Effect.succeed([{ jobId: 'fixture', outcome: 'enqueued' }]),
      claimBatch: () => Effect.succeed([]),
      heartbeat: () => Effect.succeed('stale'),
      updateProgress: () => Effect.succeed('stale'),
      complete: () => Effect.succeed('stale'),
      retry: () => Effect.succeed('stale'),
      fail: () => Effect.succeed('stale'),
      release: () => Effect.succeed('stale'),
      pruneTerminalRecords: () => Effect.succeed({ deletedCompleted: 2, deletedFailed: 3 }),
      inspectQueues: () =>
        Effect.succeed(makeQueueSnapshot(DateTime.makeUnsafe(snapshot.inspectedAt), [], pausedQueueEntries(snapshot))),
      setQueuePaused: (request) =>
        Effect.sync(() => {
          controlWrites.push(`${request.paused ? 'pause' : 'resume'}:${request.queueName}`)
        }),
    })

    const provided = effect.pipe(
      Effect.provide(Layer.succeed(QffectStorage, storage)),
      Effect.provideService(QffectIdGenerator, () => Effect.succeed('replayed-job')),
    ) as Effect.Effect<A, E>

    return Effect.runPromise(provided)
  }
