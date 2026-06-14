import { afterEach, describe, expect, it, vi } from 'vitest'
import { DateTime } from 'effect'
import { emptyQueueSnapshotCounts, makeQueueSnapshot } from 'qffect'
import type { QffectPostgresInspectedJob } from 'qffect/postgres'
import { dashboardSource, makePostgresWarningSnapshot, snapshotFromQueueSnapshot } from './source'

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

  it('maps PostgreSQL snapshots without marking workers running for queued-only records', () => {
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

    expect(snapshot.ops.workerRunning).toBe(false)
    expect(snapshot.jobs).toHaveLength(1)
    expect(snapshot.jobs[0]?.payloadPreview).toBe('{"to":"ada@example.com"}')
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
    expect(snapshot.ops.capabilities.pauseResume).toBe(false)
    expect(snapshot.ops.notes).toContain('PostgreSQL schema is behind this qffect release.')
  })
})
