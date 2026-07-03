import { describe, expect, it, vi } from 'vitest'
import { createDashboardSnapshotStore } from './dashboard-store'
import { emptyDashboardCounts, emptyDashboardThroughput, type DashboardSnapshot } from '../domain'

const snapshotAt = (inspectedAt: string): DashboardSnapshot => ({
  inspectedAt,
  totals: emptyDashboardCounts(),
  pausedQueues: [],
  queueGroups: [],
  jobs: [],
  failureGroups: [],
  workers: [],
  throughput: emptyDashboardThroughput(),
  ops: {
    mode: 'demo',
    readOnly: false,
    schemaStatus: 'ok',
    migrationVersion: 0,
    latestKnownMigrationVersion: 0,
    workerRunning: false,
    capabilities: {
      pauseResume: false,
      replay: false,
      deleteTerminal: false,
      prune: false,
      enqueueBurst: false,
      injectFailures: false,
      longRunningJob: false,
      workerToggle: false,
      reset: false,
    },
    notes: [],
  },
})

describe('DashboardSnapshotStore', () => {
  it('applies a first snapshot and exposes it', () => {
    const store = createDashboardSnapshotStore()
    const first = snapshotAt('2026-06-15T00:00:00.000Z')

    expect(store.apply(first)).toBe(true)
    expect(store.get()).toBe(first)
  })

  it('rejects an older snapshot and keeps the current snapshot', () => {
    const store = createDashboardSnapshotStore()
    const current = snapshotAt('2026-06-15T00:00:00.000Z')
    const older = snapshotAt('2026-06-14T23:59:59.999Z')

    expect(store.apply(current)).toBe(true)
    expect(store.apply(older)).toBe(false)
    expect(store.get()).toBe(current)
  })

  it('rejects a snapshot with the same inspectedAt value', () => {
    const store = createDashboardSnapshotStore()
    const current = snapshotAt('2026-06-15T00:00:00.000Z')
    const equal = snapshotAt('2026-06-15T00:00:00.000Z')

    expect(store.apply(current)).toBe(true)
    expect(store.apply(equal)).toBe(false)
    expect(store.get()).toBe(current)
  })

  it('accepts a strictly newer snapshot', () => {
    const store = createDashboardSnapshotStore()
    const current = snapshotAt('2026-06-15T00:00:00.000Z')
    const newer = snapshotAt('2026-06-15T00:00:00.001Z')

    expect(store.apply(current)).toBe(true)
    expect(store.apply(newer)).toBe(true)
    expect(store.get()).toBe(newer)
  })

  it('notifies subscribers only when a snapshot is accepted', () => {
    const store = createDashboardSnapshotStore()
    const current = snapshotAt('2026-06-15T00:00:00.000Z')
    const older = snapshotAt('2026-06-14T23:59:59.999Z')
    const newer = snapshotAt('2026-06-15T00:00:00.001Z')
    const listener = vi.fn<() => void>()

    const unsubscribe = store.subscribe(listener)

    expect(store.apply(current)).toBe(true)
    expect(listener).toHaveBeenCalledTimes(1)

    expect(store.apply(older)).toBe(false)
    expect(listener).toHaveBeenCalledTimes(1)

    unsubscribe()
    expect(store.apply(newer)).toBe(true)
    expect(listener).toHaveBeenCalledTimes(1)
  })
})
