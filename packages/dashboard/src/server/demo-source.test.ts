import { assertDefined } from '@effect/vitest/utils'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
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

describe('dashboard demo source', () => {
  beforeEach(() => {
    resetDemoSource()
  })

  afterEach(() => {
    vi.useRealTimers()
  })

  it('builds a large deterministic queue snapshot', () => {
    const snapshot = readDemoSnapshot()

    expect(snapshot.jobs).toHaveLength(2_400)
    expect(snapshot.totals.total).toBe(2_400)
    expect(snapshot.totals.failed).toBeGreaterThan(0)
    expect(snapshot.totals.running).toBeGreaterThan(0)
    expect(snapshot.failureGroups.length).toBeGreaterThan(0)
    expect(snapshot.pausedQueues).toContain('embed')
  })

  it('updates pause and resume state without removing running jobs', () => {
    const before = readDemoSnapshot()
    const beforeRunning = before.totals.running

    const paused = setDemoQueuePaused('ingest', true).snapshot
    const pausedGroup = paused.queueGroups.find((group) => group.queueName === 'ingest')
    assertDefined(pausedGroup)
    expect(paused.pausedQueues).toContain('ingest')
    expect(pausedGroup.paused).toBe(true)
    expect(paused.totals.running).toBe(beforeRunning)

    const resumed = setDemoQueuePaused('ingest', false).snapshot
    const resumedGroup = resumed.queueGroups.find((group) => group.queueName === 'ingest')
    assertDefined(resumedGroup)
    expect(resumed.pausedQueues).not.toContain('ingest')
    expect(resumedGroup.paused).toBe(false)
  })

  it('replays terminal jobs as new queued records and deletes terminal records', () => {
    const before = readDemoSnapshot()
    const failed = before.jobs.find((job) => job.state === 'failed')
    assertDefined(failed)

    const replayed = replayDemoJob(failed.jobId).snapshot
    const replayJob = replayed.jobs.find((job) => job.idempotencyKey?.startsWith(`replay:${failed.jobId}:`))
    assertDefined(replayJob)
    expect(replayed.totals.total).toBe(before.totals.total + 1)
    expect(replayJob.state).toBe('queued')
    expect(replayJob.attempt).toBe(1)

    const deleted = deleteDemoTerminalJob(failed.jobId).snapshot
    expect(deleted.jobs.some((job) => job.jobId === failed.jobId)).toBe(false)
  })

  it('prunes terminal records and records deleted counts', () => {
    const before = readDemoSnapshot()
    const pruned = pruneDemoTerminalRecords(75).snapshot

    assertDefined(pruned.ops.lastPrune)
    expect(pruned.totals.total).toBe(before.totals.total - 75)
    expect(pruned.ops.lastPrune.completed + pruned.ops.lastPrune.failed).toBe(75)
  })

  it('supports worker toggles, bursts, and injected failures', () => {
    const stopped = setDemoWorkerRunning(false).snapshot
    expect(stopped.ops.workerRunning).toBe(false)
    expect(stopped.totals.running).toBe(0)

    const started = setDemoWorkerRunning(true).snapshot
    expect(started.ops.workerRunning).toBe(true)
    expect(started.totals.running).toBeGreaterThan(0)

    const burst = enqueueDemoBurst(40, 'mail').snapshot
    expect(burst.totals.total).toBe(started.totals.total + 40)
    expect(burst.jobs.filter((job) => job.queueName === 'mail' && job.state === 'queued').length).toBeGreaterThan(0)

    const failed = injectDemoFailures(12).snapshot
    expect(failed.totals.failed).toBeGreaterThan(burst.totals.failed)
  })

  it('simulates live processing across polls and reports throughput', () => {
    vi.useFakeTimers({ now: new Date('2026-06-15T12:00:00.000Z') })
    resetDemoSource()

    const initial = readDemoSnapshot()
    expect(initial.throughput.windowSeconds).toBe(60)
    expect(initial.throughput.completed).toBe(0)
    expect(initial.throughput.failed).toBe(0)

    let live = initial
    for (let poll = 0; poll < 3; poll += 1) {
      vi.advanceTimersByTime(5_000)
      live = readDemoSnapshot()
    }

    expect(live.throughput.completed).toBeGreaterThan(0)
    expect(live.totals.total).toBe(2_400)
  })

  it('does not process while workers are stopped', () => {
    vi.useFakeTimers({ now: new Date('2026-06-15T12:00:00.000Z') })
    resetDemoSource()
    setDemoWorkerRunning(false)

    vi.advanceTimersByTime(10_000)
    const snapshot = readDemoSnapshot()

    expect(snapshot.totals.running).toBe(0)
    expect(snapshot.throughput.completed).toBe(0)
  })

  it('advances a long-running demo job over roughly ten seconds', () => {
    vi.useFakeTimers({ now: new Date('2026-06-15T12:00:00.000Z') })
    startDemoLongRunningJob()

    const started = readDemoSnapshot()
    const running = started.jobs.find((job) => job.jobId === 'demo_long_running')
    assertDefined(running)
    expect(running.state).toBe('running')
    expect(running.progressPercent).toBe(0)

    vi.advanceTimersByTime(5_000)
    const halfway = readDemoSnapshot()
    const halfwayJob = halfway.jobs.find((job) => job.jobId === 'demo_long_running')
    assertDefined(halfwayJob)
    expect(halfwayJob.state).toBe('running')
    expect(halfwayJob.progressPercent).toBe(50)

    vi.advanceTimersByTime(5_100)
    const completed = readDemoSnapshot()
    const completedJob = completed.jobs.find((job) => job.jobId === 'demo_long_running')
    assertDefined(completedJob)
    expect(completedJob.state).toBe('completed')
    expect(completedJob.progressPercent).toBe(100)
  })
})
