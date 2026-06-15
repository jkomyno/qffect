import { renderToStaticMarkup } from 'react-dom/server'
import { describe, expect, it } from 'vitest'
import type { DashboardControls } from '../data/dashboard-store'
import type { DashboardJobSummary, DashboardOpsStatus } from '../domain'
import { JobControls, OpsControls } from './control-panel'

const noop = async () => undefined

const controls: DashboardControls = {
  pending: undefined,
  message: undefined,
  readOnly: false,
  capabilities: {
    pauseResume: true,
    replay: true,
    deleteTerminal: true,
    prune: true,
    enqueueBurst: true,
    injectFailures: true,
    longRunningJob: true,
    workerToggle: true,
    reset: true,
  },
  pauseQueue: noop,
  resumeQueue: noop,
  replayJob: noop,
  deleteTerminalJob: noop,
  pruneTerminalRecords: noop,
  enqueueBurst: noop,
  injectFailures: noop,
  startLongRunningJob: noop,
  setWorkerRunning: noop,
  resetDemoData: noop,
}

const terminalJob: DashboardJobSummary = {
  jobId: 'job-1',
  queueName: 'ingest',
  jobName: 'parse',
  state: 'completed',
  priority: 0,
  attempt: 1,
  maxAttempts: 3,
  enqueuedAt: '2026-01-01T00:00:00.000Z',
  runAt: '2026-01-01T00:00:00.000Z',
  retryPolicy: { maxAttempts: 3, delayMs: 1000, backoff: 'exponential' },
  attempts: [],
}

const ops: DashboardOpsStatus = {
  mode: 'demo',
  readOnly: false,
  schemaStatus: 'ok',
  migrationVersion: 1,
  latestKnownMigrationVersion: 1,
  workerRunning: false,
  capabilities: controls.capabilities,
  notes: [],
}

describe('scoped controls', () => {
  it('JobControls offers only replay and delete', () => {
    const html = renderToStaticMarkup(<JobControls controls={controls} job={terminalJob} />)

    expect(html).toContain('Replay')
    expect(html).toContain('Delete')
    expect(html).not.toContain('Burst')
    expect(html).not.toContain('Reset')
    expect(html).not.toContain('Prune')
  })

  it('OpsControls owns retention plus the demo/stress harness', () => {
    const html = renderToStaticMarkup(<OpsControls controls={controls} ops={ops} />)

    expect(html).toContain('Prune')
    expect(html).toContain('Burst')
    expect(html).toContain('Reset')
    expect(html).not.toContain('Replay')
    expect(html).not.toContain('Delete')
  })
})
