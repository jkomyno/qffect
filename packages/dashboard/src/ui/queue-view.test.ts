import { describe, expect, it } from 'vitest'
import type { DashboardQueueGroup } from '../domain'
import { drainedPausedQueues, queueNamesFromGroupsAndPaused } from './queue-view'

const group = (queueName: string): DashboardQueueGroup => ({
  id: `${queueName}\0job`,
  queueName,
  jobName: 'job',
  paused: false,
  counts: {
    backlog: 0,
    queued: 0,
    due: 0,
    delayed: 0,
    running: 0,
    activeRunning: 0,
    expiredRunning: 0,
    completed: 0,
    failed: 0,
    terminal: 0,
    total: 0,
  },
  runningJobs: [],
})

describe('queue view helpers', () => {
  it('keeps drained paused queues addressable as queue names', () => {
    expect(queueNamesFromGroupsAndPaused([group('active')], ['drained', 'active'])).toEqual(['active', 'drained'])
  })

  it('identifies paused queues with no job groups', () => {
    expect(drainedPausedQueues([group('active')], ['drained', 'active'])).toEqual(['drained'])
  })
})
