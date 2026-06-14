import { createServerFn } from '@tanstack/react-start'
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

export const getDashboardSnapshot = createServerFn({ method: 'GET' }).handler(() => readDemoSnapshot())

export const pauseDashboardQueue = createServerFn({ method: 'POST' })
  .validator((data: { queueName: string }) => data)
  .handler(({ data }) => setDemoQueuePaused(data.queueName, true))

export const resumeDashboardQueue = createServerFn({ method: 'POST' })
  .validator((data: { queueName: string }) => data)
  .handler(({ data }) => setDemoQueuePaused(data.queueName, false))

export const replayDashboardJob = createServerFn({ method: 'POST' })
  .validator((data: { jobId: string }) => data)
  .handler(({ data }) => replayDemoJob(data.jobId))

export const deleteDashboardTerminalJob = createServerFn({ method: 'POST' })
  .validator((data: { jobId: string }) => data)
  .handler(({ data }) => deleteDemoTerminalJob(data.jobId))

export const pruneDashboardTerminalRecords = createServerFn({ method: 'POST' })
  .validator((data: { limit?: number }) => data)
  .handler(({ data }) => pruneDemoTerminalRecords(data.limit))

export const enqueueDashboardBurst = createServerFn({ method: 'POST' })
  .validator((data: { count?: number; queueName?: string }) => data)
  .handler(({ data }) => enqueueDemoBurst(data.count, data.queueName))

export const injectDashboardFailures = createServerFn({ method: 'POST' })
  .validator((data: { count?: number }) => data)
  .handler(({ data }) => injectDemoFailures(data.count))

export const startDashboardLongRunningJob = createServerFn({ method: 'POST' }).handler(() => startDemoLongRunningJob())

export const setDashboardWorkerRunning = createServerFn({ method: 'POST' })
  .validator((data: { workerRunning: boolean }) => data)
  .handler(({ data }) => setDemoWorkerRunning(data.workerRunning))

export const resetDashboardDemoData = createServerFn({ method: 'POST' }).handler(() => resetDemoSource())
