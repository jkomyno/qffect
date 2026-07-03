import { createServerFn } from '@tanstack/react-start'
import { dashboardSourceMode, isDashboardReadOnly } from '../env'
import { dashboardSource } from './source'

const asRecord = (data: unknown): Record<string, unknown> =>
  typeof data === 'object' && data !== null && !Array.isArray(data) ? (data as Record<string, unknown>) : {}

const stringField = (data: unknown, field: string): string => {
  const value = asRecord(data)[field]
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new Error(`${field} must be a non-empty string`)
  }
  return value
}

const optionalStringField = (data: unknown, field: string): string | undefined => {
  const value = asRecord(data)[field]
  if (value === undefined) {
    return undefined
  }
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new Error(`${field} must be omitted or a non-empty string`)
  }
  return value
}

const optionalBoundedIntegerField = (
  data: unknown,
  field: string,
  options: { readonly defaultValue: number; readonly min: number; readonly max: number },
): number => {
  const value = asRecord(data)[field]
  if (value === undefined) {
    return options.defaultValue
  }
  if (typeof value !== 'number' || !Number.isInteger(value) || value < options.min || value > options.max) {
    throw new Error(`${field} must be an integer from ${options.min} to ${options.max}`)
  }
  return value
}

const booleanField = (data: unknown, field: string): boolean => {
  const value = asRecord(data)[field]
  if (typeof value !== 'boolean') {
    throw new Error(`${field} must be a boolean`)
  }
  return value
}

// Cheap, DB-free status for the app shell: which source the server is wired to
// and whether it is read-only. Lets the sidebar tell the truth about whether the
// dashboard is reading the demo data or a real Postgres source.
export const getDashboardStatus = createServerFn({ method: 'GET' }).handler(() => {
  const mode = dashboardSourceMode()
  return {
    mode,
    readOnly: isDashboardReadOnly(mode),
  }
})

export const getDashboardSnapshot = createServerFn({ method: 'GET' }).handler(() => dashboardSource().readSnapshot())

export const pauseDashboardQueue = createServerFn({ method: 'POST' })
  .validator((data: unknown) => ({ queueName: stringField(data, 'queueName') }))
  .handler(({ data }) => dashboardSource().pauseQueue(data.queueName))

export const resumeDashboardQueue = createServerFn({ method: 'POST' })
  .validator((data: unknown) => ({ queueName: stringField(data, 'queueName') }))
  .handler(({ data }) => dashboardSource().resumeQueue(data.queueName))

export const replayDashboardJob = createServerFn({ method: 'POST' })
  .validator((data: unknown) => ({ jobId: stringField(data, 'jobId') }))
  .handler(({ data }) => dashboardSource().replayJob(data.jobId))

export const deleteDashboardTerminalJob = createServerFn({ method: 'POST' })
  .validator((data: unknown) => ({ jobId: stringField(data, 'jobId') }))
  .handler(({ data }) => dashboardSource().deleteTerminalJob(data.jobId))

export const pruneDashboardTerminalRecords = createServerFn({ method: 'POST' })
  .validator((data: unknown) => ({
    limit: optionalBoundedIntegerField(data, 'limit', { defaultValue: 300, min: 1, max: 1_000 }),
  }))
  .handler(({ data }) => dashboardSource().pruneTerminalRecords(data.limit))

export const enqueueDashboardBurst = createServerFn({ method: 'POST' })
  .validator((data: unknown) => ({
    count: optionalBoundedIntegerField(data, 'count', { defaultValue: 250, min: 1, max: 2_000 }),
    queueName: optionalStringField(data, 'queueName'),
  }))
  .handler(({ data }) => dashboardSource().enqueueBurst(data.count, data.queueName))

export const injectDashboardFailures = createServerFn({ method: 'POST' })
  .validator((data: unknown) => ({
    count: optionalBoundedIntegerField(data, 'count', { defaultValue: 24, min: 1, max: 500 }),
  }))
  .handler(({ data }) => dashboardSource().injectFailures(data.count))

export const startDashboardLongRunningJob = createServerFn({ method: 'POST' }).handler(() =>
  dashboardSource().startLongRunningJob(),
)

export const setDashboardWorkerRunning = createServerFn({ method: 'POST' })
  .validator((data: unknown) => ({ workerRunning: booleanField(data, 'workerRunning') }))
  .handler(({ data }) => dashboardSource().setWorkerRunning(data.workerRunning))

export const resetDashboardDemoData = createServerFn({ method: 'POST' }).handler(() => dashboardSource().reset())
