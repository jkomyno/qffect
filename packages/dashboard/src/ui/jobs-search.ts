import type { DashboardJobState } from '../domain'

export type JobsSortColumn =
  | 'jobId'
  | 'queueName'
  | 'jobName'
  | 'state'
  | 'priority'
  | 'attempt'
  | 'runAt'
  | 'workerId'
  | 'progressPercent'
  | 'failureMessage'

export interface JobsSearchState {
  readonly q?: string
  readonly state: DashboardJobState | 'all'
  readonly page: number
  readonly sort: JobsSortColumn
  readonly dir: 'asc' | 'desc'
}

export const defaultJobsSearch: JobsSearchState = {
  state: 'all',
  page: 1,
  sort: 'runAt',
  dir: 'desc',
}

const states = new Set<DashboardJobState | 'all'>(['all', 'queued', 'running', 'completed', 'failed'])
const sortColumns = new Set<JobsSortColumn>([
  'jobId',
  'queueName',
  'jobName',
  'state',
  'priority',
  'attempt',
  'runAt',
  'workerId',
  'progressPercent',
  'failureMessage',
])

const stringValue = (value: unknown): string | undefined => (typeof value === 'string' ? value : undefined)

const positiveInteger = (value: unknown): number | undefined => {
  const numeric = typeof value === 'number' ? value : typeof value === 'string' ? Number(value) : Number.NaN
  return Number.isInteger(numeric) && numeric > 0 ? numeric : undefined
}

export const normalizeJobsSearch = (search: Record<string, unknown>): JobsSearchState => {
  const query = stringValue(search.q)?.trim()
  const state = stringValue(search.state)
  const sort = stringValue(search.sort)
  const dir = stringValue(search.dir)

  return {
    ...(query === undefined || query.length === 0 ? undefined : { q: query }),
    state: states.has(state as DashboardJobState | 'all')
      ? (state as DashboardJobState | 'all')
      : defaultJobsSearch.state,
    page: positiveInteger(search.page) ?? defaultJobsSearch.page,
    sort: sortColumns.has(sort as JobsSortColumn) ? (sort as JobsSortColumn) : defaultJobsSearch.sort,
    dir: dir === 'asc' ? 'asc' : defaultJobsSearch.dir,
  }
}
