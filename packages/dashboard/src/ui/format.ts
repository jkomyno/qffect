import type { DashboardJobState } from '../domain'

const absoluteFormatter = new Intl.DateTimeFormat('en', {
  month: 'short',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
})

export const formatCount = (value: number): string => new Intl.NumberFormat('en').format(value)

export const formatDateTime = (value: string | undefined): string => {
  if (value === undefined) {
    return 'n/a'
  }
  return absoluteFormatter.format(new Date(value))
}

export const stateTone = (state: DashboardJobState): 'success' | 'warning' | 'danger' | 'info' => {
  switch (state) {
    case 'completed':
      return 'success'
    case 'failed':
      return 'danger'
    case 'running':
      return 'info'
    case 'queued':
      return 'warning'
  }
}
