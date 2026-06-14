import type { DashboardJobState } from '../domain'

const relativeFormatter = new Intl.RelativeTimeFormat('en', { numeric: 'auto' })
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

export const formatRelative = (value: string | undefined, now = Date.now()): string => {
  if (value === undefined) {
    return 'n/a'
  }

  const deltaMs = new Date(value).getTime() - now
  const absMs = Math.abs(deltaMs)
  if (absMs < 60_000) {
    return relativeFormatter.format(Math.round(deltaMs / 1_000), 'second')
  }
  if (absMs < 3_600_000) {
    return relativeFormatter.format(Math.round(deltaMs / 60_000), 'minute')
  }
  if (absMs < 86_400_000) {
    return relativeFormatter.format(Math.round(deltaMs / 3_600_000), 'hour')
  }
  return relativeFormatter.format(Math.round(deltaMs / 86_400_000), 'day')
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
