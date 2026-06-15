import {
  Archive,
  CircleAlert,
  CircleCheck,
  Clock3,
  Database,
  PauseCircle,
  PlayCircle,
  RotateCcw,
  Timer,
} from 'lucide-react'
import type { DashboardCounts } from '../domain'
import type { ConceptKey } from './concepts'
import { InfoTooltip } from './info-tooltip'

interface MetricGridProps {
  readonly totals: DashboardCounts
  readonly pausedQueues: number
}

interface Metric {
  readonly label: string
  readonly value: number
  readonly icon: typeof Database
  readonly concept?: ConceptKey
  readonly conceptLabel?: string
}

export function MetricGrid({ totals, pausedQueues }: MetricGridProps) {
  const metrics: readonly Metric[] = [
    { label: 'Backlog', value: totals.backlog, icon: Database, concept: 'backlog', conceptLabel: 'backlog' },
    { label: 'Due now', value: totals.due, icon: PlayCircle, concept: 'due', conceptLabel: 'due work' },
    { label: 'Delayed', value: totals.delayed, icon: Clock3, concept: 'delayed', conceptLabel: 'delayed work' },
    { label: 'Running', value: totals.running, icon: Timer, concept: 'running', conceptLabel: 'running jobs' },
    {
      label: 'Expired claims',
      value: totals.expiredRunning,
      icon: RotateCcw,
      concept: 'expiredClaims',
      conceptLabel: 'an expired claim',
    },
    { label: 'Failed', value: totals.failed, icon: CircleAlert },
    { label: 'Completed', value: totals.completed, icon: CircleCheck },
    { label: 'Terminal', value: totals.terminal, icon: Archive, concept: 'terminal', conceptLabel: 'a terminal job' },
    {
      label: 'Paused queues',
      value: pausedQueues,
      icon: PauseCircle,
      concept: 'pausedQueue',
      conceptLabel: 'a paused queue',
    },
  ]

  return (
    <section className="grid metric-grid" aria-label="Queue health totals">
      {metrics.map((metric) => {
        const Icon = metric.icon
        return (
          <div className="metric" key={metric.label}>
            <span>
              <Icon aria-hidden="true" />
              {metric.label}
              {metric.concept === undefined ? null : (
                <InfoTooltip concept={metric.concept} label={metric.conceptLabel ?? metric.label} />
              )}
            </span>
            <strong>{metric.value.toLocaleString()}</strong>
          </div>
        )
      })}
    </section>
  )
}
