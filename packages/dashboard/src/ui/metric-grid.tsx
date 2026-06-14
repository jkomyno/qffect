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

interface MetricGridProps {
  readonly totals: DashboardCounts
  readonly pausedQueues: number
}

export function MetricGrid({ totals, pausedQueues }: MetricGridProps) {
  const metrics = [
    { label: 'Backlog', value: totals.backlog, icon: Database },
    { label: 'Due now', value: totals.due, icon: PlayCircle },
    { label: 'Delayed', value: totals.delayed, icon: Clock3 },
    { label: 'Running', value: totals.running, icon: Timer },
    { label: 'Expired claims', value: totals.expiredRunning, icon: RotateCcw },
    { label: 'Failed', value: totals.failed, icon: CircleAlert },
    { label: 'Completed', value: totals.completed, icon: CircleCheck },
    { label: 'Terminal', value: totals.terminal, icon: Archive },
    { label: 'Paused queues', value: pausedQueues, icon: PauseCircle },
  ]

  return (
    <section className="grid metric-grid" aria-label="Queue health totals">
      {metrics.map((metric) => {
        const Icon = metric.icon
        return (
          <div className="metric" key={metric.label}>
            <span>
              <Icon aria-hidden="true" /> {metric.label}
            </span>
            <strong>{metric.value.toLocaleString()}</strong>
          </div>
        )
      })}
    </section>
  )
}
