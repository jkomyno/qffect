import type { DashboardFailureGroup, DashboardQueueGroup } from '../domain'

interface QueueBacklogChartProps {
  readonly groups: readonly DashboardQueueGroup[]
}

interface FailureChartProps {
  readonly groups: readonly DashboardFailureGroup[]
}

const colors = {
  backlog: 'var(--accent)',
  running: 'var(--info)',
  failed: 'var(--danger)',
  muted: 'var(--muted)',
  line: 'var(--line)',
  track: 'var(--panel-muted)',
} as const

const failureColors = ['var(--danger)', 'var(--warn)', 'var(--info)'] as const

const percentOf = (value: number, total: number): number => (total === 0 ? 0 : Math.round((value / total) * 100))

const polarToCartesian = (centerX: number, centerY: number, radius: number, angle: number) => {
  const radians = ((angle - 90) * Math.PI) / 180
  return {
    x: centerX + radius * Math.cos(radians),
    y: centerY + radius * Math.sin(radians),
  }
}

const arcPath = (
  centerX: number,
  centerY: number,
  outerRadius: number,
  innerRadius: number,
  startAngle: number,
  endAngle: number,
): string => {
  const outerStart = polarToCartesian(centerX, centerY, outerRadius, endAngle)
  const outerEnd = polarToCartesian(centerX, centerY, outerRadius, startAngle)
  const innerStart = polarToCartesian(centerX, centerY, innerRadius, startAngle)
  const innerEnd = polarToCartesian(centerX, centerY, innerRadius, endAngle)
  const largeArc = endAngle - startAngle <= 180 ? 0 : 1

  return [
    `M ${outerStart.x} ${outerStart.y}`,
    `A ${outerRadius} ${outerRadius} 0 ${largeArc} 0 ${outerEnd.x} ${outerEnd.y}`,
    `L ${innerStart.x} ${innerStart.y}`,
    `A ${innerRadius} ${innerRadius} 0 ${largeArc} 1 ${innerEnd.x} ${innerEnd.y}`,
    'Z',
  ].join(' ')
}

export function QueueBacklogChart({ groups }: QueueBacklogChartProps) {
  const data = groups.slice(0, 8).map((group) => ({
    id: group.id,
    name: `${group.queueName}/${group.jobName}`,
    backlog: group.counts.backlog,
    running: group.counts.running,
    failed: group.counts.failed,
  }))
  const max = Math.max(1, ...data.map((group) => group.backlog + group.running + group.failed))
  const rowHeight = 28
  const barLeft = 180
  const barMaxWidth = 360

  if (data.length === 0) {
    return <div className="empty-state">No queue groups loaded.</div>
  }

  return (
    <div className="chart-frame" role="img" aria-label="Queue backlog, running, and failed job counts by group">
      <svg viewBox="0 0 640 260" width="100%" height="100%">
        {data.map((group, index) => {
          const y = 26 + index * rowHeight
          const backlogWidth = (group.backlog / max) * barMaxWidth
          const runningWidth = (group.running / max) * barMaxWidth
          const failedWidth = (group.failed / max) * barMaxWidth

          return (
            <g key={group.id}>
              <title>
                {group.name}: {group.backlog} backlog, {group.running} running, {group.failed} failed
              </title>
              <text x="0" y={y + 14} fill={colors.muted} fontSize="12">
                {group.name}
              </text>
              <rect x={barLeft} y={y} width={barMaxWidth} height="16" rx="4" fill={colors.track} />
              <rect x={barLeft} y={y} width={backlogWidth} height="16" rx="4" fill={colors.backlog} />
              <rect x={barLeft + backlogWidth} y={y} width={runningWidth} height="16" fill={colors.running} />
              <rect
                x={barLeft + backlogWidth + runningWidth}
                y={y}
                width={failedWidth}
                height="16"
                fill={colors.failed}
              />
              <text x={barLeft + barMaxWidth + 18} y={y + 13} fill={colors.muted} fontSize="12">
                {group.backlog + group.running + group.failed}
              </text>
            </g>
          )
        })}
        <g transform="translate(180 238)">
          <ChartLegend color={colors.backlog} label="Backlog" x={0} />
          <ChartLegend color={colors.running} label="Running" x={98} />
          <ChartLegend color={colors.failed} label="Failed" x={198} />
        </g>
      </svg>
    </div>
  )
}

export function FailureChart({ groups }: FailureChartProps) {
  const byKind = new Map<string, number>()
  for (const group of groups) {
    byKind.set(group.kind, (byKind.get(group.kind) ?? 0) + group.count)
  }
  const data = [...byKind.entries()].map(([kind, count]) => ({ kind, count }))
  const total = data.reduce((sum, group) => sum + group.count, 0)
  let angle = 0

  if (data.length === 0) {
    return <div className="empty-state">No failed jobs in the loaded snapshot.</div>
  }

  return (
    <div className="chart-frame" role="img" aria-label="Failure count by failure kind">
      <svg viewBox="0 0 420 260" width="100%" height="100%">
        <circle cx="118" cy="118" r="80" fill={colors.track} />
        {data.map((group, index) => {
          const start = angle
          const end = angle + (group.count / total) * 360
          angle = end
          return (
            <path
              key={group.kind}
              d={arcPath(118, 118, 82, 52, start, end)}
              fill={failureColors[index % failureColors.length]}
            >
              <title>
                {group.kind}: {group.count} failures, {percentOf(group.count, total)}%
              </title>
            </path>
          )
        })}
        <circle cx="118" cy="118" r="48" fill="var(--panel)" />
        <text x="118" y="113" textAnchor="middle" fill="var(--ink)" fontSize="28" fontWeight="700">
          {total}
        </text>
        <text x="118" y="134" textAnchor="middle" fill={colors.muted} fontSize="12">
          failures
        </text>
        <g transform="translate(230 64)">
          {data.map((group, index) => (
            <g key={group.kind} transform={`translate(0 ${index * 42})`}>
              <ChartLegend color={failureColors[index % failureColors.length]} label={group.kind} x={0} />
              <text x="0" y="28" fill={colors.muted} fontSize="12">
                {group.count} jobs, {percentOf(group.count, total)}%
              </text>
            </g>
          ))}
        </g>
      </svg>
    </div>
  )
}

function ChartLegend({ color, label, x }: Readonly<{ color: string; label: string; x: number }>) {
  return (
    <g transform={`translate(${x} 0)`}>
      <rect width="10" height="10" y="-8" rx="2" fill={color} />
      <text x="16" y="0" fill={colors.muted} fontSize="12">
        {label}
      </text>
    </g>
  )
}
