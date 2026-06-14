import { Bar, BarChart, CartesianGrid, Cell, Pie, PieChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import type { DashboardFailureGroup, DashboardQueueGroup } from '../domain'

interface QueueBacklogChartProps {
  readonly groups: readonly DashboardQueueGroup[]
}

interface FailureChartProps {
  readonly groups: readonly DashboardFailureGroup[]
}

export function QueueBacklogChart({ groups }: QueueBacklogChartProps) {
  const data = groups.map((group) => ({
    name: `${group.queueName}/${group.jobName}`,
    backlog: group.counts.backlog,
    running: group.counts.running,
    failed: group.counts.failed,
  }))

  return (
    <div style={{ width: '100%', height: 260 }}>
      <ResponsiveContainer>
        <BarChart data={data} margin={{ left: 8, right: 8, top: 8, bottom: 32 }}>
          <CartesianGrid stroke="oklch(0.9 0.01 248)" vertical={false} />
          <XAxis dataKey="name" angle={-25} height={58} interval={0} tick={{ fontSize: 11 }} textAnchor="end" />
          <YAxis tick={{ fontSize: 11 }} />
          <Tooltip />
          <Bar dataKey="backlog" fill="oklch(0.56 0.14 165)" radius={[4, 4, 0, 0]} />
          <Bar dataKey="running" fill="oklch(0.56 0.12 245)" radius={[4, 4, 0, 0]} />
        </BarChart>
      </ResponsiveContainer>
    </div>
  )
}

export function FailureChart({ groups }: FailureChartProps) {
  const byKind = new Map<string, number>()
  for (const group of groups) {
    byKind.set(group.kind, (byKind.get(group.kind) ?? 0) + group.count)
  }
  const data = [...byKind.entries()].map(([kind, count]) => ({ kind, count }))
  const colors = ['oklch(0.58 0.16 25)', 'oklch(0.68 0.12 75)', 'oklch(0.56 0.12 245)']

  return (
    <div style={{ width: '100%', height: 260 }}>
      <ResponsiveContainer>
        <PieChart>
          <Pie data={data} dataKey="count" nameKey="kind" innerRadius={58} outerRadius={92} paddingAngle={2}>
            {data.map((entry, index) => (
              <Cell key={entry.kind} fill={colors[index % colors.length]} />
            ))}
          </Pie>
          <Tooltip />
        </PieChart>
      </ResponsiveContainer>
    </div>
  )
}
