import type { DashboardQueueGroup } from '../domain'
import { formatCount, formatDateTime } from './format'
import { drainedPausedQueues } from './queue-view'

interface QueueTableProps {
  readonly groups: readonly DashboardQueueGroup[]
  readonly pausedQueues: readonly string[]
}

export function QueueTable({ groups, pausedQueues }: QueueTableProps) {
  if (groups.length === 0 && pausedQueues.length === 0) {
    return <div className="empty-state">No queues are registered in this dashboard source.</div>
  }
  const drained = drainedPausedQueues(groups, pausedQueues)

  return (
    <div className="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Queue</th>
            <th>Job</th>
            <th>Status</th>
            <th>Backlog</th>
            <th>Due</th>
            <th>Delayed</th>
            <th>Running</th>
            <th>Expired</th>
            <th>Failed</th>
            <th>Oldest queued</th>
            <th>Next run</th>
          </tr>
        </thead>
        <tbody>
          {groups.map((group) => (
            <tr key={group.id}>
              <td className="mono">{group.queueName}</td>
              <td>{group.jobName}</td>
              <td>
                <span className={`status-pill ${group.paused ? 'warning' : 'success'}`}>
                  {group.paused ? 'Paused' : 'Active'}
                </span>
              </td>
              <td>{formatCount(group.counts.backlog)}</td>
              <td>{formatCount(group.counts.due)}</td>
              <td>{formatCount(group.counts.delayed)}</td>
              <td>{formatCount(group.counts.running)}</td>
              <td>{formatCount(group.counts.expiredRunning)}</td>
              <td>{formatCount(group.counts.failed)}</td>
              <td>{formatDateTime(group.oldestQueuedAt)}</td>
              <td>{formatDateTime(group.nextRunAt)}</td>
            </tr>
          ))}
          {drained.map((queueName) => (
            <tr key={`drained-paused:${queueName}`}>
              <td className="mono">{queueName}</td>
              <td>drained</td>
              <td>
                <span className="status-pill warning">Paused</span>
              </td>
              <td>{formatCount(0)}</td>
              <td>{formatCount(0)}</td>
              <td>{formatCount(0)}</td>
              <td>{formatCount(0)}</td>
              <td>{formatCount(0)}</td>
              <td>{formatCount(0)}</td>
              <td>{formatDateTime(undefined)}</td>
              <td>{formatDateTime(undefined)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
