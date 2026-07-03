import { createFileRoute } from '@tanstack/react-router'
import { PauseCircle, PlayCircle, RefreshCw } from 'lucide-react'
import { useDashboardControls, useDashboardSnapshot } from '../data/dashboard-store'
import { getDashboardSnapshot } from '../server/functions'
import { formatCount } from '../ui/format'
import { InfoTooltip } from '../ui/info-tooltip'
import { QueueTable } from '../ui/queue-table'
import { queueNamesFromGroupsAndPaused } from '../ui/queue-view'

export const Route = createFileRoute('/queues')({
  loader: () => getDashboardSnapshot(),
  component: QueuesPage,
})

function QueuesPage() {
  const initialSnapshot = Route.useLoaderData()
  const { snapshot, refresh, refreshing } = useDashboardSnapshot(initialSnapshot)
  const controls = useDashboardControls(snapshot.ops)
  const queueNames = queueNamesFromGroupsAndPaused(snapshot.queueGroups, snapshot.pausedQueues)

  return (
    <>
      <header className="topbar">
        <div>
          <div className="title-row">
            <h1>Queues</h1>
            <InfoTooltip concept="queue" label="a queue" />
          </div>
          <p>Grouped backlog, paused state, and lease pressure by queue and job name.</p>
        </div>
        <div className="toolbar">
          <button className="button" type="button" disabled={refreshing} onClick={() => void refresh()}>
            <RefreshCw aria-hidden="true" />
            {refreshing ? 'Refreshing' : 'Refresh'}
          </button>
        </div>
      </header>

      <div className="grid">
        <section className="queue-summary-grid">
          {queueNames.map((queueName) => {
            const queueGroups = snapshot.queueGroups.filter((group) => group.queueName === queueName)
            const paused = snapshot.pausedQueues.includes(queueName)
            const backlog = queueGroups.reduce((sum, group) => sum + group.counts.backlog, 0)
            return (
              <div className="metric compact" key={queueName}>
                <span>{queueName}</span>
                <strong>{formatCount(backlog)}</strong>
                <div className="metric-footer">
                  <span className={`status-pill ${paused ? 'warning' : 'success'}`}>
                    {paused ? 'Paused' : 'Active'}
                  </span>
                  <button
                    className="icon-button"
                    type="button"
                    disabled={controls.readOnly || !controls.capabilities.pauseResume || controls.pending !== undefined}
                    aria-label={paused ? `Resume ${queueName}` : `Pause ${queueName}`}
                    title={paused ? `Resume ${queueName}` : `Pause ${queueName}`}
                    onClick={() => void (paused ? controls.resumeQueue(queueName) : controls.pauseQueue(queueName))}
                  >
                    {paused ? <PlayCircle aria-hidden="true" /> : <PauseCircle aria-hidden="true" />}
                  </button>
                </div>
              </div>
            )
          })}
        </section>
        {controls.message === undefined ? null : (
          <p className="notice" role="status">
            {controls.message}
          </p>
        )}

        <div className="panel">
          <div className="panel-header">
            <h2>Queue groups</h2>
            <span className="muted">{snapshot.queueGroups.length} groups</span>
          </div>
          <QueueTable groups={snapshot.queueGroups} pausedQueues={snapshot.pausedQueues} />
        </div>
      </div>
    </>
  )
}
