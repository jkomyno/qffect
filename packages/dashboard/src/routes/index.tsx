import { createFileRoute } from '@tanstack/react-router'
import { RefreshCw } from 'lucide-react'
import { useDashboardControls, useDashboardSnapshot } from '../data/dashboard-store'
import { getDashboardSnapshot } from '../server/functions'
import { FailureChart, QueueBacklogChart } from '../ui/charts'
import { ControlPanel } from '../ui/control-panel'
import { MetricGrid } from '../ui/metric-grid'
import { QueueTable } from '../ui/queue-table'

export const Route = createFileRoute('/')({
  loader: () => getDashboardSnapshot(),
  component: OverviewPage,
})

function OverviewPage() {
  const initialSnapshot = Route.useLoaderData()
  const { snapshot, refresh, refreshing, error } = useDashboardSnapshot(initialSnapshot)
  const controls = useDashboardControls(snapshot.ops)

  return (
    <>
      <header className="topbar">
        <div>
          <h1>Overview</h1>
          <p>Queue health, pause state, and failure pressure from the dashboard source.</p>
        </div>
        <div className="toolbar">
          <button className="button" type="button" disabled={refreshing} onClick={() => void refresh()}>
            <RefreshCw aria-hidden="true" />
            {refreshing ? 'Refreshing' : 'Refresh'}
          </button>
        </div>
      </header>

      <div className="grid">
        {error === undefined ? null : <div className="notice danger">{error}</div>}
        <MetricGrid totals={snapshot.totals} pausedQueues={snapshot.pausedQueues.length} />

        <section className="grid two-column">
          <div className="panel">
            <div className="panel-header">
              <h2>Backlog by queue</h2>
              <span className="status-pill info">{snapshot.queueGroups.length} groups</span>
            </div>
            <div className="panel-body">
              <QueueBacklogChart groups={snapshot.queueGroups} />
            </div>
          </div>
          <div className="panel">
            <div className="panel-header">
              <h2>Failure mix</h2>
              <span className="status-pill warning">{snapshot.failureGroups.length} failure groups</span>
            </div>
            <div className="panel-body">
              <FailureChart groups={snapshot.failureGroups} />
            </div>
          </div>
        </section>

        <ControlPanel controls={controls} ops={snapshot.ops} />

        <div className="panel">
          <div className="panel-header">
            <h2>Queues</h2>
            <span className="muted">Paused queues stay visible even when drained.</span>
          </div>
          <QueueTable groups={snapshot.queueGroups} pausedQueues={snapshot.pausedQueues} />
        </div>
      </div>
    </>
  )
}
