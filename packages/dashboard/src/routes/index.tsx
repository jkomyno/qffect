import { createFileRoute } from '@tanstack/react-router'
import { RefreshCw } from 'lucide-react'
import { useDashboardSnapshot } from '../data/dashboard-store'
import { getDashboardSnapshot } from '../server/functions'
import { FailureChart, QueueBacklogChart } from '../ui/charts'
import { InfoTooltip } from '../ui/info-tooltip'
import { MetricGrid } from '../ui/metric-grid'
import { QueueTable } from '../ui/queue-table'
import { ThroughputSummary } from '../ui/throughput'

export const Route = createFileRoute('/')({
  loader: () => getDashboardSnapshot(),
  component: OverviewPage,
})

function OverviewPage() {
  const initialSnapshot = Route.useLoaderData()
  const { snapshot, refresh, refreshing, error } = useDashboardSnapshot(initialSnapshot)

  return (
    <>
      <header className="topbar">
        <div>
          <div className="title-row">
            <h1>Overview</h1>
            <InfoTooltip concept="overview" label="the overview" />
          </div>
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

        <ThroughputSummary throughput={snapshot.throughput} />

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
