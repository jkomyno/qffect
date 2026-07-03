import { createFileRoute } from '@tanstack/react-router'
import { Database, RefreshCw } from 'lucide-react'
import { useDashboardControls, useDashboardSnapshot } from '../data/dashboard-store'
import { getDashboardSnapshot } from '../server/functions'
import { OpsControls } from '../ui/control-panel'
import { formatCount, formatDateTime } from '../ui/format'

export const Route = createFileRoute('/ops')({
  loader: () => getDashboardSnapshot(),
  component: OpsPage,
})

function OpsPage() {
  const initialSnapshot = Route.useLoaderData()
  const { snapshot, refresh, refreshing } = useDashboardSnapshot(initialSnapshot)
  const controls = useDashboardControls(snapshot.ops)

  return (
    <>
      <header className="topbar">
        <div>
          <h1>Postgres Ops</h1>
          <p>Schema, migration, retention, and demo stress controls for the dashboard source.</p>
        </div>
        <div className="toolbar">
          <button className="button" type="button" disabled={refreshing} onClick={() => void refresh()}>
            <RefreshCw aria-hidden="true" />
            {refreshing ? 'Refreshing' : 'Refresh'}
          </button>
        </div>
      </header>

      <div className="grid">
        <section className="ops-grid">
          <div className="metric">
            <span>Mode</span>
            <strong>{snapshot.ops.mode}</strong>
          </div>
          <div className="metric">
            <span>Schema</span>
            <strong>{snapshot.ops.schemaStatus}</strong>
          </div>
          <div className="metric">
            <span>Migration</span>
            <strong>
              {snapshot.ops.migrationVersion}/{snapshot.ops.latestKnownMigrationVersion}
            </strong>
          </div>
          <div className="metric">
            <span>{snapshot.ops.workerRunning === undefined ? 'Jobs in flight' : 'Workers'}</span>
            <strong>
              {snapshot.ops.workerRunning === undefined
                ? formatCount(snapshot.totals.running)
                : snapshot.ops.workerRunning
                  ? 'running'
                  : 'stopped'}
            </strong>
          </div>
        </section>

        <OpsControls controls={controls} ops={snapshot.ops} />

        <section className="panel">
          <div className="panel-header">
            <h2>Retention</h2>
            <span className="status-pill info">
              <Database aria-hidden="true" />
              {formatCount(snapshot.totals.terminal)} terminal
            </span>
          </div>
          <dl className="definition-list">
            <div>
              <dt>Last completed pruned</dt>
              <dd>{formatCount(snapshot.ops.lastPrune?.completed ?? 0)}</dd>
            </div>
            <div>
              <dt>Last failed pruned</dt>
              <dd>{formatCount(snapshot.ops.lastPrune?.failed ?? 0)}</dd>
            </div>
            <div>
              <dt>Last prune time</dt>
              <dd>{formatDateTime(snapshot.ops.lastPrune?.prunedAt)}</dd>
            </div>
          </dl>
        </section>

        <section className="panel">
          <div className="panel-header">
            <h2>Source notes</h2>
            <span className="muted">{snapshot.inspectedAt}</span>
          </div>
          <div className="panel-body">
            <ul className="note-list">
              {snapshot.ops.notes.map((note) => (
                <li key={note}>{note}</li>
              ))}
            </ul>
          </div>
        </section>
      </div>
    </>
  )
}
