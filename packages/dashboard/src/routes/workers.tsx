import { Link, createFileRoute } from '@tanstack/react-router'
import { RefreshCw } from 'lucide-react'
import { useDashboardControls, useDashboardSnapshot } from '../data/dashboard-store'
import { getDashboardSnapshot } from '../server/functions'
import { ControlPanel } from '../ui/control-panel'
import { formatCount, formatDateTime } from '../ui/format'
import { defaultJobsSearch } from '../ui/jobs-search'

export const Route = createFileRoute('/workers')({
  loader: () => getDashboardSnapshot(),
  component: WorkersPage,
})

function WorkersPage() {
  const initialSnapshot = Route.useLoaderData()
  const { snapshot, refresh, refreshing } = useDashboardSnapshot(initialSnapshot)
  const controls = useDashboardControls(snapshot.ops)

  return (
    <>
      <header className="topbar">
        <div>
          <h1>Workers</h1>
          <p>Active workers inferred from running jobs, heartbeats, leases, and progress.</p>
        </div>
        <div className="toolbar">
          <button className="button" type="button" disabled={refreshing} onClick={() => void refresh()}>
            <RefreshCw aria-hidden="true" />
            {refreshing ? 'Refreshing' : 'Refresh'}
          </button>
        </div>
      </header>

      <div className="grid">
        <ControlPanel controls={controls} ops={snapshot.ops} />
        {snapshot.workers.length === 0 ? (
          <div className="panel">
            <div className="empty-state">No running jobs are currently associated with workers.</div>
          </div>
        ) : (
          <section className="worker-grid">
            {snapshot.workers.map((worker) => {
              const workerJobs = snapshot.jobs.filter(
                (job) => job.workerId === worker.workerId && job.state === 'running',
              )
              return (
                <article className="panel worker-card" key={worker.workerId}>
                  <div className="panel-header">
                    <h2 className="mono">{worker.workerId}</h2>
                    <span className={`status-pill ${worker.expiredClaims > 0 ? 'danger' : 'success'}`}>
                      {worker.expiredClaims > 0 ? 'Expired claims' : 'Healthy'}
                    </span>
                  </div>
                  <div className="panel-body grid">
                    <dl className="definition-list compact-list">
                      <div>
                        <dt>Active jobs</dt>
                        <dd>{formatCount(worker.activeJobs)}</dd>
                      </div>
                      <div>
                        <dt>Expired claims</dt>
                        <dd>{formatCount(worker.expiredClaims)}</dd>
                      </div>
                      <div>
                        <dt>Heartbeat</dt>
                        <dd>{formatDateTime(worker.lastHeartbeatAt)}</dd>
                      </div>
                      <div>
                        <dt>Average progress</dt>
                        <dd>{worker.averageProgress === undefined ? 'n/a' : `${worker.averageProgress}%`}</dd>
                      </div>
                    </dl>
                    <div className="queue-tags">
                      {worker.queueNames.map((queueName) => (
                        <span className="status-pill info" key={queueName}>
                          {queueName}
                        </span>
                      ))}
                    </div>
                    <div className="job-link-list">
                      {workerJobs.slice(0, 8).map((job) => (
                        <Link
                          key={job.jobId}
                          className="mono table-link"
                          to="/jobs/$jobId"
                          params={{ jobId: job.jobId }}
                          search={defaultJobsSearch}
                        >
                          {job.jobId}
                        </Link>
                      ))}
                    </div>
                  </div>
                </article>
              )
            })}
          </section>
        )}
      </div>
    </>
  )
}
