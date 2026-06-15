import { Link, createFileRoute } from '@tanstack/react-router'
import { RefreshCw } from 'lucide-react'
import { useDashboardSnapshot } from '../data/dashboard-store'
import { getDashboardSnapshot } from '../server/functions'
import { formatCount, formatDateTime } from '../ui/format'
import { InfoTooltip } from '../ui/info-tooltip'
import { defaultJobsSearch } from '../ui/jobs-search'

const WORKER_JOB_LIMIT = 8

export const Route = createFileRoute('/workers')({
  loader: () => getDashboardSnapshot(),
  component: WorkersPage,
})

function WorkersPage() {
  const initialSnapshot = Route.useLoaderData()
  const { snapshot, refresh, refreshing } = useDashboardSnapshot(initialSnapshot)

  return (
    <>
      <header className="topbar">
        <div>
          <div className="title-row">
            <h1>Workers</h1>
            <InfoTooltip concept="worker" label="a worker" />
          </div>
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
                        <dt>
                          <span className="title-row">
                            Expired claims
                            <InfoTooltip concept="expiredClaims" label="an expired claim" />
                          </span>
                        </dt>
                        <dd>{formatCount(worker.expiredClaims)}</dd>
                      </div>
                      <div>
                        <dt>
                          <span className="title-row">
                            Heartbeat
                            <InfoTooltip concept="heartbeat" label="a heartbeat" />
                          </span>
                        </dt>
                        <dd>{formatDateTime(worker.lastHeartbeatAt)}</dd>
                      </div>
                      <div>
                        <dt>Average progress</dt>
                        <dd>{worker.averageProgress === undefined ? 'n/a' : `${worker.averageProgress}%`}</dd>
                      </div>
                    </dl>
                    <div className="chip-group">
                      <span className="chip-group-label">Queues</span>
                      <div className="chip-row">
                        {worker.queueNames.length === 0 ? (
                          <span className="chip-empty">None</span>
                        ) : (
                          worker.queueNames.map((queueName) => (
                            <span className="status-pill info" key={queueName}>
                              {queueName}
                            </span>
                          ))
                        )}
                      </div>
                    </div>
                    <div className="chip-group">
                      <span className="chip-group-label">Running jobs</span>
                      <div className="chip-row">
                        {workerJobs.length === 0 ? (
                          <span className="chip-empty">None</span>
                        ) : (
                          <>
                            {workerJobs.slice(0, WORKER_JOB_LIMIT).map((job) => (
                              <Link
                                key={job.jobId}
                                className="chip mono"
                                to="/jobs/$jobId"
                                params={{ jobId: job.jobId }}
                                search={defaultJobsSearch}
                              >
                                {job.jobId}
                              </Link>
                            ))}
                            {workerJobs.length > WORKER_JOB_LIMIT ? (
                              <span className="chip-more">+{workerJobs.length - WORKER_JOB_LIMIT} more</span>
                            ) : null}
                          </>
                        )}
                      </div>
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
