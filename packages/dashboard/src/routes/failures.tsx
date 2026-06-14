import { Link, createFileRoute } from '@tanstack/react-router'
import { RefreshCw } from 'lucide-react'
import { useDashboardControls, useDashboardSnapshot } from '../data/dashboard-store'
import { getDashboardSnapshot } from '../server/functions'
import { ControlPanel } from '../ui/control-panel'
import { formatCount, formatDateTime } from '../ui/format'
import { defaultJobsSearch } from '../ui/jobs-search'

export const Route = createFileRoute('/failures')({
  loader: () => getDashboardSnapshot(),
  component: FailuresPage,
})

function FailuresPage() {
  const initialSnapshot = Route.useLoaderData()
  const { snapshot, refresh, refreshing } = useDashboardSnapshot(initialSnapshot)
  const controls = useDashboardControls(snapshot.ops)

  return (
    <>
      <header className="topbar">
        <div>
          <h1>Failures</h1>
          <p>Failure groups by queue, job name, kind, message, and latest affected jobs.</p>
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
        <section className="panel">
          <div className="panel-header">
            <h2>Failure groups</h2>
            <span className="status-pill danger">{formatCount(snapshot.totals.failed)} failed jobs</span>
          </div>
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Queue</th>
                  <th>Job</th>
                  <th>Kind</th>
                  <th>Count</th>
                  <th>First seen</th>
                  <th>Last seen</th>
                  <th>Latest jobs</th>
                  <th>Message</th>
                </tr>
              </thead>
              <tbody>
                {snapshot.failureGroups.map((group) => (
                  <tr key={group.id}>
                    <td className="mono">{group.queueName}</td>
                    <td>{group.jobName}</td>
                    <td>
                      <span className="status-pill danger">{group.kind}</span>
                    </td>
                    <td>{formatCount(group.count)}</td>
                    <td>{formatDateTime(group.firstSeenAt)}</td>
                    <td>{formatDateTime(group.lastSeenAt)}</td>
                    <td>
                      <div className="job-link-list">
                        {group.latestJobIds.map((jobId) => (
                          <Link
                            key={jobId}
                            className="mono table-link"
                            to="/jobs/$jobId"
                            params={{ jobId }}
                            search={defaultJobsSearch}
                          >
                            {jobId}
                          </Link>
                        ))}
                      </div>
                    </td>
                    <td>{group.message}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      </div>
    </>
  )
}
