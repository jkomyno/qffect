import { Link, createFileRoute } from '@tanstack/react-router'
import { RefreshCw } from 'lucide-react'
import { useDashboardControls, useDashboardSnapshot } from '../data/dashboard-store'
import { getDashboardSnapshot } from '../server/functions'
import { ControlPanel } from '../ui/control-panel'
import { JobDetail } from '../ui/job-detail'
import { defaultJobsSearch } from '../ui/jobs-search'

export const Route = createFileRoute('/jobs/$jobId')({
  loader: () => getDashboardSnapshot(),
  component: JobDetailPage,
})

function JobDetailPage() {
  const { jobId } = Route.useParams()
  const initialSnapshot = Route.useLoaderData()
  const { snapshot, refresh, refreshing } = useDashboardSnapshot(initialSnapshot)
  const controls = useDashboardControls(snapshot.ops)
  const job = snapshot.jobs.find((candidate) => candidate.jobId === jobId)

  return (
    <>
      <header className="topbar">
        <div>
          <h1>Job detail</h1>
          <p className="mono">{jobId}</p>
        </div>
        <div className="toolbar">
          <Link className="button" to="/jobs" search={defaultJobsSearch}>
            Jobs
          </Link>
          <button className="button" type="button" disabled={refreshing} onClick={() => void refresh()}>
            <RefreshCw aria-hidden="true" />
            {refreshing ? 'Refreshing' : 'Refresh'}
          </button>
        </div>
      </header>

      {job === undefined ? (
        <div className="panel">
          <div className="empty-state">
            <div>
              <h2>Job not found</h2>
              <p className="muted">This record may have been pruned or deleted.</p>
            </div>
          </div>
        </div>
      ) : (
        <div className="grid">
          <ControlPanel controls={controls} ops={snapshot.ops} selectedJob={job} />
          <JobDetail job={job} />
        </div>
      )}
    </>
  )
}
