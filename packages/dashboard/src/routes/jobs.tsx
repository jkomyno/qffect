import { createFileRoute } from '@tanstack/react-router'
import { RefreshCw } from 'lucide-react'
import { useDashboardControls, useDashboardSnapshot } from '../data/dashboard-store'
import { getDashboardSnapshot } from '../server/functions'
import { ControlPanel } from '../ui/control-panel'
import { normalizeJobsSearch, type JobsSearchState } from '../ui/jobs-search'
import { JobsTable } from '../ui/jobs-table'

export const Route = createFileRoute('/jobs')({
  validateSearch: (search: Record<string, unknown>) => normalizeJobsSearch(search),
  loader: () => getDashboardSnapshot(),
  component: JobsPage,
})

function JobsPage() {
  const search = Route.useSearch()
  const navigate = Route.useNavigate()
  const initialSnapshot = Route.useLoaderData()
  const { snapshot, refresh, refreshing, error } = useDashboardSnapshot(initialSnapshot)
  const controls = useDashboardControls(snapshot.ops)
  const setSearch = (next: JobsSearchState): void => {
    void navigate({ search: next })
  }

  return (
    <>
      <header className="topbar">
        <div>
          <h1>Jobs</h1>
          <p>Searchable queue records with priority, attempt, worker, progress, and failure context.</p>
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
        <ControlPanel controls={controls} ops={snapshot.ops} />
        <section className="panel">
          <div className="panel-header">
            <h2>Job records</h2>
            <span className="muted">{snapshot.jobs.length} loaded</span>
          </div>
          <div className="panel-body">
            <JobsTable jobs={snapshot.jobs} search={search} onSearchChange={setSearch} />
          </div>
        </section>
      </div>
    </>
  )
}
