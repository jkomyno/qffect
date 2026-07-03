import { useMemo } from 'react'
import { Link } from '@tanstack/react-router'
import {
  createColumnHelper,
  flexRender,
  getCoreRowModel,
  getPaginationRowModel,
  getSortedRowModel,
  useReactTable,
  type OnChangeFn,
  type PaginationState,
  type SortingState,
} from '@tanstack/react-table'
import { ChevronDown, ChevronUp, Search } from 'lucide-react'
import type { DashboardJobState, DashboardJobSummary } from '../domain'
import { formatDateTime, stateTone } from './format'
import { defaultJobsSearch, type JobsSearchState } from './jobs-search'

interface JobsTableProps {
  readonly jobs: readonly DashboardJobSummary[]
  readonly search: JobsSearchState
  readonly onSearchChange: (search: JobsSearchState) => void
}

const columnHelper = createColumnHelper<DashboardJobSummary>()

const columns = [
  columnHelper.accessor('jobId', {
    header: 'Job id',
    cell: (info) => (
      <Link
        className="table-link mono"
        to="/jobs/$jobId"
        params={{ jobId: info.getValue() }}
        search={defaultJobsSearch}
      >
        {info.getValue()}
      </Link>
    ),
  }),
  columnHelper.accessor('queueName', {
    header: 'Queue',
    cell: (info) => <span className="mono">{info.getValue()}</span>,
  }),
  columnHelper.accessor('jobName', {
    header: 'Job',
    cell: (info) => info.getValue(),
  }),
  columnHelper.accessor('state', {
    header: 'State',
    cell: (info) => <span className={`status-pill ${stateTone(info.getValue())}`}>{info.getValue()}</span>,
  }),
  columnHelper.accessor('priority', {
    header: 'Priority',
    cell: (info) => info.getValue(),
  }),
  columnHelper.accessor('attempt', {
    header: 'Attempt',
    cell: (info) => `${info.row.original.attempt}/${info.row.original.maxAttempts}`,
  }),
  columnHelper.accessor('runAt', {
    header: 'Run at',
    cell: (info) => formatDateTime(info.getValue()),
  }),
  columnHelper.accessor('workerId', {
    header: 'Worker',
    cell: (info) => info.getValue() ?? 'n/a',
  }),
  columnHelper.accessor('progressPercent', {
    header: 'Progress',
    cell: (info) => {
      const value = info.getValue()
      return value === undefined ? (
        <span className="muted">n/a</span>
      ) : (
        <span className="progress-cell">
          <span className="progress-bar" aria-hidden="true">
            <span style={{ width: `${value}%` }} />
          </span>
          {value}%
        </span>
      )
    },
  }),
  columnHelper.accessor('failureMessage', {
    header: 'Failure',
    cell: (info) => info.getValue() ?? 'n/a',
  }),
]

export function JobsTable({ jobs, search, onSearchChange }: JobsTableProps) {
  const query = search.q ?? ''
  const stateFilter = search.state
  const sorting = useMemo<SortingState>(() => [{ id: search.sort, desc: search.dir === 'desc' }], [search])
  const pagination = useMemo<PaginationState>(
    () => ({ pageIndex: Math.max(search.page - 1, 0), pageSize: 50 }),
    [search.page],
  )

  const filteredJobs = useMemo(() => {
    const normalized = query.trim().toLowerCase()
    return jobs.filter((job) => {
      const stateMatches = stateFilter === 'all' || job.state === stateFilter
      const textMatches =
        normalized.length === 0 ||
        job.jobId.toLowerCase().includes(normalized) ||
        job.queueName.toLowerCase().includes(normalized) ||
        job.jobName.toLowerCase().includes(normalized) ||
        (job.idempotencyKey?.toLowerCase().includes(normalized) ?? false) ||
        (job.failureMessage?.toLowerCase().includes(normalized) ?? false)
      return stateMatches && textMatches
    })
  }, [jobs, query, stateFilter])

  const updateSorting: OnChangeFn<SortingState> = (updater) => {
    const next = typeof updater === 'function' ? updater(sorting) : updater
    const [first] = next
    onSearchChange({
      ...search,
      page: 1,
      sort: (first?.id as JobsSearchState['sort'] | undefined) ?? 'runAt',
      dir: first?.desc === false ? 'asc' : 'desc',
    })
  }

  const updatePagination: OnChangeFn<PaginationState> = (updater) => {
    const next = typeof updater === 'function' ? updater(pagination) : updater
    onSearchChange({ ...search, page: next.pageIndex + 1 })
  }

  const table = useReactTable({
    data: filteredJobs,
    columns,
    state: { sorting, pagination },
    onSortingChange: updateSorting,
    onPaginationChange: updatePagination,
    getCoreRowModel: getCoreRowModel(),
    getSortedRowModel: getSortedRowModel(),
    getPaginationRowModel: getPaginationRowModel(),
  })

  return (
    <div className="grid">
      <div className="table-controls">
        <label className="search-field">
          <Search aria-hidden="true" />
          <input
            value={query}
            placeholder="Search jobs"
            onChange={(event) => {
              const next = event.currentTarget.value
              onSearchChange({ ...search, q: next.trim().length === 0 ? undefined : next, page: 1 })
            }}
          />
        </label>
        <select
          value={stateFilter}
          aria-label="State filter"
          onChange={(event) => {
            onSearchChange({ ...search, state: event.currentTarget.value as DashboardJobState | 'all', page: 1 })
          }}
        >
          <option value="all">All states</option>
          <option value="queued">Queued</option>
          <option value="running">Running</option>
          <option value="completed">Completed</option>
          <option value="failed">Failed</option>
        </select>
        <span className="muted">{filteredJobs.length} jobs</span>
      </div>
      <div className="table-wrap">
        <table>
          <thead>
            {table.getHeaderGroups().map((headerGroup) => (
              <tr key={headerGroup.id}>
                {headerGroup.headers.map((header) => {
                  const sorted = header.column.getIsSorted()
                  return (
                    <th
                      key={header.id}
                      aria-sort={sorted === 'asc' ? 'ascending' : sorted === 'desc' ? 'descending' : undefined}
                    >
                      <button
                        className="sort-button"
                        type="button"
                        disabled={!header.column.getCanSort()}
                        onClick={header.column.getToggleSortingHandler()}
                      >
                        {flexRender(header.column.columnDef.header, header.getContext())}
                        {sorted === 'asc' ? <ChevronUp aria-hidden="true" /> : null}
                        {sorted === 'desc' ? <ChevronDown aria-hidden="true" /> : null}
                      </button>
                    </th>
                  )
                })}
              </tr>
            ))}
          </thead>
          <tbody>
            {table.getRowModel().rows.map((row) => (
              <tr key={row.id}>
                {row.getVisibleCells().map((cell) => (
                  <td key={cell.id}>{flexRender(cell.column.columnDef.cell, cell.getContext())}</td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <div className="pager">
        <button
          className="button"
          type="button"
          disabled={!table.getCanPreviousPage()}
          onClick={() => table.previousPage()}
        >
          Previous
        </button>
        <span>
          Page {table.getState().pagination.pageIndex + 1} of {table.getPageCount()}
        </span>
        <button className="button" type="button" disabled={!table.getCanNextPage()} onClick={() => table.nextPage()}>
          Next
        </button>
      </div>
    </div>
  )
}
