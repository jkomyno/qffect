import { useMemo, useState } from 'react'
import { Link } from '@tanstack/react-router'
import {
  createColumnHelper,
  flexRender,
  getCoreRowModel,
  getPaginationRowModel,
  getSortedRowModel,
  useReactTable,
  type SortingState,
} from '@tanstack/react-table'
import { Search } from 'lucide-react'
import type { DashboardJobState, DashboardJobSummary } from '../domain'
import { formatDateTime, stateTone } from './format'

interface JobsTableProps {
  readonly jobs: readonly DashboardJobSummary[]
}

const columnHelper = createColumnHelper<DashboardJobSummary>()

const columns = [
  columnHelper.accessor('jobId', {
    header: 'Job id',
    cell: (info) => (
      <Link className="table-link mono" to="/jobs/$jobId" params={{ jobId: info.getValue() }}>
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

export function JobsTable({ jobs }: JobsTableProps) {
  const [query, setQuery] = useState('')
  const [stateFilter, setStateFilter] = useState<DashboardJobState | 'all'>('all')
  const [sorting, setSorting] = useState<SortingState>([{ id: 'runAt', desc: true }])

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

  const table = useReactTable({
    data: filteredJobs,
    columns,
    state: { sorting },
    initialState: { pagination: { pageIndex: 0, pageSize: 50 } },
    onSortingChange: setSorting,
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
              setQuery(event.currentTarget.value)
              table.setPageIndex(0)
            }}
          />
        </label>
        <select
          value={stateFilter}
          aria-label="State filter"
          onChange={(event) => {
            setStateFilter(event.currentTarget.value as DashboardJobState | 'all')
            table.setPageIndex(0)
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
                {headerGroup.headers.map((header) => (
                  <th key={header.id}>
                    <button
                      className="sort-button"
                      type="button"
                      disabled={!header.column.getCanSort()}
                      onClick={header.column.getToggleSortingHandler()}
                    >
                      {flexRender(header.column.columnDef.header, header.getContext())}
                      {header.column.getIsSorted() === 'asc' ? ' Asc' : null}
                      {header.column.getIsSorted() === 'desc' ? ' Desc' : null}
                    </button>
                  </th>
                ))}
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
