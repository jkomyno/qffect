import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { createCollection, localOnlyCollectionOptions } from '@tanstack/react-db'
import { useServerFn } from '@tanstack/react-start'
import { replaceCollectionRows, type LocalDashboardCollection } from './collection-sync'
import type {
  DashboardControlResult,
  DashboardFailureGroup,
  DashboardJobSummary,
  DashboardOpsStatus,
  DashboardQueueGroup,
  DashboardSnapshot,
  DashboardWorkerSummary,
} from '../domain'
import {
  deleteDashboardTerminalJob,
  enqueueDashboardBurst,
  getDashboardSnapshot,
  injectDashboardFailures,
  pauseDashboardQueue,
  pruneDashboardTerminalRecords,
  replayDashboardJob,
  resetDashboardDemoData,
  resumeDashboardQueue,
  setDashboardWorkerRunning,
  startDashboardLongRunningJob,
} from '../server/functions'

interface DashboardMetaRow {
  readonly id: 'snapshot'
  readonly inspectedAt: string
  readonly totals: DashboardSnapshot['totals']
  readonly pausedQueues: readonly string[]
  readonly throughput: DashboardSnapshot['throughput']
  readonly ops: DashboardOpsStatus
}

const dashboardMetaCollection = createCollection(
  localOnlyCollectionOptions<DashboardMetaRow, string>({
    id: 'qffect-dashboard-meta',
    getKey: (row) => row.id,
  }),
)

const dashboardQueueCollection = createCollection(
  localOnlyCollectionOptions<DashboardQueueGroup, string>({
    id: 'qffect-dashboard-queues',
    getKey: (row) => row.id,
  }),
)

const dashboardJobCollection = createCollection(
  localOnlyCollectionOptions<DashboardJobSummary, string>({
    id: 'qffect-dashboard-jobs',
    getKey: (row) => row.jobId,
  }),
)

const dashboardFailureCollection = createCollection(
  localOnlyCollectionOptions<DashboardFailureGroup, string>({
    id: 'qffect-dashboard-failures',
    getKey: (row) => row.id,
  }),
)

const dashboardWorkerCollection = createCollection(
  localOnlyCollectionOptions<DashboardWorkerSummary, string>({
    id: 'qffect-dashboard-workers',
    getKey: (row) => row.workerId,
  }),
)

const metaFromSnapshot = (snapshot: DashboardSnapshot): DashboardMetaRow => ({
  id: 'snapshot',
  inspectedAt: snapshot.inspectedAt,
  totals: snapshot.totals,
  pausedQueues: snapshot.pausedQueues,
  throughput: snapshot.throughput,
  ops: snapshot.ops,
})

const useCollectionRows = <T extends object, TKey extends string | number>(
  collection: LocalDashboardCollection<T, TKey>,
  fallbackRows: readonly T[],
): readonly T[] => {
  const [rows, setRows] = useState<readonly T[]>(fallbackRows)

  useEffect(() => {
    setRows(collection.toArray)
    const subscription = collection.subscribeChanges(
      () => {
        setRows(collection.toArray)
      },
      { includeInitialState: true },
    )
    return () => subscription.unsubscribe()
  }, [collection, fallbackRows])

  return rows
}

export const applyDashboardSnapshot = (snapshot: DashboardSnapshot): void => {
  replaceCollectionRows(dashboardMetaCollection, [metaFromSnapshot(snapshot)], (row) => row.id)
  replaceCollectionRows(dashboardQueueCollection, snapshot.queueGroups, (row) => row.id)
  replaceCollectionRows(dashboardJobCollection, snapshot.jobs, (row) => row.jobId)
  replaceCollectionRows(dashboardFailureCollection, snapshot.failureGroups, (row) => row.id)
  replaceCollectionRows(dashboardWorkerCollection, snapshot.workers, (row) => row.workerId)
}

const snapshotFromCollections = (
  fallback: DashboardSnapshot,
  meta: DashboardMetaRow | undefined,
  queueGroups: readonly DashboardQueueGroup[] | undefined,
  jobs: readonly DashboardJobSummary[] | undefined,
  failureGroups: readonly DashboardFailureGroup[] | undefined,
  workers: readonly DashboardWorkerSummary[] | undefined,
): DashboardSnapshot => {
  if (meta === undefined) {
    return fallback
  }

  return {
    inspectedAt: meta.inspectedAt,
    totals: meta.totals,
    pausedQueues: meta.pausedQueues,
    queueGroups: queueGroups ?? fallback.queueGroups,
    jobs: jobs ?? fallback.jobs,
    failureGroups: failureGroups ?? fallback.failureGroups,
    workers: workers ?? fallback.workers,
    throughput: meta.throughput,
    ops: meta.ops,
  }
}

export interface DashboardSnapshotState {
  readonly snapshot: DashboardSnapshot
  readonly refresh: () => Promise<void>
  readonly refreshing: boolean
  readonly error: string | undefined
}

export const useDashboardSnapshot = (initialSnapshot: DashboardSnapshot): DashboardSnapshotState => {
  const getSnapshot = useServerFn(getDashboardSnapshot)
  const [fallbackSnapshot, setFallbackSnapshot] = useState(initialSnapshot)
  const [refreshing, setRefreshing] = useState(false)
  const [error, setError] = useState<string | undefined>()
  const refreshSequence = useRef(0)
  const pendingRefreshes = useRef(0)

  useEffect(() => {
    applyDashboardSnapshot(initialSnapshot)
    setFallbackSnapshot(initialSnapshot)
  }, [initialSnapshot])

  const metaRows = useCollectionRows(dashboardMetaCollection, [metaFromSnapshot(fallbackSnapshot)])
  const queueRows = useCollectionRows(dashboardQueueCollection, fallbackSnapshot.queueGroups)
  const jobRows = useCollectionRows(dashboardJobCollection, fallbackSnapshot.jobs)
  const failureRows = useCollectionRows(dashboardFailureCollection, fallbackSnapshot.failureGroups)
  const workerRows = useCollectionRows(dashboardWorkerCollection, fallbackSnapshot.workers)

  const snapshot = useMemo(
    () => snapshotFromCollections(fallbackSnapshot, metaRows[0], queueRows, jobRows, failureRows, workerRows),
    [failureRows, fallbackSnapshot, jobRows, metaRows, queueRows, workerRows],
  )

  const refresh = useCallback(async () => {
    const sequence = (refreshSequence.current += 1)
    pendingRefreshes.current += 1
    setRefreshing(true)
    setError(undefined)
    try {
      const next = await getSnapshot()
      if (sequence === refreshSequence.current) {
        applyDashboardSnapshot(next)
        setFallbackSnapshot(next)
      }
    } catch (cause) {
      if (sequence === refreshSequence.current) {
        setError(cause instanceof Error ? cause.message : 'Refresh failed')
      }
    } finally {
      pendingRefreshes.current -= 1
      if (pendingRefreshes.current === 0 || sequence === refreshSequence.current) {
        setRefreshing(false)
      }
    }
  }, [getSnapshot])

  useEffect(() => {
    const interval = globalThis.setInterval(() => {
      void refresh()
    }, 5_000)
    return () => globalThis.clearInterval(interval)
  }, [refresh])

  return { snapshot, refresh, refreshing, error }
}

export interface DashboardControls {
  readonly pending: string | undefined
  readonly message: string | undefined
  readonly readOnly: boolean
  readonly capabilities: DashboardOpsStatus['capabilities']
  readonly pauseQueue: (queueName: string) => Promise<DashboardControlResult | undefined>
  readonly resumeQueue: (queueName: string) => Promise<DashboardControlResult | undefined>
  readonly replayJob: (jobId: string) => Promise<DashboardControlResult | undefined>
  readonly deleteTerminalJob: (jobId: string) => Promise<DashboardControlResult | undefined>
  readonly pruneTerminalRecords: () => Promise<DashboardControlResult | undefined>
  readonly enqueueBurst: (queueName?: string) => Promise<DashboardControlResult | undefined>
  readonly injectFailures: () => Promise<DashboardControlResult | undefined>
  readonly startLongRunningJob: () => Promise<DashboardControlResult | undefined>
  readonly setWorkerRunning: (workerRunning: boolean) => Promise<DashboardControlResult | undefined>
  readonly resetDemoData: () => Promise<DashboardControlResult | undefined>
}

export const useDashboardControls = (ops: DashboardOpsStatus): DashboardControls => {
  const pause = useServerFn(pauseDashboardQueue)
  const resume = useServerFn(resumeDashboardQueue)
  const replay = useServerFn(replayDashboardJob)
  const deleteTerminal = useServerFn(deleteDashboardTerminalJob)
  const prune = useServerFn(pruneDashboardTerminalRecords)
  const enqueue = useServerFn(enqueueDashboardBurst)
  const injectFailures = useServerFn(injectDashboardFailures)
  const startLongRunning = useServerFn(startDashboardLongRunningJob)
  const setWorkerRunning = useServerFn(setDashboardWorkerRunning)
  const reset = useServerFn(resetDashboardDemoData)
  const [pending, setPending] = useState<string | undefined>()
  const [message, setMessage] = useState<string | undefined>()
  const pendingRef = useRef<string | undefined>(undefined)
  const readOnly = ops.readOnly

  const run = useCallback(
    async (
      pendingKey: string,
      enabled: boolean,
      action: () => Promise<DashboardControlResult>,
    ): Promise<DashboardControlResult | undefined> => {
      if (pendingRef.current !== undefined) {
        return undefined
      }
      if (!enabled) {
        setMessage(
          readOnly ? 'Dashboard is running in read-only mode.' : 'This control is not available for this source.',
        )
        return undefined
      }

      pendingRef.current = pendingKey
      setPending(pendingKey)
      try {
        const result = await action()
        applyDashboardSnapshot(result.snapshot)
        setMessage(result.message)
        return result
      } catch (cause) {
        setMessage(cause instanceof Error ? cause.message : 'Control action failed.')
        return undefined
      } finally {
        pendingRef.current = undefined
        setPending(undefined)
      }
    },
    [readOnly],
  )

  return {
    pending,
    message,
    readOnly,
    capabilities: ops.capabilities,
    pauseQueue: (queueName) =>
      run(`pause:${queueName}`, ops.capabilities.pauseResume, () => pause({ data: { queueName } })),
    resumeQueue: (queueName) =>
      run(`resume:${queueName}`, ops.capabilities.pauseResume, () => resume({ data: { queueName } })),
    replayJob: (jobId) => run(`replay:${jobId}`, ops.capabilities.replay, () => replay({ data: { jobId } })),
    deleteTerminalJob: (jobId) =>
      run(`delete:${jobId}`, ops.capabilities.deleteTerminal, () => deleteTerminal({ data: { jobId } })),
    pruneTerminalRecords: () => run('prune', ops.capabilities.prune, () => prune({ data: { limit: 300 } })),
    enqueueBurst: (queueName) =>
      run(`burst:${queueName ?? 'all'}`, ops.capabilities.enqueueBurst, () =>
        enqueue({ data: { count: 250, queueName } }),
      ),
    injectFailures: () =>
      run('inject-failures', ops.capabilities.injectFailures, () => injectFailures({ data: { count: 24 } })),
    startLongRunningJob: () => run('long-running', ops.capabilities.longRunningJob, () => startLongRunning()),
    setWorkerRunning: (workerRunning) =>
      run(`worker:${workerRunning ? 'start' : 'stop'}`, ops.capabilities.workerToggle, () =>
        setWorkerRunning({ data: { workerRunning } }),
      ),
    resetDemoData: () => run('reset', ops.capabilities.reset, () => reset()),
  }
}
