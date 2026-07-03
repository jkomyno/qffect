import { useCallback, useEffect, useRef, useState, useSyncExternalStore } from 'react'
import { useServerFn } from '@tanstack/react-start'
import type { DashboardControlResult, DashboardOpsStatus, DashboardSnapshot } from '../domain'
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

export interface DashboardSnapshotStore {
  readonly get: () => DashboardSnapshot | undefined
  readonly subscribe: (listener: () => void) => () => void
  /** Applies `next` only if strictly newer; returns whether it was applied. */
  readonly apply: (next: DashboardSnapshot) => boolean
}

export const createDashboardSnapshotStore = (): DashboardSnapshotStore => {
  let current: DashboardSnapshot | undefined
  const listeners = new Set<() => void>()

  return {
    get: () => current,
    subscribe: (listener) => {
      listeners.add(listener)
      return () => {
        listeners.delete(listener)
      }
    },
    apply: (next) => {
      if (current !== undefined && !(Date.parse(next.inspectedAt) > Date.parse(current.inspectedAt))) {
        return false
      }

      current = next
      for (const listener of listeners) {
        listener()
      }
      return true
    },
  }
}

const dashboardSnapshotStore = createDashboardSnapshotStore()

export const applyDashboardSnapshot = (snapshot: DashboardSnapshot): boolean => dashboardSnapshotStore.apply(snapshot)

export interface DashboardSnapshotState {
  readonly snapshot: DashboardSnapshot
  readonly refresh: () => Promise<void>
  readonly refreshing: boolean
  readonly error: string | undefined
}

export const useDashboardSnapshot = (initialSnapshot: DashboardSnapshot): DashboardSnapshotState => {
  const getSnapshot = useServerFn(getDashboardSnapshot)
  const storedSnapshot = useSyncExternalStore(
    dashboardSnapshotStore.subscribe,
    dashboardSnapshotStore.get,
    dashboardSnapshotStore.get,
  )
  const [refreshing, setRefreshing] = useState(false)
  const [error, setError] = useState<string | undefined>()
  const inFlightRefreshes = useRef(0)

  useEffect(() => {
    applyDashboardSnapshot(initialSnapshot)
  }, [initialSnapshot])

  const snapshot = storedSnapshot ?? initialSnapshot

  const refresh = useCallback(async () => {
    inFlightRefreshes.current += 1
    setRefreshing(true)
    setError(undefined)
    try {
      const next = await getSnapshot()
      applyDashboardSnapshot(next)
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : 'Refresh failed')
    } finally {
      inFlightRefreshes.current -= 1
      if (inFlightRefreshes.current === 0) {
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
