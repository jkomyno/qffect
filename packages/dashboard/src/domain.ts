export type DashboardJobState = 'queued' | 'running' | 'completed' | 'failed'

export interface DashboardCounts {
  readonly backlog: number
  readonly queued: number
  readonly due: number
  readonly delayed: number
  readonly running: number
  readonly activeRunning: number
  readonly expiredRunning: number
  readonly completed: number
  readonly failed: number
  readonly terminal: number
  readonly total: number
}

export interface DashboardRunningJob {
  readonly jobId: string
  readonly queueName: string
  readonly jobName: string
  readonly attempt: number
  readonly workerId?: string
  readonly leaseExpiresAt?: string
  readonly lastHeartbeatAt?: string
  readonly active: boolean
  readonly progress?: {
    readonly message?: string
    readonly current?: number
    readonly total?: number
    readonly percent?: number
    readonly updatedAt: string
  }
}

export interface DashboardRetryPolicy {
  readonly maxAttempts: number
  readonly delayMs: number
  readonly backoff: 'fixed' | 'exponential'
}

export interface DashboardAttemptSummary {
  readonly attempt: number
  readonly state: DashboardJobState
  readonly startedAt?: string
  readonly settledAt?: string
  readonly workerId?: string
  readonly failureKind?: 'expected' | 'defect' | 'interrupted'
  readonly failureMessage?: string
}

export interface DashboardQueueGroup {
  readonly id: string
  readonly queueName: string
  readonly jobName: string
  readonly paused: boolean
  readonly counts: DashboardCounts
  readonly nextRunAt?: string
  readonly oldestQueuedAt?: string
  readonly runningJobs: readonly DashboardRunningJob[]
}

export interface DashboardJobSummary {
  readonly jobId: string
  readonly queueName: string
  readonly jobName: string
  readonly state: DashboardJobState
  readonly priority: number
  readonly attempt: number
  readonly maxAttempts: number
  readonly enqueuedAt: string
  readonly runAt: string
  readonly idempotencyKey?: string
  readonly workerId?: string
  readonly leaseExpiresAt?: string
  readonly lastHeartbeatAt?: string
  readonly progressPercent?: number
  readonly failureKind?: 'expected' | 'defect' | 'interrupted'
  readonly failureMessage?: string
  readonly payloadPreview?: string
  readonly retryPolicy: DashboardRetryPolicy
  readonly attempts: readonly DashboardAttemptSummary[]
}

export interface DashboardFailureGroup {
  readonly id: string
  readonly jobName: string
  readonly queueName: string
  readonly kind: 'expected' | 'defect' | 'interrupted'
  readonly message: string
  readonly count: number
  readonly firstSeenAt: string
  readonly lastSeenAt: string
  readonly latestJobIds: readonly string[]
}

export interface DashboardWorkerSummary {
  readonly workerId: string
  readonly activeJobs: number
  readonly expiredClaims: number
  readonly queueNames: readonly string[]
  readonly lastHeartbeatAt?: string
  readonly averageProgress?: number
}

export interface DashboardOpsStatus {
  readonly mode: 'demo' | 'postgres'
  readonly readOnly: boolean
  readonly schemaStatus: 'ok' | 'warning' | 'unknown'
  readonly migrationVersion: number
  readonly latestKnownMigrationVersion: number
  /**
   * Demo worker-harness toggle state; absent when the source cannot observe
   * worker processes, such as PostgreSQL mode.
   */
  readonly workerRunning?: boolean
  readonly capabilities: DashboardControlCapabilities
  readonly lastPrune?: {
    readonly completed: number
    readonly failed: number
    readonly prunedAt: string
  }
  readonly notes: readonly string[]
}

export interface DashboardControlCapabilities {
  readonly pauseResume: boolean
  readonly replay: boolean
  readonly deleteTerminal: boolean
  readonly prune: boolean
  readonly enqueueBurst: boolean
  readonly injectFailures: boolean
  readonly longRunningJob: boolean
  readonly workerToggle: boolean
  readonly reset: boolean
}

export interface DashboardControlResult {
  readonly ok: boolean
  readonly message: string
  readonly snapshot: DashboardSnapshot
}

export interface DashboardThroughput {
  /** Trailing window the counts cover, in seconds. */
  readonly windowSeconds: number
  /** Jobs that completed within the window. */
  readonly completed: number
  /** Jobs that failed within the window. */
  readonly failed: number
}

export interface DashboardSnapshot {
  readonly inspectedAt: string
  readonly totals: DashboardCounts
  readonly pausedQueues: readonly string[]
  readonly queueGroups: readonly DashboardQueueGroup[]
  readonly jobs: readonly DashboardJobSummary[]
  readonly failureGroups: readonly DashboardFailureGroup[]
  readonly workers: readonly DashboardWorkerSummary[]
  readonly throughput: DashboardThroughput
  readonly ops: DashboardOpsStatus
}

export const emptyDashboardThroughput = (windowSeconds = 60): DashboardThroughput => ({
  windowSeconds,
  completed: 0,
  failed: 0,
})

export const emptyDashboardCounts = (): DashboardCounts => ({
  backlog: 0,
  queued: 0,
  due: 0,
  delayed: 0,
  running: 0,
  activeRunning: 0,
  expiredRunning: 0,
  completed: 0,
  failed: 0,
  terminal: 0,
  total: 0,
})

export const addCounts = (left: DashboardCounts, right: DashboardCounts): DashboardCounts => ({
  backlog: left.backlog + right.backlog,
  queued: left.queued + right.queued,
  due: left.due + right.due,
  delayed: left.delayed + right.delayed,
  running: left.running + right.running,
  activeRunning: left.activeRunning + right.activeRunning,
  expiredRunning: left.expiredRunning + right.expiredRunning,
  completed: left.completed + right.completed,
  failed: left.failed + right.failed,
  terminal: left.terminal + right.terminal,
  total: left.total + right.total,
})
