import { Effect } from 'effect'
import {
  addCounts,
  emptyDashboardCounts,
  type DashboardAttemptSummary,
  type DashboardControlResult,
  type DashboardCounts,
  type DashboardFailureGroup,
  type DashboardJobState,
  type DashboardJobSummary,
  type DashboardQueueGroup,
  type DashboardRetryPolicy,
  type DashboardRunningJob,
  type DashboardSnapshot,
  type DashboardThroughput,
  type DashboardWorkerSummary,
} from '../domain'

const baseTimeMs = Date.UTC(2026, 5, 15, 8, 30, 0)
const initialTotalJobs = 2_400
const longRunningJobId = 'demo_long_running'

// Live simulation cadence. A tick only advances when at least `tickIntervalMs`
// of wall clock has passed since the last one, so the demo comes alive under the
// dashboard's polling but stays static across the sub-millisecond calls a test
// makes, keeping deterministic assertions intact.
const tickIntervalMs = 1_000
const throughputWindowSeconds = 60
const settlementsPerTick = 16
const claimsPerTick = 16
const recyclePerTick = 24
const queuedRefillThreshold = 64

const jobContracts = [
  { queueName: 'ingest', jobName: 'pdf.download' },
  { queueName: 'ingest', jobName: 'html.extract' },
  { queueName: 'embed', jobName: 'chunk.embed' },
  { queueName: 'embed', jobName: 'vector.upsert' },
  { queueName: 'mail', jobName: 'email.send' },
  { queueName: 'maintenance', jobName: 'index.compact' },
] as const

interface DemoSettlement {
  readonly at: number
  readonly kind: 'completed' | 'failed'
}

interface DemoState {
  readonly pausedQueues: Set<string>
  jobs: DashboardJobSummary[]
  workerRunning: boolean
  sequence: number
  longRunningStartedAt?: number
  lastTickAt: number
  settlements: DemoSettlement[]
  lastPrune?: {
    readonly completed: number
    readonly failed: number
    readonly prunedAt: string
  }
}

const isoAt = (offsetMs: number): string => new Date(baseTimeMs + offsetMs).toISOString()

const isoFromMs = (value: number): string => new Date(value).toISOString()

const retryPolicyFor = (index: number): DashboardRetryPolicy => ({
  maxAttempts: 3,
  delayMs: index % 5 === 0 ? 5_000 : 1_000,
  backoff: index % 5 === 0 ? 'exponential' : 'fixed',
})

const stateFor = (index: number): DashboardJobState => {
  if (index % 23 === 0) {
    return 'running'
  }
  if (index % 10 === 0) {
    return 'failed'
  }
  if (index % 6 === 0) {
    return 'completed'
  }
  return 'queued'
}

const failureFor = (index: number): Pick<DashboardJobSummary, 'failureKind' | 'failureMessage'> => {
  if (index % 40 === 0) {
    return { failureKind: 'defect', failureMessage: 'Provider response was not valid JSON' }
  }
  if (index % 15 === 0) {
    return { failureKind: 'interrupted', failureMessage: 'Lease expired before the job settled' }
  }
  return { failureKind: 'expected', failureMessage: 'Upstream returned a retryable 503' }
}

const attemptsFor = (job: Omit<DashboardJobSummary, 'attempts'>): readonly DashboardAttemptSummary[] => {
  if (job.state === 'queued') {
    return []
  }

  const settledAt = job.state === 'running' ? undefined : job.runAt
  return Array.from(
    { length: job.attempt },
    (_, attemptIndex): DashboardAttemptSummary => ({
      attempt: attemptIndex + 1,
      state: attemptIndex + 1 === job.attempt ? job.state : 'failed',
      startedAt: isoAt(-attemptIndex * 3_000 - Number(job.jobId.replace(/\D/g, '').slice(-3) || 0) * 100),
      settledAt,
      workerId: job.workerId,
      failureKind: attemptIndex + 1 === job.attempt ? job.failureKind : 'expected',
      failureMessage: attemptIndex + 1 === job.attempt ? job.failureMessage : 'Retryable upstream response',
    }),
  )
}

const withAttempts = (job: Omit<DashboardJobSummary, 'attempts'>): DashboardJobSummary => ({
  ...job,
  attempts: attemptsFor(job),
})

const makeJob = (index: number): DashboardJobSummary => {
  const contract = jobContracts[index % jobContracts.length]!
  const state = stateFor(index)
  const attempt = state === 'failed' ? 3 : (index % 3) + 1
  const progressPercent = state === 'running' ? 12 + ((index * 7) % 84) : undefined
  const failure = state === 'failed' ? failureFor(index) : {}
  const workerId = state === 'running' ? `worker-${index % 5}` : undefined
  const leaseExpiresAt =
    state === 'running' ? isoAt(Number(index.toString().slice(-2)) % 11 === 0 ? -15_000 : 30_000) : undefined
  return withAttempts({
    jobId: `demo_${index.toString().padStart(5, '0')}`,
    queueName: contract.queueName,
    jobName: contract.jobName,
    state,
    priority: index % 37 === 0 ? -5 : index % 41 === 0 ? 5 : 0,
    attempt,
    maxAttempts: 3,
    enqueuedAt: isoAt(-index * 1_200),
    runAt: isoAt(state === 'queued' && index % 4 === 0 ? index * 1_000 : -index * 250),
    idempotencyKey: index % 9 === 0 ? `${contract.jobName}:${index}` : undefined,
    workerId,
    leaseExpiresAt,
    lastHeartbeatAt: state === 'running' ? isoAt(-2_000 - Number(index.toString().slice(-2)) * 250) : undefined,
    progressPercent,
    payloadPreview: JSON.stringify({
      source: 'demo',
      queue: contract.queueName,
      job: contract.jobName,
      index,
    }),
    retryPolicy: retryPolicyFor(index),
    ...failure,
  })
}

const makeInitialJobs = (): DashboardJobSummary[] =>
  Array.from({ length: initialTotalJobs }, (_, index) => makeJob(index))

const createInitialState = (): DemoState => ({
  pausedQueues: new Set(['embed']),
  jobs: makeInitialJobs(),
  workerRunning: true,
  sequence: initialTotalJobs,
  lastTickAt: Date.now(),
  settlements: [],
  lastPrune: {
    completed: 120,
    failed: 12,
    prunedAt: isoAt(-60_000),
  },
})

let demoState = createInitialState()

const terminalStates = new Set<DashboardJobState>(['completed', 'failed'])

const isTerminal = (job: DashboardJobSummary): boolean => terminalStates.has(job.state)

const isExpiredRunning = (job: DashboardJobSummary, now: string): boolean =>
  job.state === 'running' && job.leaseExpiresAt !== undefined && job.leaseExpiresAt <= now

const countsForJobs = (jobs: readonly DashboardJobSummary[], now: string): DashboardCounts => {
  let counts = emptyDashboardCounts()
  for (const job of jobs) {
    const due = job.state === 'queued' && job.runAt <= now
    const delayed = job.state === 'queued' && job.runAt > now
    const expired = isExpiredRunning(job, now)
    counts = addCounts(counts, {
      backlog: job.state === 'queued' || expired ? 1 : 0,
      queued: job.state === 'queued' ? 1 : 0,
      due: due ? 1 : 0,
      delayed: delayed ? 1 : 0,
      running: job.state === 'running' ? 1 : 0,
      activeRunning: job.state === 'running' && !expired ? 1 : 0,
      expiredRunning: expired ? 1 : 0,
      completed: job.state === 'completed' ? 1 : 0,
      failed: job.state === 'failed' ? 1 : 0,
      terminal: isTerminal(job) ? 1 : 0,
      total: 1,
    })
  }
  return counts
}

const runningSnapshot = (job: DashboardJobSummary, now: string): DashboardRunningJob => ({
  jobId: job.jobId,
  queueName: job.queueName,
  jobName: job.jobName,
  attempt: job.attempt,
  workerId: job.workerId,
  leaseExpiresAt: job.leaseExpiresAt,
  lastHeartbeatAt: job.lastHeartbeatAt,
  active: !isExpiredRunning(job, now),
  progress:
    job.progressPercent === undefined
      ? undefined
      : {
          message: job.jobId === longRunningJobId ? 'long-running demo job' : 'processing',
          current: job.progressPercent,
          total: 100,
          percent: job.progressPercent,
          updatedAt: job.lastHeartbeatAt ?? now,
        },
})

const makeQueueGroups = (
  jobs: readonly DashboardJobSummary[],
  now: string,
  pausedQueues: ReadonlySet<string>,
): readonly DashboardQueueGroup[] => {
  const grouped = new Map<string, DashboardJobSummary[]>()
  for (const job of jobs) {
    const key = `${job.queueName}\0${job.jobName}`
    grouped.set(key, [...(grouped.get(key) ?? []), job])
  }

  return [...grouped.entries()]
    .map(([id, groupJobs]): DashboardQueueGroup => {
      const first = groupJobs[0]!
      const queuedJobs = groupJobs.filter((job) => job.state === 'queued')
      return {
        id,
        queueName: first.queueName,
        jobName: first.jobName,
        paused: pausedQueues.has(first.queueName),
        counts: countsForJobs(groupJobs, now),
        nextRunAt: queuedJobs.map((job) => job.runAt).toSorted()[0],
        oldestQueuedAt: queuedJobs.map((job) => job.enqueuedAt).toSorted()[0],
        runningJobs: groupJobs.filter((job) => job.state === 'running').map((job) => runningSnapshot(job, now)),
      }
    })
    .toSorted(
      (left, right) => left.queueName.localeCompare(right.queueName) || left.jobName.localeCompare(right.jobName),
    )
}

const makeFailureGroups = (jobs: readonly DashboardJobSummary[]): readonly DashboardFailureGroup[] => {
  const failed = jobs.filter((job) => job.state === 'failed')
  const groups = new Map<string, DashboardJobSummary[]>()
  for (const job of failed) {
    const key = `${job.queueName}\0${job.jobName}\0${job.failureKind}\0${job.failureMessage}`
    groups.set(key, [...(groups.get(key) ?? []), job])
  }

  return [...groups.entries()]
    .map(([id, groupJobs]): DashboardFailureGroup => {
      const first = groupJobs[0]!
      const seen = groupJobs.map((job) => job.runAt).toSorted()
      return {
        id,
        queueName: first.queueName,
        jobName: first.jobName,
        kind: first.failureKind ?? 'expected',
        message: first.failureMessage ?? 'Unknown failure',
        count: groupJobs.length,
        firstSeenAt: seen[0]!,
        lastSeenAt: seen.at(-1)!,
        latestJobIds: groupJobs
          .slice(-5)
          .map((job) => job.jobId)
          .toReversed(),
      }
    })
    .toSorted((left, right) => right.count - left.count)
}

const makeWorkers = (jobs: readonly DashboardJobSummary[], now: string): readonly DashboardWorkerSummary[] => {
  const running = jobs.filter((job) => job.state === 'running')
  const workers = new Map<string, DashboardJobSummary[]>()
  for (const job of running) {
    const workerId = job.workerId ?? 'unknown'
    workers.set(workerId, [...(workers.get(workerId) ?? []), job])
  }

  return [...workers.entries()]
    .map(([workerId, workerJobs]): DashboardWorkerSummary => {
      const progressValues = workerJobs.flatMap((job) =>
        job.progressPercent === undefined ? [] : [job.progressPercent],
      )
      return {
        workerId,
        activeJobs: workerJobs.length,
        expiredClaims: workerJobs.filter((job) => isExpiredRunning(job, now)).length,
        queueNames: [...new Set(workerJobs.map((job) => job.queueName))].toSorted(),
        lastHeartbeatAt: workerJobs
          .map((job) => job.lastHeartbeatAt)
          .filter((value): value is string => value !== undefined)
          .toSorted()
          .at(-1),
        averageProgress:
          progressValues.length === 0
            ? undefined
            : Math.round(progressValues.reduce((sum, value) => sum + value, 0) / progressValues.length),
      }
    })
    .toSorted((left, right) => left.workerId.localeCompare(right.workerId))
}

const materializeLongRunningJob = (nowMs: number): void => {
  const startedAt = demoState.longRunningStartedAt
  if (startedAt === undefined) {
    return
  }

  const percent = Effect.runSync(Effect.sync(() => Math.min(100, Math.floor((nowMs - startedAt) / 100))))
  demoState.jobs = demoState.jobs.map((job) => {
    if (job.jobId !== longRunningJobId) {
      return job
    }

    if (percent >= 100) {
      return withAttempts({
        ...job,
        state: 'completed',
        workerId: undefined,
        leaseExpiresAt: undefined,
        lastHeartbeatAt: isoFromMs(nowMs),
        progressPercent: 100,
        runAt: isoFromMs(nowMs),
        failureKind: undefined,
        failureMessage: undefined,
      })
    }

    return withAttempts({
      ...job,
      state: 'running',
      workerId: 'worker-live',
      leaseExpiresAt: isoFromMs(nowMs + 30_000),
      lastHeartbeatAt: isoFromMs(nowMs),
      progressPercent: percent,
    })
  })

  if (percent >= 100) {
    demoState.longRunningStartedAt = undefined
  }
}

// Advance the simulation by one bounded tick when enough wall clock has passed:
// finish running work that is far enough along, refill the queue from completed
// records when it runs low, and claim due work into running. Deterministic given
// a clock and never resizes the job set, so totals stay stable.
const advanceDemoClock = (nowMs: number): void => {
  if (nowMs - demoState.lastTickAt < tickIntervalMs) {
    return
  }
  demoState.lastTickAt = nowMs

  const cutoffMs = nowMs - throughputWindowSeconds * 1_000
  demoState.settlements = demoState.settlements.filter((settlement) => settlement.at > cutoffMs)

  if (!demoState.workerRunning) {
    return
  }

  let settled = 0
  demoState.jobs = demoState.jobs.map((job) => {
    if (job.state !== 'running' || job.jobId === longRunningJobId) {
      return job
    }
    const progress = job.progressPercent ?? 0
    if (progress < 90) {
      return withAttempts({ ...job, progressPercent: Math.min(95, progress + 25), lastHeartbeatAt: isoFromMs(nowMs) })
    }
    if (settled >= settlementsPerTick) {
      return job
    }
    settled += 1
    if (settled % 8 === 0) {
      demoState.settlements.push({ at: nowMs, kind: 'failed' })
      return withAttempts({
        ...job,
        state: 'failed',
        attempt: job.maxAttempts,
        runAt: isoFromMs(nowMs),
        workerId: undefined,
        leaseExpiresAt: undefined,
        lastHeartbeatAt: undefined,
        progressPercent: undefined,
        failureKind: 'expected',
        failureMessage: 'Simulated processing failure',
      })
    }
    demoState.settlements.push({ at: nowMs, kind: 'completed' })
    return withAttempts({
      ...job,
      state: 'completed',
      runAt: isoFromMs(nowMs),
      workerId: undefined,
      leaseExpiresAt: undefined,
      lastHeartbeatAt: undefined,
      progressPercent: 100,
      failureKind: undefined,
      failureMessage: undefined,
    })
  })

  const queuedCount = demoState.jobs.reduce((count, job) => (job.state === 'queued' ? count + 1 : count), 0)
  if (queuedCount < queuedRefillThreshold) {
    let recycled = 0
    demoState.jobs = demoState.jobs.map((job) => {
      if (recycled >= recyclePerTick || job.state !== 'completed') {
        return job
      }
      recycled += 1
      return withAttempts({
        ...job,
        state: 'queued',
        attempt: 1,
        enqueuedAt: isoFromMs(nowMs),
        runAt: isoFromMs(nowMs),
        workerId: undefined,
        leaseExpiresAt: undefined,
        lastHeartbeatAt: undefined,
        progressPercent: undefined,
        failureKind: undefined,
        failureMessage: undefined,
      })
    })
  }

  let claimed = 0
  demoState.jobs = demoState.jobs.map((job) => {
    if (claimed >= claimsPerTick || job.state !== 'queued' || demoState.pausedQueues.has(job.queueName)) {
      return job
    }
    claimed += 1
    return withAttempts({
      ...job,
      state: 'running',
      workerId: `worker-${claimed % 5}`,
      leaseExpiresAt: isoFromMs(nowMs + 30_000),
      lastHeartbeatAt: isoFromMs(nowMs),
      progressPercent: 5 + (claimed % 70),
    })
  })
}

const demoThroughput = (nowMs: number): DashboardThroughput => {
  const cutoffMs = nowMs - throughputWindowSeconds * 1_000
  let completed = 0
  let failed = 0
  for (const settlement of demoState.settlements) {
    if (settlement.at <= cutoffMs) {
      continue
    }
    if (settlement.kind === 'completed') {
      completed += 1
    } else {
      failed += 1
    }
  }
  return { windowSeconds: throughputWindowSeconds, completed, failed }
}

export const readDemoSnapshot = (): DashboardSnapshot => {
  const nowMs = Date.now()
  materializeLongRunningJob(nowMs)
  advanceDemoClock(nowMs)
  const inspectedAt = isoFromMs(nowMs)
  const jobs = demoState.jobs.toSorted((left, right) => right.enqueuedAt.localeCompare(left.enqueuedAt))
  const queueGroups = makeQueueGroups(jobs, inspectedAt, demoState.pausedQueues)
  return {
    inspectedAt,
    totals: countsForJobs(jobs, inspectedAt),
    pausedQueues: [...demoState.pausedQueues].toSorted(),
    queueGroups,
    jobs,
    failureGroups: makeFailureGroups(jobs),
    workers: makeWorkers(jobs, inspectedAt),
    throughput: demoThroughput(nowMs),
    ops: {
      mode: 'demo',
      readOnly: false,
      schemaStatus: 'ok',
      migrationVersion: 8,
      latestKnownMigrationVersion: 8,
      workerRunning: demoState.workerRunning,
      capabilities: {
        pauseResume: true,
        replay: true,
        deleteTerminal: true,
        prune: true,
        enqueueBurst: true,
        injectFailures: true,
        longRunningJob: true,
        workerToggle: true,
        reset: true,
      },
      lastPrune: demoState.lastPrune,
      notes: [
        'Demo data is deterministic and sized to exercise large tables.',
        'Pause stops new claims only; running jobs stay visible until they settle.',
        'PostgreSQL mode will reuse the same dashboard DTOs.',
      ],
    },
  }
}

const result = (message: string, ok = true): DashboardControlResult => ({
  ok,
  message,
  snapshot: readDemoSnapshot(),
})

const hasQueue = (queueName: string): boolean => demoState.jobs.some((job) => job.queueName === queueName)

export const setDemoQueuePaused = (queueName: string, paused: boolean): DashboardControlResult => {
  if (!hasQueue(queueName)) {
    return result(`Queue "${queueName}" is not present in the demo source.`, false)
  }

  if (paused) {
    demoState.pausedQueues.add(queueName)
    return result(`Paused ${queueName}. Running jobs continue to settle.`)
  }

  demoState.pausedQueues.delete(queueName)
  return result(`Resumed ${queueName}. New due claims are eligible again.`)
}

const nextContractFor = (sequence: number, queueName?: string) => {
  const contract = jobContracts[sequence % jobContracts.length]!
  if (queueName === undefined) {
    return contract
  }
  return jobContracts.find((candidate) => candidate.queueName === queueName) ?? contract
}

export const enqueueDemoBurst = (count = 250, queueName?: string): DashboardControlResult => {
  const additions = Array.from({ length: count }, (_, offset): DashboardJobSummary => {
    const sequence = demoState.sequence + offset
    const contract = nextContractFor(sequence, queueName)
    const now = Date.now()
    return withAttempts({
      jobId: `demo_burst_${sequence.toString().padStart(5, '0')}`,
      queueName: contract.queueName,
      jobName: contract.jobName,
      state: 'queued',
      priority: offset % 11 === 0 ? -10 : 0,
      attempt: 1,
      maxAttempts: 3,
      enqueuedAt: isoFromMs(now + offset),
      runAt: isoFromMs(now + offset * 10),
      idempotencyKey: `burst:${sequence}`,
      payloadPreview: JSON.stringify({ source: 'burst', sequence }),
      retryPolicy: retryPolicyFor(sequence),
    })
  })

  demoState.sequence += count
  demoState.jobs = [...additions, ...demoState.jobs]
  return result(`Enqueued ${count} demo jobs.`)
}

export const replayDemoJob = (jobId: string): DashboardControlResult => {
  const original = demoState.jobs.find((job) => job.jobId === jobId)
  if (original === undefined) {
    return result(`Job "${jobId}" was not found.`, false)
  }
  if (!isTerminal(original)) {
    return result(`Job "${jobId}" is not terminal and cannot be replayed.`, false)
  }

  const sequence = demoState.sequence++
  const now = Date.now()
  const replay = withAttempts({
    ...original,
    jobId: `demo_replay_${sequence.toString().padStart(5, '0')}`,
    state: 'queued',
    attempt: 1,
    enqueuedAt: isoFromMs(now),
    runAt: isoFromMs(now),
    workerId: undefined,
    leaseExpiresAt: undefined,
    lastHeartbeatAt: undefined,
    progressPercent: undefined,
    failureKind: undefined,
    failureMessage: undefined,
    idempotencyKey: `replay:${original.jobId}:${sequence}`,
  })
  demoState.jobs = [replay, ...demoState.jobs]
  return result(`Replayed ${jobId} as ${replay.jobId}.`)
}

export const deleteDemoTerminalJob = (jobId: string): DashboardControlResult => {
  const original = demoState.jobs.find((job) => job.jobId === jobId)
  if (original === undefined) {
    return result(`Job "${jobId}" was not found.`, false)
  }
  if (!isTerminal(original)) {
    return result(`Job "${jobId}" is not terminal and cannot be deleted.`, false)
  }

  demoState.jobs = demoState.jobs.filter((job) => job.jobId !== jobId)
  return result(`Deleted terminal job ${jobId}.`)
}

export const pruneDemoTerminalRecords = (limit = 300): DashboardControlResult => {
  const terminal = demoState.jobs
    .filter(isTerminal)
    .toSorted((left, right) => left.runAt.localeCompare(right.runAt))
    .slice(0, limit)
  const terminalIds = new Set(terminal.map((job) => job.jobId))
  const completed = terminal.filter((job) => job.state === 'completed').length
  const failed = terminal.filter((job) => job.state === 'failed').length

  demoState.jobs = demoState.jobs.filter((job) => !terminalIds.has(job.jobId))
  demoState.lastPrune = {
    completed,
    failed,
    prunedAt: isoFromMs(Date.now()),
  }
  return result(`Pruned ${terminal.length} terminal records.`)
}

export const injectDemoFailures = (count = 24): DashboardControlResult => {
  let remaining = count
  demoState.jobs = demoState.jobs.map((job) => {
    if (remaining === 0 || job.state !== 'queued') {
      return job
    }
    remaining -= 1
    return withAttempts({
      ...job,
      state: 'failed',
      attempt: job.maxAttempts,
      runAt: isoFromMs(Date.now()),
      failureKind: 'expected',
      failureMessage: 'Injected demo failure',
    })
  })
  return result(`Injected ${count - remaining} failures into queued jobs.`)
}

export const startDemoLongRunningJob = (): DashboardControlResult => {
  const now = Date.now()
  demoState.longRunningStartedAt = now
  demoState.jobs = demoState.jobs.filter((job) => job.jobId !== longRunningJobId)
  demoState.jobs = [
    withAttempts({
      jobId: longRunningJobId,
      queueName: 'maintenance',
      jobName: 'demo.long-running',
      state: 'running',
      priority: -20,
      attempt: 1,
      maxAttempts: 1,
      enqueuedAt: isoFromMs(now),
      runAt: isoFromMs(now),
      workerId: 'worker-live',
      leaseExpiresAt: isoFromMs(now + 30_000),
      lastHeartbeatAt: isoFromMs(now),
      progressPercent: 0,
      payloadPreview: JSON.stringify({ source: 'long-running-demo', durationMs: 10_000 }),
      retryPolicy: { maxAttempts: 1, delayMs: 0, backoff: 'fixed' },
    }),
    ...demoState.jobs,
  ]
  return result('Started a long-running demo job.')
}

export const setDemoWorkerRunning = (workerRunning: boolean): DashboardControlResult => {
  demoState.workerRunning = workerRunning
  const now = Date.now()

  if (!workerRunning) {
    demoState.jobs = demoState.jobs.map((job) => {
      if (job.state !== 'running' || job.jobId === longRunningJobId) {
        return job
      }
      return withAttempts({
        ...job,
        state: 'queued',
        workerId: undefined,
        leaseExpiresAt: undefined,
        lastHeartbeatAt: undefined,
        progressPercent: undefined,
      })
    })
    return result('Stopped demo workers; running claims returned to queued state.')
  }

  let claimed = 0
  demoState.jobs = demoState.jobs.map((job) => {
    if (claimed >= 32 || job.state !== 'queued' || demoState.pausedQueues.has(job.queueName)) {
      return job
    }
    claimed += 1
    return withAttempts({
      ...job,
      state: 'running',
      workerId: `worker-${claimed % 5}`,
      leaseExpiresAt: isoFromMs(now + 30_000),
      lastHeartbeatAt: isoFromMs(now),
      progressPercent: 5 + (claimed % 80),
    })
  })
  return result(`Started demo workers and claimed ${claimed} jobs.`)
}

export const resetDemoSource = (): DashboardControlResult => {
  demoState = createInitialState()
  return result('Reset demo data.')
}
