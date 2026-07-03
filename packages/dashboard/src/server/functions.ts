import { createServerFn } from '@tanstack/react-start'
import { Effect, Schema } from 'effect'
import { dashboardSourceMode, isDashboardReadOnly } from '../env'
import { dashboardSource } from './source'

const NonEmptyAfterTrimString = Schema.String.check(
  Schema.makeFilter((value: string) => value.trim().length > 0 || 'must be a non-empty string after trimming'),
)

const BoundedInteger = (minimum: number, maximum: number) => Schema.Int.check(Schema.isBetween({ minimum, maximum }))

const PauseQueuePayload = Schema.Struct({
  queueName: NonEmptyAfterTrimString,
})

const ReplayJobPayload = Schema.Struct({
  jobId: NonEmptyAfterTrimString,
})

const PruneTerminalRecordsPayload = Schema.Struct({
  limit: BoundedInteger(1, 1_000).pipe(Schema.withDecodingDefaultKey(Effect.succeed(300))),
})

const EnqueueBurstPayload = Schema.Struct({
  count: BoundedInteger(1, 2_000).pipe(Schema.withDecodingDefaultKey(Effect.succeed(250))),
  queueName: Schema.optionalKey(NonEmptyAfterTrimString),
})

const InjectFailuresPayload = Schema.Struct({
  count: BoundedInteger(1, 500).pipe(Schema.withDecodingDefaultKey(Effect.succeed(24))),
})

const SetWorkerRunningPayload = Schema.Struct({
  workerRunning: Schema.Boolean,
})

// Cheap, DB-free status for the app shell: which source the server is wired to
// and whether it is read-only. Lets the sidebar tell the truth about whether the
// dashboard is reading the demo data or a real Postgres source.
export const getDashboardStatus = createServerFn({ method: 'GET' }).handler(() => {
  const mode = dashboardSourceMode()
  return {
    mode,
    readOnly: isDashboardReadOnly(mode),
  }
})

export const getDashboardSnapshot = createServerFn({ method: 'GET' }).handler(() => dashboardSource().readSnapshot())

export const pauseDashboardQueue = createServerFn({ method: 'POST' })
  .validator((data: unknown) => Schema.decodeUnknownSync(PauseQueuePayload)(data))
  .handler(({ data }) => dashboardSource().pauseQueue(data.queueName))

export const resumeDashboardQueue = createServerFn({ method: 'POST' })
  .validator((data: unknown) => Schema.decodeUnknownSync(PauseQueuePayload)(data))
  .handler(({ data }) => dashboardSource().resumeQueue(data.queueName))

export const replayDashboardJob = createServerFn({ method: 'POST' })
  .validator((data: unknown) => Schema.decodeUnknownSync(ReplayJobPayload)(data))
  .handler(({ data }) => dashboardSource().replayJob(data.jobId))

export const deleteDashboardTerminalJob = createServerFn({ method: 'POST' })
  .validator((data: unknown) => Schema.decodeUnknownSync(ReplayJobPayload)(data))
  .handler(({ data }) => dashboardSource().deleteTerminalJob(data.jobId))

export const pruneDashboardTerminalRecords = createServerFn({ method: 'POST' })
  .validator((data: unknown) => Schema.decodeUnknownSync(PruneTerminalRecordsPayload)(data))
  .handler(({ data }) => dashboardSource().pruneTerminalRecords(data.limit))

export const enqueueDashboardBurst = createServerFn({ method: 'POST' })
  .validator((data: unknown) => Schema.decodeUnknownSync(EnqueueBurstPayload)(data))
  .handler(({ data }) => dashboardSource().enqueueBurst(data.count, data.queueName))

export const injectDashboardFailures = createServerFn({ method: 'POST' })
  .validator((data: unknown) => Schema.decodeUnknownSync(InjectFailuresPayload)(data))
  .handler(({ data }) => dashboardSource().injectFailures(data.count))

export const startDashboardLongRunningJob = createServerFn({ method: 'POST' }).handler(() =>
  dashboardSource().startLongRunningJob(),
)

export const setDashboardWorkerRunning = createServerFn({ method: 'POST' })
  .validator((data: unknown) => Schema.decodeUnknownSync(SetWorkerRunningPayload)(data))
  .handler(({ data }) => dashboardSource().setWorkerRunning(data.workerRunning))

export const resetDashboardDemoData = createServerFn({ method: 'POST' }).handler(() => dashboardSource().reset())
