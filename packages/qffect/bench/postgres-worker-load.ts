import * as Pg from '@effect/sql-pg/PgClient'
import { mkdir, writeFile } from 'node:fs/promises'
import { Array as Arr, Effect, Layer, ManagedRuntime, Redacted, Schema, Stream } from 'effect'
import {
  Qffect,
  defineHandler,
  defineJob,
  defineQueue,
  type EnqueueAllEntry,
  type QueueSnapshotCounts,
  type WorkerEvent,
} from 'qffect'
import { QffectStoragePostgres } from 'qffect/postgres'

const defaultDatabaseUrl = 'postgres://qffect:qffect@localhost:55432/qffect_test'

interface RuntimeInfo {
  readonly name: 'bun' | 'node'
  readonly version: string
}

const bunVersion = (process.versions as NodeJS.ProcessVersions & { readonly bun?: string }).bun
const runtime: RuntimeInfo = bunVersion
  ? { name: 'bun', version: bunVersion }
  : { name: 'node', version: process.versions.node }

const envString = (name: string, fallback: string): string => {
  const raw = process.env[name]
  return raw === undefined || raw === '' ? fallback : raw
}

const envPositiveInt = (name: string, fallback: number): number => {
  const raw = process.env[name]
  if (raw === undefined || raw === '') {
    return fallback
  }
  const value = Number(raw)
  if (!Number.isInteger(value) || value <= 0) {
    throw new Error(`${name} must be a positive integer, got ${raw}`)
  }
  return value
}

const databaseUrl = envString(
  'QFFECT_POSTGRES_LOAD_DATABASE_URL',
  envString('QFFECT_POSTGRES_BENCH_DATABASE_URL', envString('QFFECT_POSTGRES_TEST_DATABASE_URL', defaultDatabaseUrl)),
)
const jobCount = envPositiveInt('QFFECT_POSTGRES_LOAD_JOBS', 10_000)
const workerConcurrency = envPositiveInt('QFFECT_POSTGRES_LOAD_CONCURRENCY', 64)
const queueConcurrency = envPositiveInt('QFFECT_POSTGRES_LOAD_QUEUE_CONCURRENCY', workerConcurrency)
const enqueueBatchSize = envPositiveInt('QFFECT_POSTGRES_LOAD_BATCH_SIZE', 500)
const payloadBytes = envPositiveInt('QFFECT_POSTGRES_LOAD_PAYLOAD_BYTES', 256)
const maxConnections = envPositiveInt('QFFECT_POSTGRES_LOAD_DB_CONNECTIONS', 16)
const timeoutSeconds = envPositiveInt('QFFECT_POSTGRES_LOAD_TIMEOUT_SECONDS', 120)

const redactedUrl = (url: string): string => {
  try {
    const parsed = new URL(url)
    parsed.password = parsed.password === '' ? '' : '***'
    return parsed.toString()
  } catch {
    return '<unparseable database url>'
  }
}

const payloadSeed = 'x'.repeat(16 * 1024)
const payloadOfBytes = (bytes: number): string =>
  bytes <= payloadSeed.length
    ? payloadSeed.slice(0, bytes)
    : payloadSeed.repeat(Math.ceil(bytes / payloadSeed.length)).slice(0, bytes)

const nonEmpty = <A>(values: readonly A[]): Arr.NonEmptyReadonlyArray<A> => values as Arr.NonEmptyReadonlyArray<A>

const LoadQueue = defineQueue({ name: 'bench-postgres-worker-load', concurrency: queueConcurrency })
const LoadInput = Schema.Struct({
  index: Schema.Number,
  payload: Schema.String,
})
const LoadJob = defineJob({
  name: 'bench.postgres.worker.load',
  queue: LoadQueue,
  input: LoadInput,
})
const NoopHandler = defineHandler(LoadJob, () => Effect.void)

const pgLayer = Pg.layer({
  url: Redacted.make(databaseUrl),
  maxConnections,
  applicationName: `qffect-postgres-load-${runtime.name}`,
})
const storageLayer = QffectStoragePostgres.layer({ runMigrations: true }).pipe(Layer.provide(pgLayer))
const appLayer = Qffect.layer({ jobs: [LoadJob], queues: [LoadQueue] }).pipe(Layer.provide(storageLayer))
const qffectRuntime = ManagedRuntime.make(Layer.mergeAll(pgLayer, appLayer))

type RuntimeRequirements = ManagedRuntime.ManagedRuntime.Services<typeof qffectRuntime>

const runEffect = <A, E>(effect: Effect.Effect<A, E, RuntimeRequirements>): Promise<A> =>
  qffectRuntime.runPromise(effect)

const resetDatabase = Effect.gen(function* () {
  yield* QffectStoragePostgres.migrate()
  const pg = yield* Pg.PgClient
  yield* pg`truncate table qffect_jobs`
  yield* pg`truncate table qffect_queues`
})

const enqueueJobs = Effect.gen(function* () {
  const qffect = yield* Qffect
  const payload = payloadOfBytes(payloadBytes)
  let enqueued = 0
  let idempotent = 0
  let batches = 0

  for (let offset = 0; offset < jobCount; offset += enqueueBatchSize) {
    const size = Math.min(enqueueBatchSize, jobCount - offset)
    const entries = nonEmpty(
      Array.from(
        { length: size },
        (_, index): EnqueueAllEntry<typeof LoadInput.Type> => ({
          input: { index: offset + index, payload },
        }),
      ),
    )
    const results = yield* qffect.enqueueAll(LoadJob, entries)
    batches += 1
    for (const result of results) {
      if (result.outcome === 'enqueued') {
        enqueued += 1
      } else {
        idempotent += 1
      }
    }
  }

  return { batches, enqueued, idempotent }
})

interface EventMetrics {
  events: number
  claimed: number
  started: number
  completed: number
  failed: number
  retrying: number
  lost: number
  idle: number
  pruned: number
}

const emptyEventMetrics = (): EventMetrics => ({
  events: 0,
  claimed: 0,
  started: 0,
  completed: 0,
  failed: 0,
  retrying: 0,
  lost: 0,
  idle: 0,
  pruned: 0,
})

const countEvent = (metrics: EventMetrics, event: WorkerEvent): EventMetrics => {
  metrics.events += 1
  switch (event.type) {
    case 'job.claimed':
      metrics.claimed += 1
      break
    case 'job.started':
      metrics.started += 1
      break
    case 'job.completed':
      metrics.completed += 1
      break
    case 'job.failed':
      metrics.failed += 1
      break
    case 'job.retrying':
      metrics.retrying += 1
      break
    case 'job.lost':
      metrics.lost += 1
      break
    case 'worker.idle':
      metrics.idle += 1
      break
    case 'worker.pruned':
      metrics.pruned += 1
      break
  }
  return metrics
}

const drainJobs = Effect.gen(function* () {
  const qffect = yield* Qffect
  let seenCompleted = 0

  return yield* qffect
    .processJobs({
      concurrency: workerConcurrency,
      workerId: `qffect-postgres-load-${runtime.name}`,
      handlers: [NoopHandler],
    })
    .pipe(
      Stream.takeUntil((event) => {
        if (event.type === 'job.completed') {
          seenCompleted += 1
        }
        return seenCompleted >= jobCount
      }),
      Stream.runFold(emptyEventMetrics, countEvent),
      Effect.timeoutOrElse({
        duration: `${timeoutSeconds} seconds`,
        orElse: () =>
          Effect.fail(new Error(`Timed out after ${timeoutSeconds}s waiting for ${jobCount} completed jobs`)),
      }),
    )
})

const inspectFinalSnapshot = Effect.gen(function* () {
  const qffect = yield* Qffect
  return yield* qffect.inspectQueues({
    queueNames: [LoadQueue.name],
    jobNames: [LoadJob.name],
  })
})

interface Measurement<A> {
  readonly label: string
  readonly millis: number
  readonly value: A
}

const measured = async <A, E>(
  label: string,
  effect: Effect.Effect<A, E, RuntimeRequirements>,
): Promise<Measurement<A>> => {
  const started = performance.now()
  const value = await runEffect(effect)
  return {
    label,
    millis: performance.now() - started,
    value,
  }
}

const rate = (count: number, millis: number): number => Math.round((count / millis) * 100_000) / 100
const roundMillis = (millis: number): number => Math.round(millis * 100) / 100

interface LoadSummary {
  readonly runtime: RuntimeInfo
  readonly databaseUrl: string
  readonly options: {
    readonly jobs: number
    readonly workerConcurrency: number
    readonly queueConcurrency: number
    readonly enqueueBatchSize: number
    readonly payloadBytes: number
    readonly maxConnections: number
    readonly timeoutSeconds: number
  }
  readonly timings: {
    readonly resetMillis: number
    readonly enqueueMillis: number
    readonly drainMillis: number
    readonly workMillis: number
  }
  readonly rates: {
    readonly enqueueJobsPerSecond: number
    readonly drainJobsPerSecond: number
    readonly workJobsPerSecond: number
  }
  readonly enqueue: {
    readonly batches: number
    readonly enqueued: number
    readonly idempotent: number
  }
  readonly events: EventMetrics
  readonly finalCounts: QueueSnapshotCounts
}

const printSummary = (summary: LoadSummary): void => {
  console.log(`qffect postgres worker load (${summary.runtime.name} ${summary.runtime.version})`)
  console.log(`database: ${summary.databaseUrl}`)
  console.log(
    `jobs=${summary.options.jobs} workerConcurrency=${summary.options.workerConcurrency} queueConcurrency=${summary.options.queueConcurrency} pool=${summary.options.maxConnections} batch=${summary.options.enqueueBatchSize} payloadBytes=${summary.options.payloadBytes}`,
  )
  console.log(
    `enqueue: ${summary.timings.enqueueMillis}ms (${summary.rates.enqueueJobsPerSecond} jobs/s, ${summary.enqueue.batches} batches)`,
  )
  console.log(
    `drain:   ${summary.timings.drainMillis}ms (${summary.rates.drainJobsPerSecond} jobs/s, ${summary.events.events} events)`,
  )
  console.log(`work:    ${summary.timings.workMillis}ms (${summary.rates.workJobsPerSecond} jobs/s enqueue+drain)`)
  console.log(`final:   ${JSON.stringify(summary.finalCounts)}`)
}

const writeSummary = async (summary: LoadSummary): Promise<URL> => {
  const resultName = [
    'qffect-postgres-load',
    summary.runtime.name,
    `${summary.options.jobs}j`,
    `${summary.options.workerConcurrency}c`,
    `${summary.options.maxConnections}p`,
    `${summary.options.payloadBytes}b`,
  ].join('-')
  const resultUrl = new URL(`../../../bench-results/${resultName}.json`, import.meta.url)
  await mkdir(new URL('.', resultUrl), { recursive: true })
  await writeFile(resultUrl, `${JSON.stringify(summary, null, 2)}\n`)
  return resultUrl
}

try {
  const reset = await measured('reset', resetDatabase)
  const enqueue = await measured('enqueue', enqueueJobs)
  const drain = await measured('drain', drainJobs)
  const snapshot = await runEffect(inspectFinalSnapshot)
  const finalCounts = snapshot.totals

  if (enqueue.value.enqueued !== jobCount) {
    throw new Error(`Expected ${jobCount} enqueued jobs, got ${enqueue.value.enqueued}`)
  }
  if (drain.value.completed !== jobCount) {
    throw new Error(`Expected ${jobCount} completed jobs, got ${drain.value.completed}`)
  }
  if (
    finalCounts.completed !== jobCount ||
    finalCounts.queued !== 0 ||
    finalCounts.running !== 0 ||
    finalCounts.failed !== 0
  ) {
    throw new Error(`Unexpected final queue snapshot: ${JSON.stringify(finalCounts)}`)
  }

  const workMillis = enqueue.millis + drain.millis
  const summary: LoadSummary = {
    runtime,
    databaseUrl: redactedUrl(databaseUrl),
    options: {
      jobs: jobCount,
      workerConcurrency,
      queueConcurrency,
      enqueueBatchSize,
      payloadBytes,
      maxConnections,
      timeoutSeconds,
    },
    timings: {
      resetMillis: roundMillis(reset.millis),
      enqueueMillis: roundMillis(enqueue.millis),
      drainMillis: roundMillis(drain.millis),
      workMillis: roundMillis(workMillis),
    },
    rates: {
      enqueueJobsPerSecond: rate(jobCount, enqueue.millis),
      drainJobsPerSecond: rate(jobCount, drain.millis),
      workJobsPerSecond: rate(jobCount, workMillis),
    },
    enqueue: enqueue.value,
    events: drain.value,
    finalCounts,
  }

  printSummary(summary)
  const resultUrl = await writeSummary(summary)
  console.log(`wrote ${resultUrl.pathname}`)
} finally {
  await qffectRuntime.dispose()
}
