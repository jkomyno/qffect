import * as Pg from '@effect/sql-pg/PgClient'
import { afterAll, bench, describe } from 'vitest'
import { DateTime, Effect, Layer, ManagedRuntime, Redacted } from 'effect'
import type { SqlClient } from 'effect/unstable/sql/SqlClient'
import { QffectStorage, type QueueDefinition } from 'src'
import { QffectStoragePostgres } from 'src/postgres'
import { benchOptions, claimRequest, fixedNow, leaseExpiresAt } from './fixtures'
import { withBenchThreshold } from './thresholds'

const viteEnv = (import.meta as ImportMeta & { readonly env?: Record<string, string | undefined> }).env ?? {}
const databaseUrl =
  process.env['QFFECT_POSTGRES_BENCH_DATABASE_URL'] ??
  process.env['QFFECT_POSTGRES_TEST_DATABASE_URL'] ??
  viteEnv['VITE_QFFECT_POSTGRES_BENCH_DATABASE_URL'] ??
  viteEnv['VITE_QFFECT_POSTGRES_TEST_DATABASE_URL'] ??
  'postgres://qffect:qffect@localhost:55432/qffect_test'

// Each iteration consumes one pre-seeded queue so the measured claim never
// re-reads a queue another iteration already drained. Vitest runs `setup`
// (which reseeds and resets the index) once per pass, so `iterations` and
// `warmupIterations` must each stay <= queueCount; bumping them past the
// seeded queues must fail loudly instead of silently claiming from an
// unseeded queue.
const queueCount = 12
const backlogPerQueue = 10_000
const claimCount = 64
const queueConcurrency = 256
const postgresClaimBatchThresholdMillis = 1_000

const postgresBenchOptions = {
  ...benchOptions,
  time: 0,
  iterations: 8,
  warmupTime: 0,
  warmupIterations: 2,
} as const

if (Math.max(postgresBenchOptions.iterations, postgresBenchOptions.warmupIterations) > queueCount) {
  throw new Error(
    `postgres bench misconfigured: iterations (${postgresBenchOptions.iterations}) and warmupIterations ` +
      `(${postgresBenchOptions.warmupIterations}) must each stay <= queueCount (${queueCount}); ` +
      'seed more queues before raising the iteration counts',
  )
}

const queueName = (index: number): string => `bench-postgres-claim-${index.toString().padStart(4, '0')}`

const queueFor = (index: number): QueueDefinition => ({
  name: queueName(index),
  concurrency: queueConcurrency,
})

const makeRuntime = (url: string) => {
  const pgLayer = Pg.layer({ url: Redacted.make(url) })
  const storageLayer = QffectStoragePostgres.layer({ runMigrations: true }).pipe(Layer.provide(pgLayer))
  return ManagedRuntime.make(Layer.mergeAll(pgLayer, storageLayer))
}

const runtime = makeRuntime(databaseUrl)

type PostgresBenchRequirements = QffectStorage | Pg.PgClient | SqlClient

const runPostgres = <A, E>(effect: Effect.Effect<A, E, PostgresBenchRequirements>): Promise<A> => {
  return runtime.runPromise(effect)
}

const fixedDate = DateTime.toDateUtc(fixedNow)

const seedClaimBacklog = Effect.fn('QffectStoragePostgres.bench.seedClaimBacklog')(function* () {
  const pg = yield* Pg.PgClient
  yield* pg`truncate table qffect_jobs`
  yield* pg`
    insert into qffect_jobs (
      job_id,
      job_name,
      queue_name,
      input,
      state,
      attempt,
      max_attempts,
      retry_policy,
      priority,
      enqueued_at,
      run_at
    )
    select
      'bench-postgres-claim-' || queue_index::text || '-' || lpad(job_index::text, 8, '0'),
      'bench.storage.job',
      'bench-postgres-claim-' || lpad(queue_index::text, 4, '0'),
      jsonb_build_object('value', job_index, 'payload', repeat('x', 64)),
      'queued',
      1,
      1,
      '{"attempts":1}'::jsonb,
      job_index % 8,
      ${fixedDate}::timestamp with time zone + (job_index || ' microseconds')::interval,
      ${fixedDate}::timestamp with time zone
    from generate_series(0, ${queueCount - 1}) queue_index
    cross join generate_series(1, ${backlogPerQueue}) job_index
  `
  yield* pg`analyze qffect_jobs`
})

describe('QffectStoragePostgres', () => {
  let nextQueueIndex = 0

  afterAll(async () => {
    await runtime?.dispose()
  })

  bench(
    'claimBatch: 10k queued records, claim 64',
    () =>
      runPostgres(
        Effect.gen(function* () {
          const storage = yield* QffectStorage
          if (nextQueueIndex >= queueCount) {
            throw new Error(
              `postgres claimBatch bench ran past the ${queueCount} seeded queues at iteration ${nextQueueIndex}; ` +
                'iterations/warmupIterations must stay <= queueCount',
            )
          }
          const queue = queueFor(nextQueueIndex)
          const leaseToken = `bench-postgres-lease-${nextQueueIndex}`
          nextQueueIndex += 1

          const claimed = yield* withBenchThreshold(
            'postgres claimBatch 10k queued / claim 64',
            postgresClaimBatchThresholdMillis,
            storage.claimBatch({
              ...claimRequest(queue, claimCount, 'bench-postgres-worker', leaseToken),
              leaseExpiresAt,
            }),
          )
          if (claimed.length !== claimCount) {
            throw new Error(`Expected ${claimCount} claimed jobs, got ${claimed.length}`)
          }
        }),
      ),
    {
      ...postgresBenchOptions,
      setup: async () => {
        nextQueueIndex = 0
        await runPostgres(seedClaimBacklog())
      },
    },
  )
})
