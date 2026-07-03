import * as Pg from '@effect/sql-pg/PgClient'
import * as SqlError from 'effect/unstable/sql/SqlError'
import { assert, beforeAll, beforeEach, describe, it } from '@effect/vitest'
import { assertDefined, assertInstanceOf } from '@effect/vitest/utils'
import { DateTime, Duration, Effect, Layer, Redacted } from 'effect'
import { QffectStorage, QffectStorageError, QffectStorageTransientRetryPolicy } from 'src'
import type { StoredJobRecord } from 'src'
import { QffectStoragePostgres } from 'src/postgres'
import { migrate } from 'src/postgres/migrations'

const databaseUrl =
  process.env.QFFECT_POSTGRES_TEST_DATABASE_URL ?? 'postgres://qffect:qffect@localhost:55432/qffect_test'

const PgLayer = Pg.layer({
  url: Redacted.make(databaseUrl),
})

const resetStorage = Effect.gen(function* () {
  const pg = yield* Pg.PgClient
  yield* migrate()
  yield* pg`truncate table qffect_jobs`
  yield* pg`truncate table qffect_queues`
})

/**
 * Fault plan shared between a test and the fault-injecting `PgClient`
 * wrapper. While `error` is set the plan is armed: every execution of a
 * statement produced by `client.unsafe` (the path all Drizzle queries take)
 * is counted in `executions`, and the first `remaining` of them fail with
 * `error` instead of reaching PostgreSQL.
 */
interface FaultPlan {
  error: SqlError.SqlError | undefined
  remaining: number
  executions: number
}

const makeFaultPlan = (): FaultPlan => ({ error: undefined, remaining: 0, executions: 0 })

const arm = (plan: FaultPlan, error: SqlError.SqlError, times: number): void => {
  plan.error = error
  plan.remaining = times
  plan.executions = 0
}

const disarm = (plan: FaultPlan): void => {
  plan.error = undefined
  plan.remaining = 0
}

// Drizzle's effect-postgres session executes every query through
// `client.unsafe(sql, params)` and then runs one of the statement's
// `values` / `withoutTransform` / `raw` effects, so gating those three
// properties injects failures below the adapter — under `retryTransient` —
// exactly where a real deadlock or serialization failure would surface.
const wrapStatement = (statement: object, plan: FaultPlan): object =>
  new Proxy(statement, {
    get(target, prop) {
      const value = Reflect.get(target, prop, target)
      if (prop === 'values' || prop === 'withoutTransform' || prop === 'raw') {
        return Effect.suspend(() => {
          if (plan.error !== undefined) {
            plan.executions += 1
            if (plan.remaining > 0) {
              plan.remaining -= 1
              return Effect.fail(plan.error)
            }
          }
          return value as Effect.Effect<unknown, unknown>
        })
      }
      return typeof value === 'function' ? value.bind(target) : value
    },
  })

const wrapClient = (client: Pg.PgClient, plan: FaultPlan): Pg.PgClient =>
  new Proxy(client as unknown as object, {
    get(target, prop) {
      if (prop === 'unsafe') {
        const unsafe = Reflect.get(target, prop, target) as (...args: unknown[]) => object
        return (...args: unknown[]) => wrapStatement(unsafe.apply(target, args), plan)
      }
      const value = Reflect.get(target, prop, target)
      return typeof value === 'function' ? value.bind(target) : value
    },
    apply(target, _thisArg, args) {
      return Reflect.apply(target as unknown as (...inner: unknown[]) => unknown, target, args)
    },
  }) as Pg.PgClient

const faultPlan = makeFaultPlan()

const FaultyPgLayer = Layer.effect(
  Pg.PgClient,
  Effect.gen(function* () {
    const client = yield* Pg.PgClient
    return wrapClient(client, faultPlan)
  }),
).pipe(Layer.provide(PgLayer))

// Schema is migrated by `resetStorage` through the plain client; the layer
// under test only validates it, so no DDL runs through the fault injector.
const FaultyStorageLayer = QffectStoragePostgres.layer({ runMigrations: false }).pipe(Layer.provide(FaultyPgLayer))

const retryableError = () =>
  new SqlError.SqlError({
    reason: new SqlError.DeadlockError({ cause: new Error('injected deadlock') }),
  })

const permanentError = () =>
  new SqlError.SqlError({
    reason: new SqlError.UniqueViolation({
      cause: new Error('injected duplicate'),
      constraint: 'qffect_jobs_pkey',
    }),
  })

// Fast, deterministic retry budget for the assertions below: up to two
// retries (three executions total) with a negligible fixed delay.
const testRetryPolicy = { times: 2, baseDelay: Duration.millis(1), jitter: false } as const

const withTestRetryPolicy = <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
  Effect.provideService(effect, QffectStorageTransientRetryPolicy, testRetryPolicy)

const fixed = DateTime.makeUnsafe('2026-06-20T00:00:00.000Z')

const queueName = 'transient-retry'

const makeRecord = (jobId: string): StoredJobRecord => ({
  jobId,
  jobName: 'transient.retry',
  queueName,
  input: { value: jobId },
  state: 'queued',
  attempt: 1,
  maxAttempts: 1,
  retryPolicy: { attempts: 1 },
  priority: 0,
  enqueuedAt: fixed,
  runAt: fixed,
})

const claimOne = (leaseToken: string) =>
  Effect.gen(function* () {
    const storage = yield* QffectStorage
    const [claimed] = yield* storage.claimBatch({
      queues: [{ name: queueName, concurrency: 1 }],
      now: fixed,
      workerId: 'transient-worker',
      leaseToken,
      leaseExpiresAt: DateTime.addDuration(fixed, '1 minute'),
      maxCount: 1,
    })
    return claimed
  })

describe('QffectStoragePostgres transient retries', () => {
  beforeAll(() => Effect.runPromise(resetStorage.pipe(Effect.provide(PgLayer))))
  beforeEach(() => {
    disarm(faultPlan)
    return Effect.runPromise(resetStorage.pipe(Effect.provide(PgLayer)))
  })

  it.live('retries claimBatch past one retryable failure and claims the record', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueueBatch({ records: [makeRecord('retryable-claim')] })

      arm(faultPlan, retryableError(), 1)
      const claimed = yield* withTestRetryPolicy(claimOne('lease-retryable-claim'))
      disarm(faultPlan)

      // The injected deadlock consumed the first attempt; the claim only
      // succeeds because retryTransient re-ran the transaction.
      assert.strictEqual(faultPlan.remaining, 0)
      assertDefined(claimed)
      assert.strictEqual(claimed.jobId, 'retryable-claim')
    }).pipe(Effect.provide(FaultyStorageLayer)),
  )

  it.live('retries complete past one retryable failure and applies the settlement', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueueBatch({ records: [makeRecord('retryable-complete')] })
      const claimed = yield* claimOne('lease-retryable-complete')
      assertDefined(claimed)

      arm(faultPlan, retryableError(), 1)
      const outcome = yield* withTestRetryPolicy(
        storage.complete({
          jobId: claimed.jobId,
          workerId: claimed.workerId,
          leaseToken: claimed.leaseToken,
          completedAt: DateTime.addDuration(fixed, '1 minute'),
        }),
      )
      const executions = faultPlan.executions
      disarm(faultPlan)

      // complete is a single statement per attempt: one injected failure plus
      // one successful retry.
      assert.strictEqual(outcome, 'applied')
      assert.strictEqual(executions, 2)
    }).pipe(Effect.provide(FaultyStorageLayer)),
  )

  it.live('does not retry a unique violation and surfaces the typed storage error', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueueBatch({ records: [makeRecord('permanent-complete')] })
      const claimed = yield* claimOne('lease-permanent-complete')
      assertDefined(claimed)

      arm(faultPlan, permanentError(), 1)
      const error = yield* withTestRetryPolicy(
        storage.complete({
          jobId: claimed.jobId,
          workerId: claimed.workerId,
          leaseToken: claimed.leaseToken,
          completedAt: DateTime.addDuration(fixed, '1 minute'),
        }),
      ).pipe(Effect.flip)
      const executions = faultPlan.executions
      disarm(faultPlan)

      // A unique violation is not transient: exactly one execution, no retry,
      // and the failure is the adapter's typed error.
      assertInstanceOf(error, QffectStorageError)
      assert.strictEqual(error.operation, 'complete')
      assert.strictEqual(executions, 1)

      // The record is still settleable by its owner once the fault clears.
      const outcome = yield* storage.complete({
        jobId: claimed.jobId,
        workerId: claimed.workerId,
        leaseToken: claimed.leaseToken,
        completedAt: DateTime.addDuration(fixed, '1 minute'),
      })
      assert.strictEqual(outcome, 'applied')
    }).pipe(Effect.provide(FaultyStorageLayer)),
  )

  it.live('surfaces the typed storage error when retryable failures exhaust the budget', () =>
    Effect.gen(function* () {
      const storage = yield* QffectStorage
      yield* storage.enqueueBatch({ records: [makeRecord('exhausted-complete')] })
      const claimed = yield* claimOne('lease-exhausted-complete')
      assertDefined(claimed)

      arm(faultPlan, retryableError(), Number.MAX_SAFE_INTEGER)
      const error = yield* withTestRetryPolicy(
        storage.complete({
          jobId: claimed.jobId,
          workerId: claimed.workerId,
          leaseToken: claimed.leaseToken,
          completedAt: DateTime.addDuration(fixed, '1 minute'),
        }),
      ).pipe(Effect.flip)
      const executions = faultPlan.executions
      disarm(faultPlan)

      // times = 2 allows the initial execution plus two retries; when all
      // three fail the adapter stops retrying and fails typed.
      assertInstanceOf(error, QffectStorageError)
      assert.strictEqual(error.operation, 'complete')
      assert.strictEqual(executions, testRetryPolicy.times + 1)
    }).pipe(Effect.provide(FaultyStorageLayer)),
  )
})
