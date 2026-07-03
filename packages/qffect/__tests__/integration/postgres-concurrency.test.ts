import * as Pg from '@effect/sql-pg/PgClient'
import { assert, beforeAll, beforeEach, describe, it } from '@effect/vitest'
import { Array as Arr, Duration, Effect, Layer, Redacted, Schema, Stream } from 'effect'
import { Qffect, QffectPollInterval, defineHandler, defineJob, defineQueue } from 'src'
import type { EnqueueAllEntry, WorkerEvent } from 'src'
import { QffectStoragePostgres } from 'src/postgres'
import { migrate } from 'src/postgres/migrations'

const databaseUrl =
  process.env.QFFECT_POSTGRES_TEST_DATABASE_URL ?? 'postgres://qffect:qffect@localhost:55432/qffect_test'

const PgLayer = Pg.layer({
  url: Redacted.make(databaseUrl),
})

const StorageLayer = QffectStoragePostgres.layerUrl(Redacted.make(databaseUrl))

const resetStorage = Effect.gen(function* () {
  const pg = yield* Pg.PgClient
  yield* migrate()
  yield* pg`truncate table qffect_jobs`
  yield* pg`truncate table qffect_queues`
})

const ConcurrencyQueue = defineQueue({
  name: 'postgres-concurrency',
  concurrency: 8,
})

const Input = Schema.Struct({
  value: Schema.String,
})

const CountedJob = defineJob({
  name: 'postgres.concurrency.counted',
  queue: ConcurrencyQueue,
  input: Input,
})

const jobCount = 24

describe('QffectStoragePostgres concurrent runtimes', () => {
  beforeAll(() => Effect.runPromise(resetStorage.pipe(Effect.provide(PgLayer))))
  beforeEach(() => Effect.runPromise(resetStorage.pipe(Effect.provide(PgLayer))))

  it.live(
    'settles every job exactly once across two concurrent workers on one queue',
    () =>
      Effect.gen(function* () {
        // Handler invocations per job id, across both workers. The map is the
        // exactly-once witness: a duplicate claim or a double execution shows
        // up as a count above 1.
        const invocations = new Map<string, number>()
        const CountedHandler = defineHandler(CountedJob, ({ ctx }) =>
          Effect.gen(function* () {
            yield* Effect.sync(() => {
              invocations.set(ctx.jobId, (invocations.get(ctx.jobId) ?? 0) + 1)
            })
            // A couple of real milliseconds keeps handlers from both workers
            // in flight at the same time, so claims genuinely contend.
            yield* Effect.sleep(Duration.millis(2))
          }),
        )
        const handlers = [CountedHandler]

        const qffect = yield* Qffect
        const entries = Arr.makeBy(
          jobCount,
          (index): EnqueueAllEntry<typeof Input.Type> => ({ input: { value: `job-${index}` } }),
        )
        const enqueued = yield* qffect.enqueueAll(CountedJob, entries)
        const enqueuedIds = enqueued.map((result) => result.jobId)

        const worker = (workerId: string) => qffect.processJobs({ concurrency: 4, workerId, handlers })

        // Both workers poll the same queue; the merged stream ends once every
        // job has settled. Any terminal event other than job.completed (a
        // failure, a lost claim from a duplicate execution) is collected and
        // asserted against below instead of being filtered away.
        const settled = yield* Stream.merge(worker('concurrent-worker-a'), worker('concurrent-worker-b')).pipe(
          Stream.filter(
            (event): event is Extract<WorkerEvent, { type: 'job.completed' | 'job.failed' | 'job.lost' }> =>
              event.type === 'job.completed' || event.type === 'job.failed' || event.type === 'job.lost',
          ),
          Stream.take(jobCount),
          Stream.runCollect,
          Effect.provideService(QffectPollInterval, Duration.millis(50)),
        )

        const completed = settled.filter((event) => event.type === 'job.completed')
        assert.lengthOf(completed, jobCount)

        // Every enqueued job settled exactly once and ran exactly once.
        const completedIds = completed.map((event) => event.jobId).toSorted()
        assert.deepStrictEqual(completedIds, [...enqueuedIds].toSorted())
        assert.strictEqual(invocations.size, jobCount)
        for (const jobId of enqueuedIds) {
          assert.strictEqual(invocations.get(jobId), 1, `job ${jobId} handler invocations`)
        }
      }).pipe(
        Effect.provide(
          Qffect.layer({ jobs: [CountedJob], queues: [ConcurrencyQueue] }).pipe(Layer.provide(StorageLayer)),
        ),
      ),
    15_000,
  )

  it.live('resolves a concurrent same-key idempotent enqueue race to one winner', () =>
    Effect.gen(function* () {
      const qffect = yield* Qffect

      // Each round is a fresh two-sided race on one idempotency key. Both
      // enqueues must succeed — one 'enqueued', one 'idempotent' pointing at
      // the winner's job id — and neither may surface an error.
      for (let round = 0; round < 8; round += 1) {
        const key = `race-key-${round}`
        const [first, second] = yield* Effect.all(
          [
            qffect.enqueue(CountedJob, { value: `race-${round}-a` }, { idempotency: { key } }),
            qffect.enqueue(CountedJob, { value: `race-${round}-b` }, { idempotency: { key } }),
          ],
          { concurrency: 2 },
        )

        const outcomes = [first.outcome, second.outcome].toSorted()
        assert.deepStrictEqual(outcomes, ['enqueued', 'idempotent'], `round ${round}`)
        assert.strictEqual(first.jobId, second.jobId, `round ${round} job id`)
      }
    }).pipe(
      Effect.provide(
        Qffect.layer({ jobs: [CountedJob], queues: [ConcurrencyQueue] }).pipe(Layer.provide(StorageLayer)),
      ),
    ),
  )
})
