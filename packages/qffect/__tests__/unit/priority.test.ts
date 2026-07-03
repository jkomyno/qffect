import { assert, describe, it } from '@effect/vitest'
import { assertDefined } from '@effect/vitest/utils'
import { DateTime, Duration, Effect, Layer, Result, Schema, Stream } from 'effect'
import { FastCheck, TestClock } from 'effect/testing'
import {
  InvalidDefinitionError,
  InvalidEnqueueOptionsError,
  Qffect,
  QffectPriorityStarvationThreshold,
  QffectStorage,
  defineBatchHandler,
  defineHandler,
  defineJob,
  defineQueue,
} from 'src'
import type { StoredJobRecord } from 'src'
import { QffectStorageMemory } from 'src/memory'
import {
  agedExpiredLeasesClaimFirst,
  claimsAgedRecordsFirst,
  claimsInPriorityOrder,
  expiredLeasesCompeteInClaimOrder,
} from '../claim-order-contract'

const PriorityQueue = defineQueue({
  name: 'priority',
  concurrency: 10,
})

const Input = Schema.Struct({
  value: Schema.String,
})

const fixedEpochMillis = Date.UTC(2026, 5, 13, 0, 0, 0, 0)

const INT32_MIN = -2_147_483_648
const INT32_MAX = 2_147_483_647

// provideMerge keeps the storage in the layer output, so tests can inspect
// persisted records through the same memoized adapter instance.
const layerFor = (...jobs: Parameters<typeof Qffect.layer>[0]['jobs']) =>
  Qffect.layer({
    jobs,
    queues: [PriorityQueue],
  }).pipe(Layer.provideMerge(QffectStorageMemory))

const makeStoredRecord = (
  jobId: string,
  now: DateTime.Utc,
  options?: { readonly priority?: number; readonly maxAttempts?: number },
): StoredJobRecord => ({
  jobId,
  jobName: 'priority.stored',
  queueName: PriorityQueue.name,
  input: { value: jobId },
  state: 'queued',
  attempt: 1,
  maxAttempts: options?.maxAttempts ?? 1,
  retryPolicy: { attempts: options?.maxAttempts ?? 1 },
  priority: options?.priority ?? 0,
  enqueuedAt: now,
  runAt: now,
})

const claimRequest = (now: DateTime.Utc, leaseToken: string, maxCount: number) => ({
  queues: [{ name: PriorityQueue.name, concurrency: PriorityQueue.concurrency }],
  now,
  workerId: 'priority-test-worker',
  leaseToken,
  leaseExpiresAt: DateTime.addDuration(now, '1 minute'),
  maxCount,
})

const settlement = (jobId: string, leaseToken: string) => ({
  jobId,
  workerId: 'priority-test-worker',
  leaseToken,
})

const interleavingStep = FastCheck.record({
  index: FastCheck.integer({ min: 0, max: 5 }),
  action: FastCheck.constantFrom('release', 'retry', 'complete', 'fail'),
})

describe('Qffect job priorities (ADR-0023)', () => {
  it.effect('claims records in (priority, runAt, enqueuedAt, jobId) order within a queue', () =>
    claimsInPriorityOrder.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('lets expired-lease records compete with queued records in the same claim order', () =>
    expiredLeasesCompeteInClaimOrder.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('claims aged records first, oldest-first, ahead of higher priorities (ADR-0027)', () =>
    claimsAgedRecordsFirst.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('interleaves aged expired-lease records with aged queued records oldest-first (ADR-0027)', () =>
    agedExpiredLeasesClaimFirst.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('runs an aged low-priority job ahead of fresh high-priority work end to end (ADR-0027)', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      const order: string[] = []
      const StarveJob = defineJob({ name: 'priority.starve', queue: PriorityQueue, input: Input })
      const StarveHandler = defineHandler(StarveJob, ({ input }) =>
        Effect.sync(() => {
          order.push(input.value)
        }),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        // Low priority, enqueued now so its runAt is the current instant.
        yield* qffect.enqueue(StarveJob, { value: 'low-old' }, { priority: 10 })
        // Wait past the one-minute threshold provided below, then enqueue the
        // urgent job: it is fresh, the low-priority one has aged.
        yield* TestClock.adjust(Duration.minutes(2))
        yield* qffect.enqueue(StarveJob, { value: 'high-fresh' }, { priority: 0 })

        // Worker concurrency 1 serializes the two claims, so execution order is
        // claim order. The aged low-priority job claims first despite its higher
        // priority number; the fresh urgent job follows.
        yield* qffect.processJobs({ concurrency: 1, handlers: [StarveHandler] }).pipe(Stream.take(6), Stream.runDrain)

        assert.deepStrictEqual(order, ['low-old', 'high-fresh'])
      }).pipe(
        // Innermost provision wins, so this one-minute override beats the
        // layer's five-minute default for the worker's claim reads.
        Effect.provideService(QffectPriorityStarvationThreshold, Duration.minutes(1)),
        Effect.provide(layerFor(StarveJob)),
      )
    }),
  )

  it.effect('resolves the persisted priority as enqueue override, else contract value, else 0', () =>
    Effect.gen(function* () {
      const ContractJob = defineJob({
        name: 'priority.contract',
        queue: PriorityQueue,
        input: Input,
        priority: 3,
      })
      const UnmarkedJob = defineJob({ name: 'priority.unmarked', queue: PriorityQueue, input: Input })

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const overridden = yield* qffect.enqueue(ContractJob, { value: 'override' }, { priority: -2 })
        const fromContract = yield* qffect.enqueue(ContractJob, { value: 'contract' })
        const fromDefault = yield* qffect.enqueue(UnmarkedJob, { value: 'default' })

        const storage = yield* QffectStorage
        const now = yield* DateTime.now
        const claimed = yield* storage.claimBatch(claimRequest(now, 'lease-resolution', 3))
        assert.deepStrictEqual(
          claimed.map((record) => record.jobId),
          [overridden.jobId, fromDefault.jobId, fromContract.jobId],
        )
        assert.deepStrictEqual(
          claimed.map((record) => record.priority),
          [-2, 0, 3],
        )
      }).pipe(Effect.provide(layerFor(ContractJob, UnmarkedJob)))
    }),
  )

  it.effect('accepts the int32 boundary values at both declaration sites', () =>
    Effect.gen(function* () {
      const EdgeJob = defineJob({
        name: 'priority.edge',
        queue: PriorityQueue,
        input: Input,
        priority: INT32_MAX,
      })

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const last = yield* qffect.enqueue(EdgeJob, { value: 'yields-to-everything' })
        const first = yield* qffect.enqueue(EdgeJob, { value: 'jumps-everything' }, { priority: INT32_MIN })

        const storage = yield* QffectStorage
        const now = yield* DateTime.now
        const claimed = yield* storage.claimBatch(claimRequest(now, 'lease-edge', 2))
        assert.deepStrictEqual(
          claimed.map((record) => record.jobId),
          [first.jobId, last.jobId],
        )
        assert.deepStrictEqual(
          claimed.map((record) => record.priority),
          [INT32_MIN, INT32_MAX],
        )
      }).pipe(Effect.provide(layerFor(EdgeJob)))
    }),
  )

  it.effect('rejects definition priorities outside the int32 integers when the layer is built', () =>
    Effect.gen(function* () {
      yield* Effect.forEach([1.5, Number.NaN, Number.POSITIVE_INFINITY, INT32_MAX + 1, INT32_MIN - 1], (priority) =>
        Effect.gen(function* () {
          const InvalidJob = defineJob({ name: 'priority.invalid', queue: PriorityQueue, input: Input, priority })
          const error = yield* Effect.gen(function* () {
            yield* Qffect
          }).pipe(Effect.provide(layerFor(InvalidJob)), Effect.flip)

          assert.instanceOf(error, InvalidDefinitionError)
          assert.strictEqual(error.subject, 'job priority.invalid')
          assert.strictEqual(error.reason, `priority must be an integer in the signed 32-bit range, got ${priority}`)
        }),
      )
    }),
  )

  it.effect('rejects enqueue priority overrides outside the int32 integers with a typed error', () =>
    Effect.gen(function* () {
      const ValidJob = defineJob({ name: 'priority.valid', queue: PriorityQueue, input: Input })

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        yield* Effect.forEach([1.5, Number.NaN, Number.NEGATIVE_INFINITY, INT32_MAX + 1, INT32_MIN - 1], (priority) =>
          Effect.gen(function* () {
            const error = yield* qffect.enqueue(ValidJob, { value: 'x' }, { priority }).pipe(Effect.flip)

            assert.instanceOf(error, InvalidEnqueueOptionsError)
            assert.strictEqual(error.subject, 'priority')
            assert.strictEqual(error.reason, `must be an integer in the signed 32-bit range, got ${priority}`)
          }),
        )
      }).pipe(Effect.provide(layerFor(ValidJob)))
    }),
  )

  it.effect('re-enters retried and released records into the claimable order with their persisted priority', () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe('2026-06-13T00:00:00.000Z')
      const storage = yield* QffectStorage

      yield* storage.enqueueBatch({ records: [makeStoredRecord('retried', now, { priority: 5, maxAttempts: 2 })] })
      const [retriedClaim] = yield* storage.claimBatch(claimRequest(now, 'lease-first', 1))
      assertDefined(retriedClaim)
      assert.strictEqual(retriedClaim.jobId, 'retried')
      yield* storage.retry({
        jobId: 'retried',
        workerId: 'priority-test-worker',
        leaseToken: 'lease-first',
        retriedAt: now,
        attempt: 2,
        runAt: now,
      })

      yield* storage.enqueueBatch({ records: [makeStoredRecord('released', now, { priority: -7 })] })
      // The fresh negative priority claims ahead of the retried record even
      // though the retried record re-entered `queued` first.
      const [releasedClaim] = yield* storage.claimBatch(claimRequest(now, 'lease-second', 1))
      assertDefined(releasedClaim)
      assert.strictEqual(releasedClaim.jobId, 'released')
      yield* storage.release({
        jobId: 'released',
        workerId: 'priority-test-worker',
        leaseToken: 'lease-second',
        releasedAt: now,
        runAt: now,
      })

      yield* storage.enqueueBatch({ records: [makeStoredRecord('unmarked', now)] })

      const claimed = yield* storage.claimBatch(claimRequest(now, 'lease-final', 3))
      assert.deepStrictEqual(
        claimed.map((record) => record.jobId),
        ['released', 'unmarked', 'retried'],
      )
      assert.deepStrictEqual(
        claimed.map((record) => record.priority),
        [-7, 0, 5],
      )
      // Release consumed no attempt; the retry consumed one.
      assert.deepStrictEqual(
        claimed.map((record) => record.attempt),
        [1, 1, 2],
      )
    }).pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('keeps the claimable membership equal to the queued population across every transition', () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe('2026-06-13T00:00:00.000Z')
      const storage = yield* QffectStorage

      // enqueue: a, b, c, d are queued.
      for (const jobId of ['a', 'b', 'c', 'd']) {
        yield* storage.enqueueBatch({ records: [makeStoredRecord(jobId, now, { maxAttempts: 2 })] })
      }

      // claim: a and b leave the queued population.
      const claimed = yield* storage.claimBatch(claimRequest(now, 'lease-membership', 2))
      assert.deepStrictEqual(
        claimed.map((record) => record.jobId),
        ['a', 'b'],
      )

      // retry: a re-enters the queued population once.
      yield* storage.retry({ ...settlement('a', 'lease-membership'), retriedAt: now, attempt: 2, runAt: now })
      // fail: b settles terminally and never re-enters.
      yield* storage.fail({
        ...settlement('b', 'lease-membership'),
        failedAt: now,
        failure: { kind: 'expected', message: 'membership test', error: { _tag: 'MembershipTest' } },
      })

      // claim + release: a leaves and re-enters again.
      const [reclaimed] = yield* storage.claimBatch(claimRequest(now, 'lease-membership-2', 1))
      assertDefined(reclaimed)
      assert.strictEqual(reclaimed.jobId, 'a')
      yield* storage.release({
        jobId: 'a',
        workerId: 'priority-test-worker',
        leaseToken: 'lease-membership-2',
        releasedAt: now,
        runAt: now,
      })

      // prune: deleting the terminal record must not disturb the queued population.
      const pruned = yield* storage.pruneTerminalRecords({
        completed: {},
        failed: { before: DateTime.addDuration(now, '1 minute') },
        batchLimit: 10,
        now,
      })
      assert.deepStrictEqual(pruned, { deletedCompleted: 0, deletedFailed: 1 })

      // The claimable population is exactly the queued records — each one
      // claimed once, none duplicated by its retry/release round trips, and
      // the failed record gone for good.
      const remaining = yield* storage.claimBatch(claimRequest(now, 'lease-membership-3', 10))
      assert.deepStrictEqual(
        remaining.map((record) => record.jobId),
        ['a', 'c', 'd'],
      )
      assert.deepStrictEqual(
        remaining.map((record) => record.attempt),
        [2, 1, 1],
      )
      const drained = yield* storage.claimBatch(claimRequest(now, 'lease-membership-4', 10))
      assert.deepStrictEqual(drained, [])
    }).pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect.prop(
    'keeps claimable membership stable under randomized stale-settlement interleavings',
    { steps: FastCheck.array(interleavingStep, { minLength: 1, maxLength: 40 }) },
    ({ steps }) =>
      Effect.gen(function* () {
        const now = DateTime.makeUnsafe('2026-06-13T00:00:00.000Z')
        const storage = yield* QffectStorage
        const jobIds = ['prop-a', 'prop-b', 'prop-c', 'prop-d', 'prop-e', 'prop-f'] as const
        const state = new Map<string, 'running' | 'queued' | 'terminal'>()

        for (const jobId of jobIds) {
          yield* storage.enqueueBatch({ records: [makeStoredRecord(jobId, now, { maxAttempts: 4 })] })
        }

        const claimed = yield* storage.claimBatch(claimRequest(now, 'lease-prop-initial', jobIds.length))
        assert.deepStrictEqual(
          claimed.map((record) => record.jobId),
          [...jobIds],
        )

        for (const record of claimed) {
          state.set(record.jobId, 'running')
        }

        for (const step of steps) {
          const record = claimed[step.index % claimed.length]
          assertDefined(record)
          const current = state.get(record.jobId)
          assertDefined(current)
          const expected = current === 'running' ? 'applied' : 'stale'
          const request = settlement(record.jobId, 'lease-prop-initial')
          const actual = yield* (() => {
            switch (step.action) {
              case 'release':
                return storage.release({ ...request, releasedAt: now, runAt: now })
              case 'retry':
                return storage.retry({ ...request, retriedAt: now, attempt: record.attempt + 1, runAt: now })
              case 'complete':
                return storage.complete({ ...request, completedAt: now })
              case 'fail':
                return storage.fail({
                  ...request,
                  failedAt: now,
                  failure: {
                    kind: 'expected',
                    message: 'property interleaving failure',
                    error: { _tag: 'PropertyInterleavingFailure' },
                  },
                })
            }
          })()

          assert.strictEqual(actual, expected)
          if (expected === 'applied') {
            state.set(record.jobId, step.action === 'complete' || step.action === 'fail' ? 'terminal' : 'queued')
          }
        }

        for (const record of claimed) {
          const current = state.get(record.jobId)
          assertDefined(current)
          if (current === 'running') {
            const released = yield* storage.release({
              ...settlement(record.jobId, 'lease-prop-initial'),
              releasedAt: now,
              runAt: now,
            })
            assert.strictEqual(released, 'applied')
            state.set(record.jobId, 'queued')
          }
        }

        const expectedQueued = [...state.entries()]
          .filter(([, current]) => current === 'queued')
          .map(([jobId]) => jobId)
          .toSorted()
        const remaining = yield* storage.claimBatch(claimRequest(now, 'lease-prop-final', jobIds.length))
        const remainingIds = remaining.map((record) => record.jobId)
        assert.deepStrictEqual(remainingIds.toSorted(), expectedQueued)
        assert.strictEqual(new Set(remainingIds).size, remainingIds.length)

        const drained = yield* storage.claimBatch(claimRequest(now, 'lease-prop-drained', jobIds.length))
        assert.deepStrictEqual(drained, [])
      }).pipe(Effect.provide(QffectStorageMemory)),
    // The state space is deliberately small — 6 records, 4 settlement
    // actions, up to 40 steps per run — so each record cycles through
    // running/queued/terminal several times within one interleaving. 75 runs
    // (~1,500 settlement transitions) exercises every action from every state
    // many times over while keeping the unit suite fast; raising numRuns
    // grows runtime linearly without reaching states this model cannot
    // produce.
    { fastCheck: { numRuns: 75 } },
  )

  it.effect('hands a batch call its records in priority order, mixed priorities sharing one call', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      const calls: string[][] = []
      const BatchJob = defineJob({ name: 'priority.batch', queue: PriorityQueue, input: Input })
      const BatchHandler = defineBatchHandler(BatchJob, { maxSize: 10 }, ({ items }) =>
        Effect.sync(() => {
          calls.push(items.map((item) => item.input.value))
          return items.map((item) => ({ jobId: item.ctx.jobId, result: Result.void }))
        }),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        // Enqueue times are stepped so the within-priority order is
        // deterministic; the enqueue order deliberately disagrees with the
        // priority order.
        yield* qffect.enqueue(BatchJob, { value: 'low-1' }, { priority: 5 })
        yield* TestClock.adjust(Duration.millis(1))
        yield* qffect.enqueue(BatchJob, { value: 'urgent' }, { priority: -1 })
        yield* TestClock.adjust(Duration.millis(1))
        yield* qffect.enqueue(BatchJob, { value: 'mid' })
        yield* TestClock.adjust(Duration.millis(1))
        yield* qffect.enqueue(BatchJob, { value: 'low-2' }, { priority: 5 })

        yield* qffect.processJobs({ concurrency: 4, handlers: [BatchHandler] }).pipe(Stream.take(12), Stream.runDrain)

        // Priority decides which records are admitted first; the batch is
        // only the execution shape of records already claimed (ADR-0023), so
        // one call receives all four records, priority-ordered.
        assert.deepStrictEqual(calls, [['urgent', 'mid', 'low-1', 'low-2']])
      }).pipe(Effect.provide(layerFor(BatchJob)))
    }),
  )
})
