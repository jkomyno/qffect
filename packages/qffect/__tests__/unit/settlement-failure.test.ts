import { assert, describe, it } from '@effect/vitest'
import { assertInstanceOf, assertTrue } from '@effect/vitest/utils'
import { DateTime, Effect, Layer, Schema, Stream } from 'effect'
import { TestClock } from 'effect/testing'
import { Qffect, QffectStorage, QffectStorageError, defineHandler, defineJob, defineQueue } from 'src'
import type { WorkerEvent } from 'src'
import { QffectStorageMemory } from 'src/memory'

const SettlementQueue = defineQueue({ name: 'settlement-failure', concurrency: 2 })
const Input = Schema.Struct({ value: Schema.String })
const SettleJob = defineJob({ name: 'settlement.failure', queue: SettlementQueue, input: Input })

const fixedEpochMillis = Date.UTC(2026, 5, 21, 0, 0, 0, 0)

/**
 * Memory storage whose `complete` fails with the typed storage error a fixed
 * number of times before delegating, mirroring a settlement write that dies
 * after the adapter's transient retries are exhausted.
 */
const makeFailingCompleteStorage = (failures: number) => {
  let remaining = failures
  let completeCalls = 0
  const layer = Layer.effect(
    QffectStorage,
    Effect.gen(function* () {
      const memory = yield* QffectStorage
      return QffectStorage.of({
        ...memory,
        complete: (request) =>
          Effect.suspend(() => {
            completeCalls += 1
            if (remaining > 0) {
              remaining -= 1
              return Effect.fail(new QffectStorageError({ operation: 'complete', message: 'settlement write failed' }))
            }
            return memory.complete(request)
          }),
      })
    }).pipe(Effect.provide(QffectStorageMemory)),
  )
  return { layer, completeCalls: () => completeCalls }
}

describe('settlement write failure after handler success', () => {
  // Pinned contract: when the `complete` write for a finished handler fails
  // with the typed storage error, the worker stream fails loud with that
  // error (AGENTS.md: storage failures that survive adapter retries are
  // worker-fatal). The `job.completed` event is lost — callers observe the
  // stream failure instead — and teardown release-sweeps the still-held
  // claim, so the record returns to `queued` with its attempt NOT consumed
  // and a later worker re-runs the handler: execution is at-least-once, and
  // handlers must be idempotent across a lost settlement.
  it.effect('fails the worker stream typed, releases the claim, and re-runs the handler on recovery', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      const failing = makeFailingCompleteStorage(1)
      let handlerRuns = 0
      const Handler = defineHandler(SettleJob, () =>
        Effect.sync(() => {
          handlerRuns += 1
        }),
      )
      const layer = Qffect.layer({ jobs: [SettleJob], queues: [SettlementQueue] }).pipe(
        Layer.provideMerge(failing.layer),
      )

      yield* Effect.gen(function* () {
        const qffect = yield* Qffect
        const storage = yield* QffectStorage
        yield* qffect.enqueue(SettleJob, { value: 'settle-once' })

        // First run: the handler succeeds, the settlement write fails, and
        // the stream surfaces the typed error instead of a completed event.
        const firstRun: WorkerEvent[] = []
        const error = yield* qffect
          .processJobs({ concurrency: 1, workerId: 'settlement-worker-a', handlers: [Handler] })
          .pipe(
            Stream.runForEach((event) => Effect.sync(() => firstRun.push(event))),
            Effect.flip,
          )
        assertInstanceOf(error, QffectStorageError)
        assert.strictEqual(error.operation, 'complete')
        assert.strictEqual(handlerRuns, 1)
        assert.strictEqual(firstRun.filter((event) => event.type === 'job.completed').length, 0)

        // Teardown release-swept the claim: the record is queued again and
        // immediately claimable, with the attempt not consumed.
        const snapshot = yield* storage.inspectQueues({
          now: DateTime.makeUnsafe(fixedEpochMillis),
          queueNames: [SettlementQueue.name],
        })
        const group = snapshot.groups.find((entry) => entry.queueName === SettlementQueue.name)
        assert.strictEqual(group?.counts.queued, 1)
        assert.strictEqual(group?.counts.running, 0)
        assert.strictEqual(group?.counts.completed, 0)

        // Recovery: a later worker claims the released record, the handler
        // runs a second time (at-least-once), and the settlement applies.
        const events = yield* qffect
          .processJobs({ concurrency: 1, workerId: 'settlement-worker-b', handlers: [Handler] })
          .pipe(Stream.take(3), Stream.runCollect)
        assert.deepStrictEqual(
          events.map((event) => event.type),
          ['job.claimed', 'job.started', 'job.completed'],
        )
        const completed = events[2]
        assertTrue(completed?.type === 'job.completed')
        assert.strictEqual(completed.attempt, 1)
        assert.strictEqual(handlerRuns, 2)
        assert.strictEqual(failing.completeCalls(), 2)
      }).pipe(Effect.provide(layer))
    }),
  )
})
