import { afterAll, bench, describe } from 'vitest'
import { Effect, Layer, ManagedRuntime } from 'effect'
import { benchOptions, claimFor, claimRequest, fixedNow, later, makeStoredRecords, runMemoryEffect } from './fixtures'
import { withBenchThreshold } from './thresholds'
import { QffectStorage, type ClaimedJobRecord, type QueueDefinition } from 'src'
import { QffectStorageMemory } from 'src/memory'

// Every iteration is thresholded individually, so each bound must exceed the
// worst single iteration on a developer machine — and for measured regions
// that typically run in 0.2-1ms, that worst case is a GC or scheduler pause
// (observed up to ~4ms, an order of magnitude over the typical max), not the
// code under test. Bounds therefore sit at gross-regression scale: far above
// pause noise, far below the 10-100x an accidental O(n^2) pass or lost index
// would cost on 1k-record inputs. Tighter regression tracking belongs to the
// recorded bench-results JSON, not these smoke bounds.
const memoryBenchThresholds = {
  enqueueBatch100SmallPayload: 20,
  enqueueBatch100LargePayload: 20,
  claimBatchThousandQueued: 10,
  complete64Claimed: 10,
  retry64Claimed: 10,
  pruneThousandCompleted: 15,
} as const

const claimCount = 64
const claimBacklogCount = 1_000
const settlementCount = 64
const pruneCompletedCount = 1_000
const queueConcurrency = 256

const memoryStatefulBenchOptions = {
  ...benchOptions,
  time: 0,
  iterations: 8,
  warmupTime: 0,
  warmupIterations: 2,
} as const

const seededContextCount = memoryStatefulBenchOptions.iterations + memoryStatefulBenchOptions.warmupIterations

const enqueueSmallRecords = makeStoredRecords(100, { jobIdPrefix: 'bench-memory-enqueue-small' })
const enqueueLargeRecords = makeStoredRecords(100, {
  jobIdPrefix: 'bench-memory-enqueue-large',
  payloadBytes: 4 * 1024,
})

type MemoryBenchRuntime = ReturnType<typeof makeMemoryRuntime>

const makeMemoryRuntime = () => ManagedRuntime.make(Layer.fresh(QffectStorageMemory))

const makeStatefulBenchRuntime = () => {
  let runtime: MemoryBenchRuntime | undefined

  return {
    run: <A, E>(effect: Effect.Effect<A, E, QffectStorage>): Promise<A> => {
      if (runtime === undefined) {
        throw new Error('Memory benchmark runtime was not initialized; benchmark setup must run before iterations')
      }
      return runtime.runPromise(effect)
    },
    reset: async (): Promise<void> => {
      await runtime?.dispose()
      runtime = makeMemoryRuntime()
    },
    dispose: async (): Promise<void> => {
      await runtime?.dispose()
      runtime = undefined
    },
  }
}

interface SeededContexts<A> {
  nextIndex: number
  contexts: readonly A[]
}

const resetSeededContexts = <A>(state: SeededContexts<A>, contexts: readonly A[]): void => {
  state.nextIndex = 0
  state.contexts = contexts
}

const takeSeededContext = <A>(state: SeededContexts<A>, label: string): A => {
  const context = state.contexts[state.nextIndex]
  if (context === undefined) {
    // Vitest consumes one seeded context per iteration. If iterations or
    // warmupIterations change, setup must seed more contexts instead of
    // silently reusing dirty state from an earlier iteration.
    throw new Error(
      `${label} ran past seeded contexts at iteration ${state.nextIndex}; seeded ${state.contexts.length}`,
    )
  }
  state.nextIndex += 1
  return context
}

const queueFor = (kind: string, index: number, concurrency = queueConcurrency): QueueDefinition => ({
  name: `bench-memory-${kind}-${index.toString().padStart(4, '0')}`,
  concurrency,
})

interface ClaimContext {
  readonly queue: QueueDefinition
  readonly leaseToken: string
}

interface ClaimedContext {
  readonly claimed: readonly ClaimedJobRecord[]
}

const claimRuntime = makeStatefulBenchRuntime()
const completeRuntime = makeStatefulBenchRuntime()
const retryRuntime = makeStatefulBenchRuntime()
const pruneRuntime = makeStatefulBenchRuntime()
const statefulRuntimes = [claimRuntime, completeRuntime, retryRuntime, pruneRuntime] as const

const claimContexts: SeededContexts<ClaimContext> = { nextIndex: 0, contexts: [] }
const completeContexts: SeededContexts<ClaimedContext> = { nextIndex: 0, contexts: [] }
const retryContexts: SeededContexts<ClaimedContext> = { nextIndex: 0, contexts: [] }
const pruneContexts: SeededContexts<ClaimContext> = { nextIndex: 0, contexts: [] }

const makeClaimContexts = (): readonly ClaimContext[] =>
  Array.from({ length: seededContextCount }, (_, index) => ({
    queue: queueFor('claim', index),
    leaseToken: `bench-memory-claim-lease-${index}`,
  }))

const seedClaimContexts = (contexts: readonly ClaimContext[]) =>
  Effect.gen(function* () {
    const storage = yield* QffectStorage
    yield* Effect.forEach(contexts, ({ queue }) =>
      storage.enqueueBatch({
        records: makeStoredRecords(claimBacklogCount, {
          queueName: queue.name,
          jobIdPrefix: queue.name,
        }),
      }),
    )
  })

const seedClaimedContexts = (
  kind: 'complete' | 'retry',
  count: number,
  options: { readonly maxAttempts?: number } = {},
) =>
  Effect.gen(function* () {
    const storage = yield* QffectStorage
    const contexts: ClaimedContext[] = []
    for (let index = 0; index < seededContextCount; index += 1) {
      const queue = queueFor(kind, index)
      const leaseToken = `bench-memory-${kind}-lease-${index}`
      yield* storage.enqueueBatch({
        records: makeStoredRecords(count, {
          queueName: queue.name,
          jobIdPrefix: queue.name,
          maxAttempts: options.maxAttempts,
        }),
      })
      const claimed = yield* storage.claimBatch(claimRequest(queue, count, `bench-memory-${kind}-worker`, leaseToken))
      if (claimed.length !== count) {
        throw new Error(`Expected ${count} seeded ${kind} claims for ${queue.name}, got ${claimed.length}`)
      }
      contexts.push({ claimed })
    }
    return contexts
  })

const seedPruneContexts = (contexts: readonly ClaimContext[]) =>
  Effect.gen(function* () {
    const storage = yield* QffectStorage
    for (const { queue, leaseToken } of contexts) {
      yield* storage.enqueueBatch({
        records: makeStoredRecords(pruneCompletedCount, {
          queueName: queue.name,
          jobIdPrefix: queue.name,
        }),
      })
      const claimed = yield* storage.claimBatch(
        claimRequest(
          { ...queue, concurrency: pruneCompletedCount },
          pruneCompletedCount,
          'bench-memory-prune-worker',
          leaseToken,
        ),
      )
      if (claimed.length !== pruneCompletedCount) {
        throw new Error(`Expected ${pruneCompletedCount} seeded prune claims for ${queue.name}, got ${claimed.length}`)
      }
      yield* Effect.forEach(claimed, (record) => storage.complete({ ...claimFor(record), completedAt: fixedNow }))
    }
  })

describe('QffectStorageMemory', () => {
  afterAll(async () => {
    await Promise.all(statefulRuntimes.map((runtime) => runtime.dispose()))
  })

  bench(
    'enqueueBatch: 100 records, 64-byte payloads',
    () =>
      runMemoryEffect(
        Effect.gen(function* () {
          const storage = yield* QffectStorage
          yield* withBenchThreshold(
            'memory enqueueBatch 100 records / 64-byte payloads',
            memoryBenchThresholds.enqueueBatch100SmallPayload,
            storage.enqueueBatch({ records: enqueueSmallRecords }),
          )
        }),
      ),
    benchOptions,
  )

  bench(
    'enqueueBatch: 100 records, 4 KiB payloads',
    () =>
      runMemoryEffect(
        Effect.gen(function* () {
          const storage = yield* QffectStorage
          yield* withBenchThreshold(
            'memory enqueueBatch 100 records / 4 KiB payloads',
            memoryBenchThresholds.enqueueBatch100LargePayload,
            storage.enqueueBatch({ records: enqueueLargeRecords }),
          )
        }),
      ),
    benchOptions,
  )

  bench(
    'claimBatch: 1k queued records, claim 64',
    () =>
      claimRuntime.run(
        Effect.gen(function* () {
          const storage = yield* QffectStorage
          const context = takeSeededContext(claimContexts, 'memory claimBatch')
          const claimed = yield* withBenchThreshold(
            'memory claimBatch 1k queued / claim 64',
            memoryBenchThresholds.claimBatchThousandQueued,
            storage.claimBatch(
              claimRequest(context.queue, claimCount, 'bench-memory-claim-worker', context.leaseToken),
            ),
          )
          if (claimed.length !== claimCount) {
            throw new Error(`Expected ${claimCount} claimed jobs, got ${claimed.length}`)
          }
        }),
      ),
    {
      ...memoryStatefulBenchOptions,
      setup: async () => {
        await claimRuntime.reset()
        const contexts = makeClaimContexts()
        resetSeededContexts(claimContexts, contexts)
        await claimRuntime.run(seedClaimContexts(contexts))
      },
    },
  )

  bench(
    'complete: 64 claimed records',
    () =>
      completeRuntime.run(
        Effect.gen(function* () {
          const storage = yield* QffectStorage
          const context = takeSeededContext(completeContexts, 'memory complete')
          yield* withBenchThreshold(
            'memory complete 64 claimed records',
            memoryBenchThresholds.complete64Claimed,
            Effect.forEach(context.claimed, (record) => storage.complete({ ...claimFor(record), completedAt: later })),
          )
        }),
      ),
    {
      ...memoryStatefulBenchOptions,
      setup: async () => {
        await completeRuntime.reset()
        resetSeededContexts(
          completeContexts,
          await completeRuntime.run(seedClaimedContexts('complete', settlementCount)),
        )
      },
    },
  )

  bench(
    'retry: 64 claimed records',
    () =>
      retryRuntime.run(
        Effect.gen(function* () {
          const storage = yield* QffectStorage
          const context = takeSeededContext(retryContexts, 'memory retry')
          yield* withBenchThreshold(
            'memory retry 64 claimed records',
            memoryBenchThresholds.retry64Claimed,
            Effect.forEach(context.claimed, (record) =>
              storage.retry({
                ...claimFor(record),
                retriedAt: later,
                attempt: record.attempt + 1,
                runAt: later,
              }),
            ),
          )
        }),
      ),
    {
      ...memoryStatefulBenchOptions,
      setup: async () => {
        await retryRuntime.reset()
        resetSeededContexts(
          retryContexts,
          await retryRuntime.run(seedClaimedContexts('retry', settlementCount, { maxAttempts: 2 })),
        )
      },
    },
  )

  bench(
    'pruneTerminalRecords: 1k completed records',
    () =>
      pruneRuntime.run(
        Effect.gen(function* () {
          const storage = yield* QffectStorage
          takeSeededContext(pruneContexts, 'memory pruneTerminalRecords')
          const result = yield* withBenchThreshold(
            'memory pruneTerminalRecords 1k completed records',
            memoryBenchThresholds.pruneThousandCompleted,
            storage.pruneTerminalRecords({
              completed: { before: later },
              failed: {},
              batchLimit: pruneCompletedCount,
              now: later,
            }),
          )
          if (result.deletedCompleted !== pruneCompletedCount || result.deletedFailed !== 0) {
            throw new Error(
              `Expected prune to delete ${pruneCompletedCount} completed records and 0 failed records, got ` +
                `${result.deletedCompleted} completed and ${result.deletedFailed} failed`,
            )
          }
        }),
      ),
    {
      ...memoryStatefulBenchOptions,
      setup: async () => {
        await pruneRuntime.reset()
        const contexts = Array.from({ length: seededContextCount }, (_, index) => ({
          queue: queueFor('prune', index, pruneCompletedCount),
          leaseToken: `bench-memory-prune-lease-${index}`,
        }))
        resetSeededContexts(pruneContexts, contexts)
        await pruneRuntime.run(seedPruneContexts(contexts))
      },
    },
  )
})
