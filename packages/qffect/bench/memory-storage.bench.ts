import { bench, describe } from 'vitest'
import { Effect } from 'effect'
import {
  StorageQueue,
  benchOptions,
  claimFor,
  claimRequest,
  fixedNow,
  later,
  makeStoredRecords,
  runMemoryEffect,
} from './fixtures'
import { withBenchThreshold } from './thresholds'
import { QffectStorage } from 'src'

const memoryBenchThresholds = {
  enqueueBatch100SmallPayload: 25,
  enqueueBatch100LargePayload: 50,
  claimBatchThousandQueued: 75,
  complete64Claimed: 75,
  retry64Claimed: 75,
  pruneThousandCompleted: 250,
} as const

describe('QffectStorageMemory', () => {
  bench(
    'enqueueBatch: 100 records, 64-byte payloads',
    () =>
      runMemoryEffect(
        withBenchThreshold(
          'memory enqueueBatch 100 records / 64-byte payloads',
          memoryBenchThresholds.enqueueBatch100SmallPayload,
          Effect.gen(function* () {
            const storage = yield* QffectStorage
            yield* storage.enqueueBatch({ records: makeStoredRecords(100) })
          }),
        ),
      ),
    benchOptions,
  )

  bench(
    'enqueueBatch: 100 records, 4 KiB payloads',
    () =>
      runMemoryEffect(
        withBenchThreshold(
          'memory enqueueBatch 100 records / 4 KiB payloads',
          memoryBenchThresholds.enqueueBatch100LargePayload,
          Effect.gen(function* () {
            const storage = yield* QffectStorage
            yield* storage.enqueueBatch({ records: makeStoredRecords(100, { payloadBytes: 4 * 1024 }) })
          }),
        ),
      ),
    benchOptions,
  )

  bench(
    'claimBatch: 1k queued records, claim 64',
    () =>
      runMemoryEffect(
        withBenchThreshold(
          'memory claimBatch 1k queued / claim 64',
          memoryBenchThresholds.claimBatchThousandQueued,
          Effect.gen(function* () {
            const storage = yield* QffectStorage
            yield* storage.enqueueBatch({ records: makeStoredRecords(1_000) })
            yield* storage.claimBatch(claimRequest(StorageQueue, 64))
          }),
        ),
      ),
    benchOptions,
  )

  bench(
    'complete: 64 claimed records',
    () =>
      runMemoryEffect(
        withBenchThreshold(
          'memory complete 64 claimed records',
          memoryBenchThresholds.complete64Claimed,
          Effect.gen(function* () {
            const storage = yield* QffectStorage
            yield* storage.enqueueBatch({ records: makeStoredRecords(64) })
            const claimed = yield* storage.claimBatch(claimRequest(StorageQueue, 64))
            yield* Effect.forEach(claimed, (record) => storage.complete({ ...claimFor(record), completedAt: later }))
          }),
        ),
      ),
    benchOptions,
  )

  bench(
    'retry: 64 claimed records',
    () =>
      runMemoryEffect(
        withBenchThreshold(
          'memory retry 64 claimed records',
          memoryBenchThresholds.retry64Claimed,
          Effect.gen(function* () {
            const storage = yield* QffectStorage
            yield* storage.enqueueBatch({ records: makeStoredRecords(64, { maxAttempts: 2 }) })
            const claimed = yield* storage.claimBatch(claimRequest(StorageQueue, 64))
            yield* Effect.forEach(claimed, (record) =>
              storage.retry({
                ...claimFor(record),
                retriedAt: later,
                attempt: record.attempt + 1,
                runAt: later,
              }),
            )
          }),
        ),
      ),
    benchOptions,
  )

  bench(
    'pruneTerminalRecords: 1k completed records',
    () =>
      runMemoryEffect(
        withBenchThreshold(
          'memory pruneTerminalRecords 1k completed records',
          memoryBenchThresholds.pruneThousandCompleted,
          Effect.gen(function* () {
            const storage = yield* QffectStorage
            yield* storage.enqueueBatch({ records: makeStoredRecords(1_000) })
            const claimed = yield* storage.claimBatch(claimRequest({ ...StorageQueue, concurrency: 1_000 }, 1_000))
            yield* Effect.forEach(claimed, (record) => storage.complete({ ...claimFor(record), completedAt: fixedNow }))
            yield* storage.pruneTerminalRecords({
              completed: { before: later },
              failed: {},
              batchLimit: 1_000,
              now: later,
            })
          }),
        ),
      ),
    benchOptions,
  )
})
