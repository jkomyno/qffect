import { assert } from '@effect/vitest'
import { assertInstanceOf } from '@effect/vitest/utils'
import { DateTime, Effect } from 'effect'
import { QffectStorage, QffectStorageError } from 'src'
import type { StoredJobRecord } from 'src'

const queueName = 'enqueue-batch-contract'

const base = DateTime.makeUnsafe('2026-06-13T00:00:00.000Z')

const record = (jobId: string, idempotencyKey?: string): StoredJobRecord => ({
  jobId,
  jobName: 'contract.enqueue-batch',
  queueName,
  input: { value: jobId },
  state: 'queued',
  attempt: 1,
  maxAttempts: 1,
  retryPolicy: { attempts: 1 },
  priority: 0,
  enqueuedAt: base,
  runAt: base,
  ...(idempotencyKey !== undefined ? { idempotencyKey } : undefined),
})

/**
 * The positional, sequential-equivalent `enqueueBatch` contract every storage
 * adapter must satisfy (ADR-0024): one result per record in record order, a
 * per-name dedup against a retained record, and within-batch first-wins for a
 * repeated key — all exactly as the same records enqueued one at a time would
 * resolve. Registered against both built-in adapters; run it with the adapter's
 * `QffectStorage` layer provided.
 */
export const enqueueBatchIsPositionalAndDeduplicates = Effect.gen(function* () {
  const storage = yield* QffectStorage

  // A retained record holds key 'K' for the job name.
  const [seeded] = yield* storage.enqueueBatch({ records: [record('existing', 'K')] })
  assert.deepStrictEqual(seeded, { jobId: 'existing', outcome: 'enqueued' })

  const results = yield* storage.enqueueBatch({
    records: [
      record('b1'), // no key: inserts
      record('b2', 'K'), // dups the retained record: reports its id
      record('b3', 'M'), // a new key: inserts
      record('b4', 'M'), // within-batch dup of b3: first wins
      record('b5'), // no key: inserts
    ],
  })

  // The result is positional: every entry pairs with its own outcome, the
  // dedups reporting the surviving job id and never erroring.
  assert.deepStrictEqual(results, [
    { jobId: 'b1', outcome: 'enqueued' },
    { jobId: 'existing', outcome: 'idempotent' },
    { jobId: 'b3', outcome: 'enqueued' },
    { jobId: 'b3', outcome: 'idempotent' },
    { jobId: 'b5', outcome: 'enqueued' },
  ])
})

/**
 * The all-or-nothing half of the contract: a duplicate job id fails the whole
 * batch and persists none of it — whether the adapter rejects before writing
 * (memory) or rolls the transaction back (PostgreSQL). Proved by re-enqueueing
 * the sibling ids the failed batch named, which only succeed if the batch left
 * nothing behind.
 */
export const enqueueBatchIsAtomic = Effect.gen(function* () {
  const storage = yield* QffectStorage
  yield* storage.enqueueBatch({ records: [record('kept')] })

  const error = yield* storage
    .enqueueBatch({ records: [record('sibling-a'), record('kept'), record('sibling-b')] })
    .pipe(Effect.flip)
  assert.instanceOf(error, QffectStorageError)

  // Neither sibling was written, so each re-enqueues cleanly as a new record.
  const recovered = yield* storage.enqueueBatch({ records: [record('sibling-a'), record('sibling-b')] })
  assert.deepStrictEqual(recovered, [
    { jobId: 'sibling-a', outcome: 'enqueued' },
    { jobId: 'sibling-b', outcome: 'enqueued' },
  ])
})

/**
 * Job ids are globally unique caller-owned identities, so duplicate-id
 * validation precedes idempotency resolution: a record that both reuses an
 * existing idempotency key and names the existing job id is still a storage
 * error, not an idempotent success.
 */
export const enqueueBatchRejectsDuplicateIdBeforeDedup = Effect.gen(function* () {
  const storage = yield* QffectStorage
  yield* storage.enqueueBatch({ records: [record('existing', 'K')] })

  const error = yield* storage.enqueueBatch({ records: [record('existing', 'K')] }).pipe(Effect.flip)
  assertInstanceOf(error, QffectStorageError)
  assert.strictEqual(error.message, 'Duplicate job id existing')

  const recovered = yield* storage.enqueueBatch({ records: [record('fresh')] })
  assert.deepStrictEqual(recovered, [{ jobId: 'fresh', outcome: 'enqueued' }])
})
