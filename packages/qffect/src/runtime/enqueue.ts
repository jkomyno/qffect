import { Array as Arr, DateTime, Effect, Schema, SchemaIssue } from 'effect'
import { EnqueueInputError, InvalidEnqueueOptionsError } from '../errors'
import { QffectIdGenerator } from '../id-generator'
import { recordEnqueueMetrics } from '../metrics'
import type { AnyJobDefinition, EnqueueAllEntry, EnqueueOptions } from '../model'
import { QffectDefaultJobRetryPolicy } from '../policy'
import { findDurationIssue, resolveRetryPolicy as resolveRetryPolicySnapshot } from '../retry'
import type { QffectStorageService, StoredJobRecord } from '../storage'
import { jobSpanAttributes } from './events'
import { ensureRegisteredJob, type Registry } from './registry'
import { findPriorityIssue } from './validate'

export const enqueue = Effect.fn('Qffect.enqueue')(function* (
  registry: Registry,
  storage: QffectStorageService,
  job: AnyJobDefinition,
  input: unknown,
  options?: EnqueueOptions,
) {
  // The registry is the source of truth: the passed-in definition must be the
  // registered contract object, not merely a stale contract with the same name.
  const definition = yield* ensureRegisteredJob(registry, job)
  const record = yield* prepareEnqueueRecord(definition, input, options)
  // The single-record path is the batch port with one record (ADR-0024):
  // there is one insert operation, so the two paths cannot drift.
  const [result] = yield* storage.enqueueBatch({ records: [record] })
  yield* recordEnqueueMetrics({ jobName: definition.name, queueName: definition.queue.name }, [result])

  yield* Effect.annotateCurrentSpan({
    ...jobSpanAttributes({
      jobId: result.jobId,
      jobName: definition.name,
      queueName: definition.queue.name,
      ...(record.idempotencyKey !== undefined ? { idempotencyKey: record.idempotencyKey } : undefined),
    }),
    'qffect.enqueue.outcome': result.outcome,
  })

  return result
})

/**
 * Enqueues a whole batch for one contract through the one batch insert
 * (ADR-0024). Behaves as `enqueue` per entry, in order, with atomic writes:
 * every entry is validated and assembled into a record *before* storage is
 * touched, so one invalid entry fails the call — carrying its position — with
 * nothing written, and the positional result pairs each entry with its
 * outcome.
 */
export const enqueueAll = Effect.fn('Qffect.enqueueAll')(function* (
  registry: Registry,
  storage: QffectStorageService,
  job: AnyJobDefinition,
  entries: Arr.NonEmptyReadonlyArray<EnqueueAllEntry<unknown>>,
) {
  // Resolved once: every entry shares the one registered contract.
  const definition = yield* ensureRegisteredJob(registry, job)
  const records = yield* Effect.forEach(entries, (entry, index) =>
    prepareEnqueueRecord(definition, entry.input, entry.options, `entries[${index}]`),
  )
  const results = yield* storage.enqueueBatch({ records })
  yield* recordEnqueueMetrics({ jobName: definition.name, queueName: definition.queue.name }, results)

  const enqueuedCount = results.reduce((count, result) => count + (result.outcome === 'enqueued' ? 1 : 0), 0)
  yield* Effect.annotateCurrentSpan({
    'qffect.job.name': definition.name,
    'qffect.queue.name': definition.queue.name,
    'qffect.enqueue.batch_size': results.length,
    'qffect.enqueue.enqueued_count': enqueuedCount,
    'qffect.enqueue.idempotent_count': results.length - enqueuedCount,
  })

  return results
})

/**
 * Validates one entry against the job contract and assembles its `queued`
 * record — encode the input, check the options, resolve the retry snapshot and
 * effective priority (ADR-0019, ADR-0023), generate the job id — without
 * touching storage. `enqueue` and `enqueueAll` share it so the two paths cannot
 * drift. `entryLabel` names the entry's position in batch errors; it is absent
 * on the single-record path, which keeps its exact, unprefixed error shape.
 */
const prepareEnqueueRecord = Effect.fn('Qffect.prepareEnqueueRecord')(function* (
  definition: AnyJobDefinition,
  input: unknown,
  options?: EnqueueOptions,
  entryLabel?: string,
): Effect.fn.Return<StoredJobRecord, EnqueueInputError | InvalidEnqueueOptionsError, QffectIdGenerator> {
  const encoded = yield* encodeJobInput(definition, input, entryLabel)

  const delay = options?.delay
  if (delay !== undefined) {
    const delayIssue = findDurationIssue(delay)
    if (delayIssue !== undefined) {
      return yield* new InvalidEnqueueOptionsError({ subject: optionSubject('delay', entryLabel), reason: delayIssue })
    }
  }

  const priorityOverride = options?.priority
  if (priorityOverride !== undefined) {
    const priorityIssue = findPriorityIssue(priorityOverride)
    if (priorityIssue !== undefined) {
      return yield* new InvalidEnqueueOptionsError({
        subject: optionSubject('priority', entryLabel),
        reason: priorityIssue,
      })
    }
  }

  const now = yield* DateTime.now
  const makeJobId = yield* QffectIdGenerator
  const jobId = yield* makeJobId()
  const idempotencyKey = options?.idempotency?.key
  const retryPolicy = yield* resolveRetryPolicy(definition)
  // The whole precedence chain — enqueue override, contract value, `0` — is
  // consumed here and persisted with the record (ADR-0023), the same
  // resolution moment as the retry snapshot: redeploying with different
  // definitions never reorders records already stored.
  const priority = priorityOverride ?? definition.priority ?? 0

  return {
    jobId,
    jobName: definition.name,
    queueName: definition.queue.name,
    input: encoded,
    state: 'queued',
    attempt: 1,
    maxAttempts: retryPolicy.attempts,
    retryPolicy,
    priority,
    enqueuedAt: now,
    runAt: delay !== undefined ? DateTime.addDuration(now, delay) : now,
    ...(idempotencyKey !== undefined ? { idempotencyKey } : undefined),
  }
})

/** Names an enqueue option's failing subject, prefixed with the entry position in batch errors. */
const optionSubject = (subject: string, entryLabel?: string): string =>
  entryLabel === undefined ? subject : `${entryLabel}.${subject}`

/**
 * A job's `retry` overrides its queue's `retry`; the runtime-wide default is
 * the final fallback. The whole precedence chain is consumed here, at enqueue
 * time, in the producing process's environment (ADR-0019): the result is the
 * snapshot stored with the record, so a later deploy or worker-side policy
 * layer never changes the retry behavior of records already stored.
 */
const resolveRetryPolicy = Effect.fn('Qffect.resolveRetryPolicy')(function* (job: AnyJobDefinition) {
  const policy = job.retry ?? job.queue.retry
  if (policy === undefined) {
    return yield* QffectDefaultJobRetryPolicy
  }
  // Definition validation already proved this policy is well-formed, so the
  // unsafe duration decodes inside resolution cannot throw here.
  return resolveRetryPolicySnapshot(policy)
})

const formatSchemaIssues = SchemaIssue.makeFormatterStandardSchemaV1()

/**
 * Validates the enqueue input against the job's codec and returns its
 * *encoded* form — the serializable representation that storage persists.
 * Workers decode it back through the same codec before running the job.
 * `entryLabel` prefixes each issue path with the batch entry's position; it is
 * absent on the single-record path, which keeps its exact issue paths.
 */
const encodeJobInput = (
  job: AnyJobDefinition,
  input: unknown,
  entryLabel?: string,
): Effect.Effect<unknown, EnqueueInputError> =>
  Schema.encodeUnknownEffect(job.input, { errors: 'all' })(input).pipe(
    Effect.mapError(
      (error) =>
        new EnqueueInputError({
          jobName: job.name,
          issues: formatSchemaIssues(error.issue).issues.map((issue) => {
            const path =
              issue.path !== undefined && issue.path.length > 0 ? issue.path.map(String).join('.') : undefined
            const location = [entryLabel, path].filter((part) => part !== undefined).join('.')
            return location.length > 0 ? `${location}: ${issue.message}` : issue.message
          }),
        }),
    ),
  )
