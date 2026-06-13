import { Cause, Inspectable, Schema } from 'effect'
import { isPermanentFailure } from '../model'
import type { JobFailure, JobId, WorkerEvent } from '../model'
import type { StoredJobRecord } from '../storage'

export const jobSpanAttributes = (record: {
  readonly jobId: JobId
  readonly jobName: string
  readonly queueName: string
  readonly attempt?: number
  readonly priority?: number
  readonly idempotencyKey?: string
}): Record<string, unknown> => ({
  'qffect.job.id': record.jobId,
  'qffect.job.name': record.jobName,
  'qffect.queue.name': record.queueName,
  ...(record.attempt !== undefined ? { 'qffect.job.attempt': record.attempt } : undefined),
  ...(record.priority !== undefined ? { 'qffect.job.priority': record.priority } : undefined),
  ...(record.idempotencyKey !== undefined ? { 'qffect.job.idempotency_key': record.idempotencyKey } : undefined),
})

export const claimedEvent = (record: StoredJobRecord): WorkerEvent => ({
  type: 'job.claimed',
  jobId: record.jobId,
  jobName: record.jobName,
  queueName: record.queueName,
})

export const startedEvent = (record: StoredJobRecord): WorkerEvent => ({
  type: 'job.started',
  jobId: record.jobId,
  jobName: record.jobName,
  queueName: record.queueName,
  attempt: record.attempt,
})

export const failedEvent = (record: StoredJobRecord, failure: JobFailure): WorkerEvent => ({
  type: 'job.failed',
  jobId: record.jobId,
  jobName: record.jobName,
  queueName: record.queueName,
  attempt: record.attempt,
  failure,
})

export const lostEvent = (
  record: StoredJobRecord,
  reason: 'stale-claim' | 'unknown-job' = 'stale-claim',
): WorkerEvent => ({
  type: 'job.lost',
  jobId: record.jobId,
  jobName: record.jobName,
  queueName: record.queueName,
  attempt: record.attempt,
  reason,
})

/**
 * Collapses a `Cause` into a serializable `JobFailure`. A cause can hold
 * several reasons at once (e.g. concurrent failures); defects win over
 * expected errors because they indicate a bug rather than a domain failure,
 * and among expected errors a `PermanentFailure` wins because it alone
 * settles the job — the recorded error must be the one that decided.
 */
export const jobFailureFromCause = (cause: Cause.Cause<unknown>): JobFailure => {
  const message = renderCause(cause)
  const die = cause.reasons.find(Cause.isDieReason)
  if (die !== undefined) {
    return { kind: 'defect', message, defect: die.defect }
  }
  const fails = cause.reasons.filter(Cause.isFailReason)
  const fail = fails.find((reason) => isPermanentFailure(reason.error)) ?? fails[0]
  if (fail !== undefined) {
    return { kind: 'expected', message, error: fail.error }
  }
  return { kind: 'interrupted', message }
}

const renderCause = (cause: Cause.Cause<unknown>): string =>
  cause.reasons.map(renderReason).join('\n') || 'Unknown job failure'

const renderReason = (reason: Cause.Reason<unknown>): string => {
  if (Cause.isInterruptReason(reason)) {
    return 'Interrupted'
  }
  return renderFailureValue(Cause.isFailReason(reason) ? reason.error : reason.defect)
}

/**
 * Renders one failure value as `Name: message {fields}`. Tagged error classes
 * have an empty `Error#message` unless overridden, but serialize their fields
 * through `toJSON` — so the JSON part is what carries the diagnostic payload
 * for them, while plain `Error`s contribute name and message only.
 */
const renderFailureValue = (value: unknown): string => {
  if (value instanceof Error) {
    const head = value.message.length > 0 ? `${value.name}: ${value.message}` : value.name
    const fields = Inspectable.toStringUnknown(value, 0)
    return fields === '{}' ? head : `${head} ${fields}`
  }
  if (Schema.isSchemaError(value)) {
    // SchemaError does not extend Error, but its `message` getter already
    // renders the full issue tree — better than a structural dump.
    return `${value.name}: ${value.message}`
  }
  return Inspectable.toStringUnknown(value, 0)
}
