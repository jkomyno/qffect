import { DateTime, Effect, Ref } from 'effect'
import type { QffectStorageError } from '../errors'
import { recordPrunedMetrics } from '../metrics'
import type { WorkerEvent } from '../model'
import { QffectRetentionMaintenanceInterval, QffectTerminalRetentionPolicy } from '../policy'
import type { TerminalRetentionBounds } from '../policy'
import type { PruneStorageResult, QffectStorageService, TerminalStatePruneRequest } from '../storage'

const toStatePruneRequest = (bounds: TerminalRetentionBounds, now: DateTime.Utc): TerminalStatePruneRequest => ({
  ...(bounds.maxAge !== 'unbounded' ? { before: DateTime.subtractDuration(now, bounds.maxAge) } : undefined),
  ...(bounds.maxCount !== 'unbounded' ? { maxCount: bounds.maxCount } : undefined),
})

const hasPruneBounds = (request: TerminalStatePruneRequest): boolean =>
  request.before !== undefined || request.maxCount !== undefined

/**
 * One retention pass: cutoffs come from Effect's clock and the policy
 * references on the calling fiber; adapters only execute the resolved
 * request. Returns `undefined` without touching storage when retention is
 * fully disabled — an explicit operator choice, not the default.
 */
export const pruneTerminalRecords = Effect.fn('Qffect.pruneTerminalRecords')(function* (
  storage: QffectStorageService,
): Effect.fn.Return<PruneStorageResult | undefined, QffectStorageError> {
  const policy = yield* QffectTerminalRetentionPolicy
  const now = yield* DateTime.now
  const completed = toStatePruneRequest(policy.completed, now)
  const failed = toStatePruneRequest(policy.failed, now)
  if (!hasPruneBounds(completed) && !hasPruneBounds(failed)) {
    return undefined
  }
  const result = yield* storage.pruneTerminalRecords({
    completed,
    failed,
    batchLimit: policy.pruneBatchLimit,
    now,
  })
  yield* Effect.annotateCurrentSpan({
    'qffect.prune.deleted_completed': result.deletedCompleted,
    'qffect.prune.deleted_failed': result.deletedFailed,
  })
  yield* recordPrunedMetrics(result)
  return result
})

/**
 * Runs a retention pass when the maintenance cadence has elapsed since the
 * last one, surfacing it as a `worker.pruned` event — the stream stays the
 * one observability surface for everything a worker does. The first pass
 * becomes due one cadence interval after the worker starts. Returns no
 * events when the cadence has not elapsed or retention is fully disabled.
 */
export const runDueMaintenance = Effect.fn('Qffect.runDueMaintenance')(function* (
  storage: QffectStorageService,
  lastMaintenanceAt: Ref.Ref<DateTime.Utc>,
): Effect.fn.Return<readonly WorkerEvent[], QffectStorageError> {
  const interval = yield* QffectRetentionMaintenanceInterval
  const now = yield* DateTime.now
  const last = yield* Ref.get(lastMaintenanceAt)
  if (DateTime.Order(now, DateTime.addDuration(last, interval)) < 0) {
    return []
  }
  yield* Ref.set(lastMaintenanceAt, now)
  const result = yield* pruneTerminalRecords(storage)
  if (result === undefined) {
    return []
  }
  return [
    {
      type: 'worker.pruned',
      deletedCompleted: result.deletedCompleted,
      deletedFailed: result.deletedFailed,
    },
  ]
})
