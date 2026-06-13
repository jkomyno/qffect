import { Duration, Effect, Inspectable, Option, Random, Schema } from 'effect'
import type { RetryBackoff, RetryPolicy } from './model'

/**
 * Upper bound for one computed retry delay, in milliseconds: half the range
 * JavaScript dates can represent (±8.64e15 ms around the epoch), so that
 * `nextRunAt = now + delay * jitter(≤1.2)` stays a valid timestamp for any
 * clock a runtime can plausibly read. Uncapped exponential growth saturates
 * here instead of overflowing the date arithmetic; at ~137,000 years, every
 * delay at the bound is indistinguishable from "never".
 */
const MAX_RETRY_DELAY_MILLIS = 4_320_000_000_000_000

const FiniteNonNegative = Schema.Number.check(Schema.isFinite(), Schema.isGreaterThanOrEqualTo(0))
const FinitePositive = Schema.Number.check(Schema.isFinite(), Schema.isGreaterThan(0))

/**
 * The serializable form of a {@link RetryBackoff}: defaults applied (`factor`
 * is concrete, `jitter` is concrete) and every duration normalized to plain
 * millisecond numbers, so the value round-trips through JSON without carrying
 * Effect `Duration` internals. This is the shape storage adapters persist.
 */
export const ResolvedRetryBackoff = Schema.Union([
  Schema.Struct({
    strategy: Schema.Literal('fixed'),
    delayMillis: FiniteNonNegative,
    jitter: Schema.Boolean,
  }),
  Schema.Struct({
    strategy: Schema.Literal('exponential'),
    baseDelayMillis: FinitePositive,
    factor: FinitePositive,
    maxDelayMillis: Schema.optionalKey(FinitePositive),
    jitter: Schema.Boolean,
  }).check(
    Schema.makeFilter(
      (backoff) =>
        backoff.maxDelayMillis === undefined ||
        backoff.maxDelayMillis >= backoff.baseDelayMillis ||
        'maxDelayMillis must not be less than baseDelayMillis',
    ),
  ),
])

export type ResolvedRetryBackoff = typeof ResolvedRetryBackoff.Type

/**
 * A retry policy resolved into qffect-owned, Schema-validated,
 * JSON-serializable data (ADR-0019). The runtime resolves the whole
 * precedence chain — job, queue, global default — into this shape **at
 * enqueue time** and persists it with the job record, so workers compute
 * every later retry from the snapshot instead of from whatever definitions
 * happen to be linked when an attempt fails.
 */
export const ResolvedRetryPolicy = Schema.Struct({
  /** Total number of attempts, including the first run. */
  attempts: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  /** Backoff between a failed attempt and the retry becoming due. Absent: retry immediately. */
  backoff: Schema.optionalKey(ResolvedRetryBackoff),
})

export type ResolvedRetryPolicy = typeof ResolvedRetryPolicy.Type

/**
 * Why a user-supplied duration is unusable, or `undefined` when it is fine.
 * `DateTime.addDuration` and `Duration.toMillis` decode `Duration.Input`
 * lazily and throw on a malformed value, so every duration must pass this
 * check at its boundary (definition validation, enqueue options, runtime
 * policy config) before the runtime stores or schedules with it.
 */
export const findDurationIssue = (input: Duration.Input): string | undefined => {
  const decoded = Duration.fromInput(input)
  if (Option.isNone(decoded)) {
    return `must be a valid duration, got ${Inspectable.toStringUnknown(input, 0)}`
  }
  if (!Duration.isFinite(decoded.value)) {
    return 'must be finite'
  }
  if (Duration.isNegative(decoded.value)) {
    return 'must not be negative'
  }
  return undefined
}

/**
 * Why a user-supplied duration is unusable as a strictly positive bound, or
 * `undefined` when it is fine: a valid, finite duration greater than zero.
 * Shared by exponential backoff validation and the handler execution timeout
 * (ADR-0025), so both reject the same malformed values at their boundaries.
 */
export const findPositiveDurationIssue = (input: Duration.Input): string | undefined => {
  const issue = findDurationIssue(input)
  if (issue !== undefined) {
    return issue
  }
  if (Duration.toMillis(Duration.fromInputUnsafe(input)) <= 0) {
    return 'must be greater than zero'
  }
  return undefined
}

/**
 * Why a user-supplied backoff violates its strategy's invariants, or
 * `undefined` when it is fine. Issues are relative to the backoff value
 * (`delay must be finite`); callers prefix the path of the field they
 * validated. The `string | undefined` contract doubles as a Schema
 * `FilterOutput`, so the runtime policy config validates through the exact
 * same checks as definition validation.
 */
export const findRetryBackoffIssue = (backoff: RetryBackoff): string | undefined => {
  switch (backoff.strategy) {
    case 'fixed': {
      const delayIssue = findDurationIssue(backoff.delay)
      return delayIssue !== undefined ? `delay ${delayIssue}` : undefined
    }
    case 'exponential': {
      const baseDelayIssue = findPositiveDurationIssue(backoff.baseDelay)
      if (baseDelayIssue !== undefined) {
        return `baseDelay ${baseDelayIssue}`
      }
      if (backoff.factor !== undefined && (!Number.isFinite(backoff.factor) || backoff.factor <= 0)) {
        return `factor must be a finite number greater than zero, got ${backoff.factor}`
      }
      if (backoff.maxDelay !== undefined) {
        const maxDelayIssue = findPositiveDurationIssue(backoff.maxDelay)
        if (maxDelayIssue !== undefined) {
          return `maxDelay ${maxDelayIssue}`
        }
        const baseMillis = Duration.toMillis(Duration.fromInputUnsafe(backoff.baseDelay))
        const maxMillis = Duration.toMillis(Duration.fromInputUnsafe(backoff.maxDelay))
        if (maxMillis < baseMillis) {
          return 'maxDelay must not be less than baseDelay'
        }
      }
      return undefined
    }
    default:
      // Unreachable through the TypeScript contract, reachable from untyped
      // callers; the closed set of strategies is the public contract.
      return `strategy must be "fixed" or "exponential", got ${Inspectable.toStringUnknown((backoff as { strategy: unknown }).strategy, 0)}`
  }
}

/**
 * Why a user-supplied retry policy is invalid, or `undefined` when it is
 * fine. Issues name the offending field relative to the policy
 * (`attempts ...`, `backoff.delay ...`); callers prefix the field they
 * validated (e.g. `retry.`).
 */
export const findRetryPolicyIssue = (policy: RetryPolicy): string | undefined => {
  if (!Number.isInteger(policy.attempts) || policy.attempts < 1) {
    return `attempts must be a positive integer, got ${policy.attempts}`
  }
  if (policy.backoff !== undefined) {
    const backoffIssue = findRetryBackoffIssue(policy.backoff)
    if (backoffIssue !== undefined) {
      return `backoff.${backoffIssue}`
    }
  }
  return undefined
}

/**
 * Resolves a validated retry policy into its persistable snapshot: defaults
 * applied (`factor: 2`, `jitter: false`) and durations normalized to millis.
 * The caller must have validated the policy with {@link findRetryPolicyIssue}
 * first — the unsafe duration decodes cannot throw on validated input.
 */
export const resolveRetryPolicy = (policy: {
  readonly attempts: number
  readonly backoff?: RetryBackoff | undefined
}): ResolvedRetryPolicy => ({
  attempts: policy.attempts,
  ...(policy.backoff !== undefined ? { backoff: resolveRetryBackoff(policy.backoff) } : undefined),
})

const resolveRetryBackoff = (backoff: RetryBackoff): ResolvedRetryBackoff => {
  switch (backoff.strategy) {
    case 'fixed':
      return {
        strategy: 'fixed',
        delayMillis: Duration.toMillis(Duration.fromInputUnsafe(backoff.delay)),
        jitter: backoff.jitter ?? false,
      }
    case 'exponential':
      return {
        strategy: 'exponential',
        baseDelayMillis: Duration.toMillis(Duration.fromInputUnsafe(backoff.baseDelay)),
        factor: backoff.factor ?? 2,
        ...(backoff.maxDelay !== undefined
          ? { maxDelayMillis: Duration.toMillis(Duration.fromInputUnsafe(backoff.maxDelay)) }
          : undefined),
        jitter: backoff.jitter ?? false,
      }
  }
}

/** The delay the strategy prescribes after `failedAttempt`, before jitter. */
const computeBackoffMillis = (backoff: ResolvedRetryBackoff, failedAttempt: number): number => {
  switch (backoff.strategy) {
    case 'fixed':
      return Math.min(backoff.delayMillis, MAX_RETRY_DELAY_MILLIS)
    case 'exponential': {
      const grown = backoff.baseDelayMillis * backoff.factor ** (failedAttempt - 1)
      return Math.min(grown, backoff.maxDelayMillis ?? MAX_RETRY_DELAY_MILLIS, MAX_RETRY_DELAY_MILLIS)
    }
  }
}

/**
 * The concrete delay before the retry that follows `failedAttempt` becomes
 * due, computed from the persisted policy snapshot:
 *
 * - absent backoff retries immediately;
 * - `fixed` waits the same `delayMillis` before each retry;
 * - `exponential` waits `baseDelayMillis * factor ** (failedAttempt - 1)`,
 *   capped by `maxDelayMillis` when present;
 * - `jitter: true` scales the computed delay by a random factor in
 *   `[0.8, 1.2)` drawn from Effect's `Random` service — the same bounded
 *   proportional jitter the storage transient retry schedule uses — so
 *   workers retrying the same flaky upstream fan out instead of retrying in
 *   lock step.
 *
 * The result is rounded to whole milliseconds: both JavaScript dates and the
 * persisted timestamp columns carry millisecond precision, and rounding here
 * keeps the persisted `nextRunAt` byte-identical to the one emitted on
 * `job.retrying` across storage adapters.
 */
export const computeRetryDelay = (
  policy: ResolvedRetryPolicy,
  failedAttempt: number,
): Effect.Effect<Duration.Duration> =>
  Effect.gen(function* () {
    if (policy.backoff === undefined) {
      return Duration.zero
    }
    const computed = computeBackoffMillis(policy.backoff, failedAttempt)
    if (!policy.backoff.jitter) {
      return Duration.millis(Math.round(computed))
    }
    const random = yield* Random.next
    return Duration.millis(Math.round(computed * 0.8 * (1 - random) + computed * 1.2 * random))
  })
