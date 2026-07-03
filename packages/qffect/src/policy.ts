import { Config, ConfigProvider, Context, Duration, Effect, Layer, Option, Schedule, Schema, SchemaIssue } from 'effect'
import { InvalidRuntimePolicyError } from './errors'
import type { RetryBackoff } from './model'
import { findRetryBackoffIssue, resolveRetryPolicy, type ResolvedRetryPolicy } from './retry'

/**
 * Every shared runtime policy, fully resolved. One flat struct so the
 * cross-field invariants (heartbeat vs lease, retry budget vs lease envelope)
 * can be checked in one place before any value reaches a reference.
 */
export interface QffectRuntimePolicy {
  readonly defaultJobRetryAttempts: number
  readonly defaultJobRetryBackoff: RetryBackoff | undefined
  readonly storageTransientRetryTimes: number
  readonly storageTransientRetryBaseDelay: Duration.Duration
  readonly storageTransientRetryJitter: boolean
  readonly pollInterval: Duration.Duration
  readonly leaseDuration: Duration.Duration
  readonly heartbeatInterval: Duration.Duration
  readonly priorityStarvationThreshold: Duration.Duration | 'unbounded'
  readonly retentionCompletedMaxAge: Duration.Duration | 'unbounded'
  readonly retentionCompletedMaxCount: number | 'unbounded'
  readonly retentionFailedMaxAge: Duration.Duration | 'unbounded'
  readonly retentionFailedMaxCount: number | 'unbounded'
  readonly retentionPruneBatchLimit: number
  readonly retentionMaintenanceInterval: Duration.Duration
}

/**
 * Retention bounds for one terminal state (ADR-0018). The age bound is the
 * operative, per-record contract: how long a failure stays inspectable and an
 * idempotency key stays deduplicating. The count bound is a global hard
 * backstop per state — when it triggers, eviction is oldest-first across all
 * job names. `'unbounded'` disables a bound; disabling both is an explicit
 * operator opt-out, not the production default.
 */
export interface TerminalRetentionBounds {
  readonly maxAge: Duration.Duration | 'unbounded'
  readonly maxCount: number | 'unbounded'
}

/**
 * The qffect-owned terminal retention policy: separate bounds for completed
 * and failed records, plus the per-state batch limit one maintenance pass may
 * delete, so a cleanup pass never monopolizes the database.
 */
export interface TerminalRetentionPolicy {
  readonly completed: TerminalRetentionBounds
  readonly failed: TerminalRetentionBounds
  readonly pruneBatchLimit: number
}

/**
 * The retry budget storage adapters apply to transient infrastructure
 * failures. Which failures count as transient stays adapter-owned: the
 * adapter brings the predicate, this policy brings the timing.
 */
export interface StorageTransientRetryPolicy {
  readonly times: number
  readonly baseDelay: Duration.Duration
  readonly jitter: boolean
}

const defaults: QffectRuntimePolicy = {
  defaultJobRetryAttempts: 1,
  defaultJobRetryBackoff: undefined,
  storageTransientRetryTimes: 3,
  storageTransientRetryBaseDelay: Duration.seconds(1),
  storageTransientRetryJitter: true,
  pollInterval: Duration.seconds(1),
  leaseDuration: Duration.seconds(30),
  heartbeatInterval: Duration.seconds(10),
  // ADR-0027: bounded by default, like retention (ADR-0018). Five minutes is
  // the worst-case wait a record can suffer behind higher priorities before
  // the override claims it; `'unbounded'` restores ADR-0023's strict order.
  priorityStarvationThreshold: Duration.minutes(5),
  // ADR-0018: the production posture is bounded by both age and count.
  // Ages are the operative knobs (failures stay inspectable longer than
  // successes); counts are deliberately large emergency backstops.
  retentionCompletedMaxAge: Duration.hours(24),
  retentionCompletedMaxCount: 1_000_000,
  retentionFailedMaxAge: Duration.days(7),
  retentionFailedMaxCount: 1_000_000,
  retentionPruneBatchLimit: 1_000,
  // Enforcement is periodic, so the operational bound between passes is the
  // count backstop plus one cadence interval of throughput — the default
  // cadence keeps that slack small relative to the backstop.
  retentionMaintenanceInterval: Duration.minutes(1),
}

// Each policy is a `Context.Reference`, not a `Context.Service`: a reference
// carries its own default, so reading one never adds a requirement to the R
// channel — workers and enqueue stay callable with no policy wiring at all.

/**
 * Fallback retry policy for jobs whose definition and queue both omit
 * `retry`, already resolved into the snapshot shape enqueue persists
 * (durations in millis, defaults applied). Override with
 * `Layer.succeed(QffectDefaultJobRetryPolicy, ...)` or
 * `Effect.provideService`. The built-in default is one attempt with
 * immediate retry timing.
 */
export const QffectDefaultJobRetryPolicy: Context.Reference<ResolvedRetryPolicy> =
  Context.Reference<ResolvedRetryPolicy>('qffect/DefaultJobRetryPolicy', {
    defaultValue: () => ({ attempts: defaults.defaultJobRetryAttempts }),
  })

/**
 * Shared transient retry budget for storage adapters. Override with
 * `Layer.succeed(QffectStorageTransientRetryPolicy, ...)` or
 * `Effect.provideService`.
 */
export const QffectStorageTransientRetryPolicy: Context.Reference<StorageTransientRetryPolicy> =
  Context.Reference<StorageTransientRetryPolicy>('qffect/StorageTransientRetryPolicy', {
    defaultValue: () => ({
      times: defaults.storageTransientRetryTimes,
      baseDelay: defaults.storageTransientRetryBaseDelay,
      jitter: defaults.storageTransientRetryJitter,
    }),
  })

/**
 * How long a worker sleeps after a poll that found no due jobs. Override with
 * `Layer.succeed(QffectPollInterval, ...)` or `Effect.provideService`.
 */
export const QffectPollInterval: Context.Reference<Duration.Duration> = Context.Reference<Duration.Duration>(
  'qffect/PollInterval',
  { defaultValue: () => defaults.pollInterval },
)

/**
 * How long a durable claim stays valid without a heartbeat. Override with
 * `Layer.succeed(QffectLeaseDuration, ...)` or `Effect.provideService`.
 */
export const QffectLeaseDuration: Context.Reference<Duration.Duration> = Context.Reference<Duration.Duration>(
  'qffect/LeaseDuration',
  { defaultValue: () => defaults.leaseDuration },
)

/**
 * How often a running worker extends its current durable claim lease. Override
 * with `Layer.succeed(QffectHeartbeatInterval, ...)` or `Effect.provideService`.
 */
export const QffectHeartbeatInterval: Context.Reference<Duration.Duration> = Context.Reference<Duration.Duration>(
  'qffect/HeartbeatInterval',
  { defaultValue: () => defaults.heartbeatInterval },
)

/**
 * How long a claimable record may wait behind higher-priority work before the
 * starvation override claims it ahead of not-yet-aged records, oldest-first
 * (ADR-0027). `'unbounded'` disables the override and restores ADR-0023's
 * strict `(priority, runAt, enqueuedAt, jobId)` order. Override with
 * `Layer.succeed(QffectPriorityStarvationThreshold, ...)` or
 * `Effect.provideService`.
 */
export const QffectPriorityStarvationThreshold: Context.Reference<Duration.Duration | 'unbounded'> = Context.Reference<
  Duration.Duration | 'unbounded'
>('qffect/PriorityStarvationThreshold', {
  defaultValue: () => defaults.priorityStarvationThreshold,
})

/**
 * Terminal retention bounds for completed and failed records. Override with
 * `Layer.succeed(QffectTerminalRetentionPolicy, ...)` or
 * `Effect.provideService`.
 */
export const QffectTerminalRetentionPolicy: Context.Reference<TerminalRetentionPolicy> =
  Context.Reference<TerminalRetentionPolicy>('qffect/TerminalRetentionPolicy', {
    defaultValue: () => ({
      completed: { maxAge: defaults.retentionCompletedMaxAge, maxCount: defaults.retentionCompletedMaxCount },
      failed: { maxAge: defaults.retentionFailedMaxAge, maxCount: defaults.retentionFailedMaxCount },
      pruneBatchLimit: defaults.retentionPruneBatchLimit,
    }),
  })

/**
 * How often a worker runs the terminal retention maintenance pass. Override
 * with `Layer.succeed(QffectRetentionMaintenanceInterval, ...)` or
 * `Effect.provideService`.
 */
export const QffectRetentionMaintenanceInterval: Context.Reference<Duration.Duration> =
  Context.Reference<Duration.Duration>('qffect/RetentionMaintenanceInterval', {
    defaultValue: () => defaults.retentionMaintenanceInterval,
  })

/** The `Schedule` a storage adapter runs its transient retries on. */
export const makeStorageTransientRetrySchedule = (
  policy: StorageTransientRetryPolicy,
): Schedule.Schedule<Duration.Duration> => {
  const exponential = Schedule.exponential(policy.baseDelay)
  return policy.jitter ? Schedule.jittered(exponential) : exponential
}

export const findStorageRetryBudgetIssue = (
  policy: StorageTransientRetryPolicy,
  leaseDuration: Duration.Duration,
  heartbeatInterval: Duration.Duration,
): string | undefined => {
  // Worst case for `times` exponential retries is baseDelay * (2^times - 1),
  // stretched up to 1.2x by jitter. A heartbeat retrying on this budget must
  // settle before the lease it renews can expire, so the budget has to fit
  // inside `leaseDuration - heartbeatInterval` (ADR-0011's safety envelope).
  // Computed in numeric millis: `Duration.times` would throw on a fractional
  // multiplier when the base delay is nanos-backed (e.g. `500 micros`).
  const worstCase = (2 ** policy.times - 1) * (policy.jitter ? 1.2 : 1)
  const retryBudget = Duration.millis(Duration.toMillis(policy.baseDelay) * worstCase)
  return Duration.isLessThan(retryBudget, Duration.subtract(leaseDuration, heartbeatInterval))
    ? undefined
    : 'must stay below leaseDuration minus heartbeatInterval'
}

const finite = Schema.makeFilter<Duration.Duration>((duration) => Duration.isFinite(duration) || 'must be finite')

const positive = Schema.makeFilter<Duration.Duration>(
  (duration) => Duration.isPositive(duration) || 'must be greater than zero',
)

const PositiveInt = Schema.Int.check(Schema.isGreaterThan(0))
const PositiveDuration = Schema.DurationFromString.check(finite, positive)

// Retention bounds accept the literal `unbounded` to disable one dimension —
// an explicit operator opt-out, never a fallback for a malformed value.
const PositiveDurationOrUnbounded = Schema.Union([PositiveDuration, Schema.Literal('unbounded')])
const PositiveIntOrUnbounded = Schema.Union([PositiveInt, Schema.Literal('unbounded')])

// Durations inside the backoff JSON value: a duration string ("10 seconds")
// or plain millis. Decoding into a real `Duration` keeps the decoded value a
// `RetryBackoff` with no further conversion.
const JsonDuration = Schema.Union([Schema.DurationFromString, Schema.DurationFromMillis])

/**
 * The single Schema-decoded `QFFECT_DEFAULT_JOB_RETRY_BACKOFF` value
 * (ADR-0019): a JSON encoding of the same closed `RetryBackoff` variants job
 * and queue definitions accept — never a Schedule-shaped escape hatch. The
 * structure (tagged variant, duration parsing) is schema-checked; the
 * numeric invariants run through `findRetryBackoffIssue`, the exact checks
 * definition validation applies, so the two boundaries cannot drift.
 */
const RetryBackoffJson = Schema.fromJsonString(
  Schema.Union([
    Schema.Struct({
      strategy: Schema.Literal('fixed'),
      delay: JsonDuration,
      jitter: Schema.optionalKey(Schema.Boolean),
    }),
    Schema.Struct({
      strategy: Schema.Literal('exponential'),
      baseDelay: JsonDuration,
      factor: Schema.optionalKey(Schema.Number),
      maxDelay: Schema.optionalKey(JsonDuration),
      jitter: Schema.optionalKey(Schema.Boolean),
    }),
  ]).check(Schema.makeFilter((backoff: RetryBackoff) => findRetryBackoffIssue(backoff))),
)

const decodeRetryBackoffJson = Schema.decodeUnknownEffect(RetryBackoffJson)

// Not `Config.schema(...).pipe(Config.withDefault(...))`: after
// `fromJsonString`, a JSON document missing its `strategy` key fails with
// `MissingKey` issues that `Config.withDefault` cannot tell apart from a
// missing environment variable, so a present-but-malformed value would
// silently fall back to the default. Probing presence first keeps the
// contract exact: an absent variable means no default backoff, a present one
// must decode to a known qffect variant.
const RetryBackoffConfig: Config.Config<RetryBackoff | undefined> = Config.option(
  Config.string('DEFAULT_JOB_RETRY_BACKOFF'),
).pipe(
  Config.mapOrFail((raw) =>
    Option.isNone(raw)
      ? Effect.succeed(defaults.defaultJobRetryBackoff)
      : decodeRetryBackoffJson(raw.value).pipe(
          Effect.mapError(
            (error) =>
              new Config.ConfigError(
                new Schema.SchemaError(new SchemaIssue.Pointer(['DEFAULT_JOB_RETRY_BACKOFF'], error.issue)),
              ),
          ),
        ),
  ),
)

// `Config.withDefault` fills *missing* keys only: a present-but-malformed
// value fails layer construction instead of silently falling back to the
// default — a malformed value means the deployment is misconfigured.
const RuntimePolicyConfig: Config.Config<QffectRuntimePolicy> = Config.all({
  defaultJobRetryAttempts: Config.schema(PositiveInt, 'DEFAULT_JOB_RETRY_ATTEMPTS').pipe(
    Config.withDefault(defaults.defaultJobRetryAttempts),
  ),
  defaultJobRetryBackoff: RetryBackoffConfig,
  storageTransientRetryTimes: Config.schema(PositiveInt, 'STORAGE_TRANSIENT_RETRY_TIMES').pipe(
    Config.withDefault(defaults.storageTransientRetryTimes),
  ),
  storageTransientRetryBaseDelay: Config.schema(PositiveDuration, 'STORAGE_TRANSIENT_RETRY_BASE_DELAY').pipe(
    Config.withDefault(defaults.storageTransientRetryBaseDelay),
  ),
  storageTransientRetryJitter: Config.boolean('STORAGE_TRANSIENT_RETRY_JITTER').pipe(
    Config.withDefault(defaults.storageTransientRetryJitter),
  ),
  pollInterval: Config.schema(PositiveDuration, 'POLL_INTERVAL').pipe(Config.withDefault(defaults.pollInterval)),
  leaseDuration: Config.schema(PositiveDuration, 'LEASE_DURATION').pipe(Config.withDefault(defaults.leaseDuration)),
  heartbeatInterval: Config.schema(PositiveDuration, 'HEARTBEAT_INTERVAL').pipe(
    Config.withDefault(defaults.heartbeatInterval),
  ),
  priorityStarvationThreshold: Config.schema(PositiveDurationOrUnbounded, 'PRIORITY_STARVATION_THRESHOLD').pipe(
    Config.withDefault(defaults.priorityStarvationThreshold),
  ),
  retentionCompletedMaxAge: Config.schema(PositiveDurationOrUnbounded, 'RETENTION_COMPLETED_MAX_AGE').pipe(
    Config.withDefault(defaults.retentionCompletedMaxAge),
  ),
  retentionCompletedMaxCount: Config.schema(PositiveIntOrUnbounded, 'RETENTION_COMPLETED_MAX_COUNT').pipe(
    Config.withDefault(defaults.retentionCompletedMaxCount),
  ),
  retentionFailedMaxAge: Config.schema(PositiveDurationOrUnbounded, 'RETENTION_FAILED_MAX_AGE').pipe(
    Config.withDefault(defaults.retentionFailedMaxAge),
  ),
  retentionFailedMaxCount: Config.schema(PositiveIntOrUnbounded, 'RETENTION_FAILED_MAX_COUNT').pipe(
    Config.withDefault(defaults.retentionFailedMaxCount),
  ),
  retentionPruneBatchLimit: Config.schema(PositiveInt, 'RETENTION_PRUNE_BATCH_LIMIT').pipe(
    Config.withDefault(defaults.retentionPruneBatchLimit),
  ),
  retentionMaintenanceInterval: Config.schema(PositiveDuration, 'RETENTION_MAINTENANCE_INTERVAL').pipe(
    Config.withDefault(defaults.retentionMaintenanceInterval),
  ),
}).pipe(Config.nested('QFFECT'))

/** Mirrors `findDefinitionIssue` in runtime.ts: plain checks surfacing a Schema-backed tagged error. */
const findPolicyIssue = (policy: QffectRuntimePolicy): InvalidRuntimePolicyError | undefined => {
  if (!Duration.isLessThan(policy.heartbeatInterval, policy.leaseDuration)) {
    return new InvalidRuntimePolicyError({
      subject: 'heartbeatInterval',
      reason: 'must be shorter than leaseDuration',
    })
  }
  const storageRetryIssue = findStorageRetryBudgetIssue(
    {
      times: policy.storageTransientRetryTimes,
      baseDelay: policy.storageTransientRetryBaseDelay,
      jitter: policy.storageTransientRetryJitter,
    },
    policy.leaseDuration,
    policy.heartbeatInterval,
  )
  if (storageRetryIssue !== undefined) {
    return new InvalidRuntimePolicyError({
      subject: 'storageTransientRetryBudget',
      reason: storageRetryIssue,
    })
  }
  return undefined
}

// `QFFECT_DEFAULT_JOB_RETRY_DELAY` configured the pre-backoff fixed delay
// (ADR-0012); ADR-0019 replaced it with `QFFECT_DEFAULT_JOB_RETRY_BACKOFF`.
// A removed variable cannot fail Schema decoding because nothing reads it
// anymore — so it is probed explicitly: silently ignoring a configured retry
// delay would change retry behavior without a trace.
const RemovedRetryDelayConfig = Config.option(Config.string('DEFAULT_JOB_RETRY_DELAY')).pipe(Config.nested('QFFECT'))

const resolvePolicyLayer = Effect.gen(function* () {
  const removedRetryDelay = yield* RemovedRetryDelayConfig
  if (Option.isSome(removedRetryDelay)) {
    return yield* new InvalidRuntimePolicyError({
      subject: 'defaultJobRetryDelay',
      reason:
        'QFFECT_DEFAULT_JOB_RETRY_DELAY is no longer read: retry timing is a backoff strategy now. ' +
        'Set QFFECT_DEFAULT_JOB_RETRY_BACKOFF instead, e.g. {"strategy":"fixed","delay":"10 seconds"}',
    })
  }
  const policy = yield* RuntimePolicyConfig
  const issue = findPolicyIssue(policy)
  if (issue !== undefined) {
    return yield* issue
  }
  return Layer.mergeAll(
    Layer.succeed(
      QffectDefaultJobRetryPolicy,
      // The schema check above proved the backoff invariants, so resolution
      // cannot throw here.
      resolveRetryPolicy({
        attempts: policy.defaultJobRetryAttempts,
        backoff: policy.defaultJobRetryBackoff,
      }),
    ),
    Layer.succeed(QffectStorageTransientRetryPolicy, {
      times: policy.storageTransientRetryTimes,
      baseDelay: policy.storageTransientRetryBaseDelay,
      jitter: policy.storageTransientRetryJitter,
    }),
    Layer.succeed(QffectPollInterval, policy.pollInterval),
    Layer.succeed(QffectLeaseDuration, policy.leaseDuration),
    Layer.succeed(QffectHeartbeatInterval, policy.heartbeatInterval),
    Layer.succeed(QffectPriorityStarvationThreshold, policy.priorityStarvationThreshold),
    Layer.succeed(QffectTerminalRetentionPolicy, {
      completed: { maxAge: policy.retentionCompletedMaxAge, maxCount: policy.retentionCompletedMaxCount },
      failed: { maxAge: policy.retentionFailedMaxAge, maxCount: policy.retentionFailedMaxCount },
      pruneBatchLimit: policy.retentionPruneBatchLimit,
    }),
    Layer.succeed(QffectRetentionMaintenanceInterval, policy.retentionMaintenanceInterval),
  )
})

type RuntimePolicyLayer = Layer.Layer<never, Config.ConfigError | InvalidRuntimePolicyError>

// A single const (not a factory) so Effect's layer memoization builds it once
// even when both `Qffect.layer` and a storage adapter install it.
const layerConfig: RuntimePolicyLayer = Layer.unwrap(resolvePolicyLayer)

const layerProvider = (provider: ConfigProvider.ConfigProvider): RuntimePolicyLayer =>
  Layer.unwrap(Effect.provideService(resolvePolicyLayer, ConfigProvider.ConfigProvider, provider))

export const QffectRuntimePolicies = {
  /** Built-in defaults for every shared policy value. */
  defaults,
  /**
   * Resolves `QFFECT_*` policies from the ambient `ConfigProvider` (process
   * env unless overridden) when the layer is built. `Qffect.layer` installs
   * this, so deployments configure policies without code changes.
   */
  layerConfig,
  /** Same resolution against an explicit provider (tests, embedded runtimes). */
  layerProvider,
} as const
