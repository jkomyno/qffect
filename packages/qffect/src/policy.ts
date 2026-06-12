import { Config, ConfigProvider, Context, Duration, Effect, Layer, Schedule, Schema } from 'effect'
import { InvalidRuntimePolicyError } from './errors'

/**
 * Every shared runtime policy, fully resolved. One flat struct so the
 * cross-field invariants (heartbeat vs lease, retry budget vs lease envelope)
 * can be checked in one place before any value reaches a reference.
 */
export interface QffectRuntimePolicy {
  readonly defaultJobRetryAttempts: number
  readonly defaultJobRetryDelay: Duration.Duration
  readonly storageTransientRetryTimes: number
  readonly storageTransientRetryBaseDelay: Duration.Duration
  readonly storageTransientRetryJitter: boolean
  readonly pollInterval: Duration.Duration
  readonly leaseDuration: Duration.Duration
  readonly heartbeatInterval: Duration.Duration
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
  defaultJobRetryDelay: Duration.zero,
  storageTransientRetryTimes: 3,
  storageTransientRetryBaseDelay: Duration.seconds(1),
  storageTransientRetryJitter: true,
  pollInterval: Duration.seconds(1),
  leaseDuration: Duration.seconds(30),
  heartbeatInterval: Duration.seconds(10),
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
 * A retry policy with its delay already parsed. Definitions accept the looser
 * `Duration.Input` for ergonomics and are validated at layer build; everything
 * past that boundary — including this fallback reference — carries a real
 * `Duration` so workers never decode (and never throw on) a delay mid-run.
 */
export interface ResolvedRetryPolicy {
  /** Total number of attempts, including the first run. */
  readonly attempts: number
  /** Delay between a failed attempt and the retry becoming due. */
  readonly delay: Duration.Duration
}

/**
 * Fallback retry policy for jobs whose definition and queue both omit
 * `retry`. Override with `Layer.succeed(QffectDefaultJobRetryPolicy, ...)` or
 * `Effect.provideService`.
 */
export const QffectDefaultJobRetryPolicy: Context.Reference<ResolvedRetryPolicy> =
  Context.Reference<ResolvedRetryPolicy>('qffect/DefaultJobRetryPolicy', {
    defaultValue: () => ({ attempts: defaults.defaultJobRetryAttempts, delay: defaults.defaultJobRetryDelay }),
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

const finite = Schema.makeFilter<Duration.Duration>((duration) => Duration.isFinite(duration) || 'must be finite')

const positive = Schema.makeFilter<Duration.Duration>(
  (duration) => Duration.isPositive(duration) || 'must be greater than zero',
)

const nonNegative = Schema.makeFilter<Duration.Duration>(
  (duration) => !Duration.isNegative(duration) || 'must not be negative',
)

const PositiveInt = Schema.Int.check(Schema.isGreaterThan(0))
const PositiveDuration = Schema.DurationFromString.check(finite, positive)
const NonNegativeDuration = Schema.DurationFromString.check(finite, nonNegative)

// Retention bounds accept the literal `unbounded` to disable one dimension —
// an explicit operator opt-out, never a fallback for a malformed value.
const PositiveDurationOrUnbounded = Schema.Union([PositiveDuration, Schema.Literal('unbounded')])
const PositiveIntOrUnbounded = Schema.Union([PositiveInt, Schema.Literal('unbounded')])

// `Config.withDefault` fills *missing* keys only: a present-but-malformed
// value fails layer construction instead of silently falling back to the
// default — a malformed value means the deployment is misconfigured.
const RuntimePolicyConfig: Config.Config<QffectRuntimePolicy> = Config.all({
  defaultJobRetryAttempts: Config.schema(PositiveInt, 'DEFAULT_JOB_RETRY_ATTEMPTS').pipe(
    Config.withDefault(defaults.defaultJobRetryAttempts),
  ),
  defaultJobRetryDelay: Config.schema(NonNegativeDuration, 'DEFAULT_JOB_RETRY_DELAY').pipe(
    Config.withDefault(defaults.defaultJobRetryDelay),
  ),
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
  // Worst case for `times` exponential retries is baseDelay * (2^times - 1),
  // stretched up to 1.2x by jitter. A heartbeat retrying on this budget must
  // settle before the lease it renews can expire, so the budget has to fit
  // inside `leaseDuration - heartbeatInterval` (ADR-0011's safety envelope).
  // Computed in numeric millis: `Duration.times` would throw on a fractional
  // multiplier when the base delay is nanos-backed (e.g. `500 micros`).
  const worstCase = (2 ** policy.storageTransientRetryTimes - 1) * (policy.storageTransientRetryJitter ? 1.2 : 1)
  const retryBudget = Duration.millis(Duration.toMillis(policy.storageTransientRetryBaseDelay) * worstCase)
  if (!Duration.isLessThan(retryBudget, Duration.subtract(policy.leaseDuration, policy.heartbeatInterval))) {
    return new InvalidRuntimePolicyError({
      subject: 'storageTransientRetryBudget',
      reason: 'must stay below leaseDuration minus heartbeatInterval',
    })
  }
  return undefined
}

const resolvePolicyLayer = Effect.gen(function* () {
  const policy = yield* RuntimePolicyConfig
  const issue = findPolicyIssue(policy)
  if (issue !== undefined) {
    return yield* issue
  }
  return Layer.mergeAll(
    Layer.succeed(QffectDefaultJobRetryPolicy, {
      attempts: policy.defaultJobRetryAttempts,
      delay: policy.defaultJobRetryDelay,
    }),
    Layer.succeed(QffectStorageTransientRetryPolicy, {
      times: policy.storageTransientRetryTimes,
      baseDelay: policy.storageTransientRetryBaseDelay,
      jitter: policy.storageTransientRetryJitter,
    }),
    Layer.succeed(QffectPollInterval, policy.pollInterval),
    Layer.succeed(QffectLeaseDuration, policy.leaseDuration),
    Layer.succeed(QffectHeartbeatInterval, policy.heartbeatInterval),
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
