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
