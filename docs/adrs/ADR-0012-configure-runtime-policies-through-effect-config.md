# ADR-0012: Configure runtime policies through Effect Config

- Date: 2026-06-11
- Status: Accepted, amended by [ADR-0019](./ADR-0019-use-data-shaped-retry-backoff-strategies.md) (default job retry policy uses data-shaped backoff; `defaultJobAttempts` / `QFFECT_DEFAULT_JOB_ATTEMPTS` renamed to `defaultJobRetryAttempts` / `QFFECT_DEFAULT_JOB_RETRY_ATTEMPTS`)
- Amends: [ADR-0009](./ADR-0009-configure-runtime-via-context-references.md), [ADR-0011](./ADR-0011-storage-adapter-error-classification-and-retry.md)

## Context

ADR-0009 moved runtime-wide choices such as ID generation, idle polling, and
job retry delay handling into Effect services and references. ADR-0011 then
made PostgreSQL storage retry behavior explicit, but kept the retry count,
delay, and jitter as adapter-private constants.

That gave the first runtime explicit behavior, but it split shared policy
values across job definitions, context references, and
backend-local hardcoded constants. Future backends would have to copy those
defaults or invent their own, and deployments would have no uniform way to
change operational timing without replacing services by hand.

The current `Context.Reference` values remain useful as Effect-native
programmatic override points for tests, embedded runtimes, and request-local
experiments. They are not, by themselves, a deployment configuration boundary:
they do not parse environment input, express source precedence, validate
cross-field timing invariants, or make storage retry budgets consistent across
adapters.

qffect needs one shared policy surface for defaults that affect runtime
behavior across memory, PostgreSQL, and future storage adapters. The surface
must preserve sane built-in defaults, keep programmatic Effect overrides
available, and allow deployment-specific `QFFECT_` environment overrides.

## Decision

Introduce a shared qffect runtime policy configuration surface for runtime and
backend policies. The implementation resolves that surface in an Effect layer
with Effect v4 `Config`, validates the resolved values, and exposes the
normalized result through the qffect-owned Effect references — context keys
with built-in defaults. Runtime code consumes those typed qffect values; it
must not read `process.env`, parse raw strings, or call `Config` directly
inside enqueue, claim, heartbeat, or worker loops.

The config schema is Effect v4-native. It may use `Config.schema` or
`Config.all`, `Config.duration` for duration fields, `Config.boolean` for
boolean fields, and Schema checks for integer ranges and cross-field validation.
Default environment resolution reads the `QFFECT_` variables listed below.
Tests and embedding applications may pass an explicit `ConfigProvider`
(`fromUnknown`, `.env`, directory-backed, or custom providers) through
`QffectRuntimePolicies.layerProvider(provider)`, but qffect's policy schema
remains the parser and validator.

Missing config values use built-in defaults. Present but invalid config values
fail configuration resolution instead of being ignored, clamped, or replaced by
defaults. This follows Effect `Config.withDefault` semantics: defaults cover
missing data, not malformed data. Raw config and schema failures surface as
Effect `ConfigError`s during layer construction. Cross-field policy invariant
failures that are not expressible as single-field config validation should use a
qffect-owned Schema-backed tagged error and also fail during layer construction.

Explicit programmatic qffect policy layers or context values take precedence
when callers provide them. Config-derived values are the default deployment
input and override only missing built-in defaults. Backend-specific code may
keep backend-specific retryability predicates, because only an adapter can know
which infrastructure failures are transient, but it must not keep private
hardcoded values for shared policies.

The initial shared policy keys are:

| Policy key                       | Default      | Environment variable                        |
| -------------------------------- | ------------ | ------------------------------------------- |
| `defaultJobAttempts`             | `1`          | `QFFECT_DEFAULT_JOB_ATTEMPTS`               |
| `defaultJobRetryDelay`           | `0 millis`   | `QFFECT_DEFAULT_JOB_RETRY_DELAY`            |
| `storageTransientRetryTimes`     | `3`          | `QFFECT_STORAGE_TRANSIENT_RETRY_TIMES`      |
| `storageTransientRetryBaseDelay` | `1 second`   | `QFFECT_STORAGE_TRANSIENT_RETRY_BASE_DELAY` |
| `storageTransientRetryJitter`    | `true`       | `QFFECT_STORAGE_TRANSIENT_RETRY_JITTER`     |
| `pollInterval`                   | `1 second`   | `QFFECT_POLL_INTERVAL`                      |
| `leaseDuration`                  | `30 seconds` | `QFFECT_LEASE_DURATION`                     |
| `heartbeatInterval`              | `10 seconds` | `QFFECT_HEARTBEAT_INTERVAL`                 |

Duration environment values use Effect's duration config parsing, so values
such as `500 millis`, `1 second`, and `30 seconds` are valid. Boolean values
use Effect's boolean config parsing.

Default job retry resolution is:

1. A job retry policy overrides its queue retry policy.
2. A queue retry policy overrides the global default job retry policy.

The global default job retry policy is the fallback used when neither the job
nor its queue declares `retry`. It is composed from `defaultJobAttempts` and
`defaultJobRetryDelay`.

Policy value source precedence is:

1. Explicit programmatic qffect policy layers or context values.
2. Values resolved from the active `ConfigProvider`.
3. Built-in qffect defaults.

Adapter retryability classification remains adapter-owned and is not a policy
source. The shared policy controls retry budgets and timing; the adapter still
decides which infrastructure causes may use that budget.

Validation must reject:

- non-integer or non-positive attempt and retry counts;
- negative durations;
- zero durations except where zero is explicitly meaningful, such as
  `defaultJobRetryDelay`;
- `heartbeatInterval >= leaseDuration`;
- storage transient retry schedules whose maximum retry budget no longer stays
  below the heartbeat and lease safety envelope.

The storage transient retry budget constraint preserves the ADR-0011 safety
property: heartbeat retry must not outlive the lease it is trying to renew.
Changing retry count, base delay, or jitter must keep a conservative maximum
schedule budget well below `leaseDuration - heartbeatInterval`.

Every backend must consume the shared policy values for the policies it
implements. The memory backend uses the runtime defaults for job retry, polling,
lease, and heartbeat behavior. The PostgreSQL backend uses the shared storage
transient retry count, base delay, and jitter while retaining its own
retryability classifier. Future backends must follow the same rule or document
why a policy does not apply to that backend.

## Consequences

ADR-0009 remains the source for moving cross-cutting runtime choices into
Effect-provided services, but the values for shared policies now come from a
validated policy configuration surface rather than independent references or
implicit defaults.

ADR-0011 remains the source for storage error classification and bounded retry
discipline, but its statement that storage retry count and delay are
adapter-internal constants is amended. The classification predicate and covered
operations stay adapter-owned; shared timing and retry budget values do not.

Invalid `QFFECT_` environment values become startup/configuration failures. This
is intentional: a present malformed value means the deployment is
misconfigured, not that qffect should silently fall back to defaults.

The initial implementation adds the config-backed policy layer, policy services,
default job retry fallback, storage transient retry policy wiring, README
coverage, and tests for defaults, environment overrides, programmatic
overrides, precedence, invalid config, and timing invariants. It does not add
migrations or change the persisted storage schema.
