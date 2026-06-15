import { Config, ConfigProvider, Effect, Option, Redacted, Schema } from 'effect'

// Centralized environment-variable definitions for the dashboard server. Every
// env var the dashboard reads is declared here as an Effect `Config`, validated
// with `Schema`, and exposed through small typed accessors. Server code must read
// the environment through this module rather than touching `process.env`.

/**
 * `QFFECT_DASHBOARD_POSTGRES_URL` validated as a redacted Postgres connection
 * string.
 *
 * `Schema.Redacted` keeps credentials out of logs and out of config-error
 * messages, while the inner check rejects non-Postgres or malformed URLs. The
 * resulting `Redacted<string>` flows straight into `@effect/sql-pg`.
 */
const isPostgresConnectionUrl = Schema.makeFilter((value: string) => {
  let url: URL
  try {
    url = new URL(value)
  } catch {
    return 'must be a valid URL'
  }
  return url.protocol === 'postgres:' || url.protocol === 'postgresql:'
    ? true
    : 'must use the postgres:// or postgresql:// scheme'
})

// QFFECT_DASHBOARD_POSTGRES_URL: the Postgres connection string for postgres
// mode, validated and kept redacted before it reaches the pg client.
const databaseUrlConfig: Config.Config<Redacted.Redacted<string>> = Config.schema(
  Schema.Redacted(Schema.String.check(isPostgresConnectionUrl)),
  'QFFECT_DASHBOARD_POSTGRES_URL',
)

// QFFECT_DASHBOARD_POSTGRES_URL (presence only): its mere presence selects
// Postgres mode; the value is fully validated later, when a connection is built.
const databaseUrlPresent: Config.Config<Option.Option<string>> = Config.string('QFFECT_DASHBOARD_POSTGRES_URL').pipe(
  Config.option,
)

// Read-only when either the server flag or its VITE_-prefixed alias is set. Both
// default to false, so the dashboard is read-write unless a flag opts in.
const readOnlyFlag = (name: string): Config.Config<boolean> => Config.boolean(name).pipe(Config.withDefault(false))

const readOnlyConfig: Config.Config<boolean> = Config.all([
  // QFFECT_DASHBOARD_READONLY: server-side switch that disables mutating controls.
  readOnlyFlag('QFFECT_DASHBOARD_READONLY'),
  // VITE_QFFECT_DASHBOARD_READONLY: the same switch, for setups that only forward VITE_ vars.
  readOnlyFlag('VITE_QFFECT_DASHBOARD_READONLY'),
]).pipe(Config.map(([server, vite]) => server || vite))

// QFFECT_DASHBOARD_SOURCE: explicit source selector, "demo" or "postgres".
const explicitSourceConfig: Config.Config<Option.Option<DashboardSourceMode>> = Config.literals(
  ['demo', 'postgres'],
  'QFFECT_DASHBOARD_SOURCE',
).pipe(Config.option)

// Read each config against a freshly snapshotted `process.env`. The default
// provider snapshots the environment once and caches it, which would defeat both
// live server reads and tests that stub env vars.
const read = <A>(config: Config.Config<A>): A =>
  Effect.runSync(config.pipe(Effect.provideService(ConfigProvider.ConfigProvider, ConfigProvider.fromEnv())))

export type DashboardSourceMode = 'demo' | 'postgres'

/** Whether mutating controls are disabled at the server boundary. */
export const isDashboardReadOnly = (): boolean => read(readOnlyConfig)

/** Postgres when explicitly requested or when `QFFECT_DASHBOARD_POSTGRES_URL` is set, else demo. */
export const dashboardSourceMode = (): DashboardSourceMode =>
  Option.getOrUndefined(read(explicitSourceConfig)) === 'postgres' || Option.isSome(read(databaseUrlPresent))
    ? 'postgres'
    : 'demo'

/**
 * Validated, redacted `QFFECT_DASHBOARD_POSTGRES_URL` for the Postgres client.
 * Throws a `ConfigError` when the variable is missing or not a valid Postgres URL.
 */
export const databaseUrl = (): Redacted.Redacted<string> => read(databaseUrlConfig)
