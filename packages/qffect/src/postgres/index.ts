import * as Pg from '@effect/sql-pg/PgClient'
import { Cause, Duration, Effect, Layer, Redacted } from 'effect'
import { QffectStorageError } from '../errors'
import { QffectStorage } from '../storage'
import { migrate, migrations, validateSchema } from './migrations'
import { makeStorage } from './storage'

export type { QffectPostgresMigration } from './migrations'

const migratedStorage = migrate().pipe(Effect.flatMap(() => makeStorage()))
const validatedStorage = validateSchema().pipe(Effect.flatMap(() => makeStorage()))

/**
 * Configuration for the PostgreSQL storage adapter. Every field except
 * `runMigrations` passes through unchanged to `@effect/sql-pg`'s `PgClient`
 * pool configuration.
 */
export interface QffectPostgresConfig {
  readonly url?: Redacted.Redacted
  readonly host?: string
  readonly port?: number
  readonly database?: string
  readonly username?: string
  readonly password?: Redacted.Redacted
  readonly ssl?: boolean
  readonly connectTimeout?: Duration.Input
  readonly idleTimeout?: Duration.Input
  readonly maxConnections?: number
  readonly minConnections?: number
  readonly connectionTTL?: Duration.Input
  readonly applicationName?: string
  readonly spanAttributes?: Record<string, unknown>
  /**
   * Run qffect's built-in versioned migrations when the layer starts.
   * Defaults to `true`. When `false`, the adapter runs no DDL and instead
   * validates at startup that the schema matches this qffect release —
   * ledger versions, step checksums, and required relations — failing the
   * layer with a `QffectStorageError` that names the first divergence.
   */
  readonly runMigrations?: boolean
}

/** `QffectPostgresConfig` minus `url`, which `layerUrl` supplies as its first argument. */
export interface QffectPostgresUrlOptions extends Omit<QffectPostgresConfig, 'url'> {}

const storageLayer = (runMigrations: boolean) =>
  Layer.effect(QffectStorage, runMigrations ? migratedStorage : validatedStorage)

const toPgConfig = ({ runMigrations: _runMigrations, ...config }: QffectPostgresConfig): Pg.PgPoolConfig => config

const mapLayerFailures = <E>(layer: Layer.Layer<QffectStorage, E>): Layer.Layer<QffectStorage, QffectStorageError> =>
  layer.pipe(
    Layer.catchCause((cause) => {
      const squashed = Cause.squash(cause)
      return Layer.effect(
        QffectStorage,
        Effect.fail(
          squashed instanceof QffectStorageError
            ? squashed
            : new QffectStorageError({
                cause: squashed,
                operation: 'postgres layer',
                message: 'PostgreSQL storage layer failed',
              }),
        ),
      )
    }),
  )

// No policy layer here: the adapter reads QffectStorageTransientRetryPolicy
// from the calling fiber per operation, so config-resolved values arrive
// through `Qffect.layer` (which merges the policy layer into its output).
const makeLayer = (config: QffectPostgresConfig): Layer.Layer<QffectStorage, QffectStorageError> =>
  mapLayerFailures(storageLayer(config.runMigrations ?? true).pipe(Layer.provide(Pg.layer(toPgConfig(config)))))

/** PostgreSQL storage adapter, built on `@effect/sql-pg` and Drizzle ORM. */
export const QffectStoragePostgres = {
  /** Builds a `QffectStorage` layer from a full `QffectPostgresConfig`. */
  layerConfig: makeLayer,
  /** Builds a `QffectStorage` layer from a connection URL plus optional overrides. */
  layerUrl: (url: Redacted.Redacted, options: QffectPostgresUrlOptions = {}) => makeLayer({ ...options, url }),
  /**
   * Applies qffect's pending schema migrations and verifies the result.
   * Runs the exact steps the layer would run on startup, so a deploy step
   * with a DDL-capable role can own the schema while the application layer
   * keeps `runMigrations: false`. Requires a `PgClient` (`@effect/sql-pg`).
   */
  migrate,
  /**
   * Verifies, without running any DDL, that the connected database matches
   * this qffect release. This is the check `runMigrations: false` performs
   * on startup, exported for deploy-time preflight gates.
   * Requires a `PgClient` (`@effect/sql-pg`).
   */
  validateSchema,
  /**
   * The adapter's schema migrations as plain SQL artifacts, ascending by
   * version, for deployments where external tooling owns DDL execution.
   * Each artifact is idempotent and records its version in qffect's ledger.
   */
  migrations,
} as const
