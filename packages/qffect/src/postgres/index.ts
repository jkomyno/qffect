import * as Pg from '@effect/sql-pg/PgClient'
import { Cause, Duration, Effect, Layer, Redacted } from 'effect'
import { QffectStorageError } from '../errors'
import { QffectStorage } from '../storage'
import { migrate } from './migrations'
import { makeStorage } from './storage'

const migratedStorage = migrate().pipe(Effect.flatMap(() => makeStorage()))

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
   * Defaults to `true`. When `false`, the adapter assumes the schema is
   * already in place and performs no validation of its own.
   */
  readonly runMigrations?: boolean
}

/** `QffectPostgresConfig` minus `url`, which `layerUrl` supplies as its first argument. */
export interface QffectPostgresUrlOptions extends Omit<QffectPostgresConfig, 'url'> {}

const storageLayer = (runMigrations: boolean) =>
  Layer.effect(QffectStorage, runMigrations ? migratedStorage : makeStorage())

const toPgConfig = ({ runMigrations: _runMigrations, ...config }: QffectPostgresConfig): Pg.PgPoolConfig => config

const mapLayerFailures = <E>(layer: Layer.Layer<QffectStorage, E>): Layer.Layer<QffectStorage, QffectStorageError> =>
  layer.pipe(
    Layer.catchCause((cause) =>
      Layer.effect(
        QffectStorage,
        Effect.fail(
          new QffectStorageError({
            cause: Cause.squash(cause),
            operation: 'postgres layer',
            message: 'PostgreSQL storage layer failed',
          }),
        ),
      ),
    ),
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
} as const
