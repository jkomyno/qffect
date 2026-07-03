import * as Pg from '@effect/sql-pg/PgClient'
import { Cause, Effect, Layer, Redacted } from 'effect'
import { QffectStorageError } from '../errors'
import { QffectStorage } from '../storage'
import { deleteTerminalJob, inspectJobs, inspectSchemaStatus, inspectThroughput, replayTerminalJob } from './admin'
import { migrate, migrations, validateSchema } from './migrations'
import { makeStorage } from './storage'

export type {
  QffectPostgresDeleteTerminalJobOptions,
  QffectPostgresDeleteTerminalJobResult,
  QffectPostgresInspectedJob,
  QffectPostgresInspectJobsOptions,
  QffectPostgresInspectThroughputOptions,
  QffectPostgresReplayTerminalJobOptions,
  QffectPostgresReplayTerminalJobResult,
  QffectPostgresSchemaStatus,
  QffectPostgresThroughput,
} from './admin'
export type { QffectPostgresMigration } from './migrations'

const migratedStorage = migrate().pipe(Effect.flatMap(() => makeStorage()))
const validatedStorage = validateSchema().pipe(Effect.flatMap(() => makeStorage()))

/**
 * The options qffect itself owns for the PostgreSQL adapter. Everything about
 * the connection — pool sizing, TLS, timeouts — belongs to `@effect/sql-pg`'s
 * `PgClient` configuration, not here.
 */
export interface QffectPostgresOptions {
  /**
   * Whether the layer runs qffect's built-in versioned migrations on startup.
   * When `false`, the adapter runs no DDL and instead validates that the
   * schema matches this qffect release — ledger versions, step checksums,
   * and required relations — failing the layer with a `QffectStorageError`
   * that names the first divergence.
   *
   * The default follows connection ownership. `layerConfig` and `layerUrl`
   * open their own connection, so they default to `true`. `layer` borrows a
   * `PgClient` provided from context — running DDL on a pool the application
   * owns is a stronger action, so it defaults to `false` and validates
   * instead; pass `{ runMigrations: true }` to opt in.
   */
  readonly runMigrations?: boolean
}

/**
 * Self-contained configuration for the PostgreSQL adapter: `@effect/sql-pg`'s
 * full `PgPoolConfig` plus the qffect-owned `runMigrations`. The connection
 * fields are upstream's own type, so anything `PgClient` accepts — now or in
 * a future `@effect/sql-pg` release — is accepted here unchanged.
 */
export interface QffectPostgresConfig extends Pg.PgPoolConfig, QffectPostgresOptions {}

/** `QffectPostgresConfig` minus `url`, which `layerUrl` supplies as its first argument. */
export interface QffectPostgresUrlOptions extends Omit<QffectPostgresConfig, 'url'> {}

const storageLayer = (runMigrations: boolean) =>
  Layer.effect(QffectStorage, runMigrations ? migratedStorage : validatedStorage)

const toPgConfig = ({ runMigrations: _runMigrations, ...config }: QffectPostgresConfig): Pg.PgPoolConfig => config

const mapLayerFailures = <E, R>(
  layer: Layer.Layer<QffectStorage, E, R>,
): Layer.Layer<QffectStorage, QffectStorageError, R> =>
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
const makeOwnedLayer = (config: QffectPostgresConfig): Layer.Layer<QffectStorage, QffectStorageError> =>
  mapLayerFailures(storageLayer(config.runMigrations ?? true).pipe(Layer.provide(Pg.layer(toPgConfig(config)))))

/** PostgreSQL storage adapter, built on `@effect/sql-pg` and Drizzle ORM. */
export const QffectStoragePostgres = {
  /**
   * Builds a `QffectStorage` layer on a `PgClient` provided from context, so
   * an application already running `@effect/sql-pg` shares its pool instead
   * of qffect opening a second one. Because the connection belongs to the
   * application, `runMigrations` defaults to `false` here: the layer
   * validates the schema on startup and runs no DDL unless asked to.
   */
  layer: (options: QffectPostgresOptions = {}): Layer.Layer<QffectStorage, QffectStorageError, Pg.PgClient> =>
    mapLayerFailures(storageLayer(options.runMigrations ?? false)),
  /**
   * Builds a self-contained `QffectStorage` layer that opens its own
   * connection from a full `QffectPostgresConfig`. Because qffect owns the
   * connection, `runMigrations` defaults to `true`.
   */
  layerConfig: makeOwnedLayer,
  /**
   * Builds a self-contained `QffectStorage` layer from a connection URL plus
   * optional overrides. Because qffect owns the connection, `runMigrations`
   * defaults to `true`.
   */
  layerUrl: (
    url: Redacted.Redacted,
    options: QffectPostgresUrlOptions = {},
  ): Layer.Layer<QffectStorage, QffectStorageError> => makeOwnedLayer({ ...options, url }),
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
  /**
   * Reads retained job rows through qffect-owned DTOs for admin and dashboard
   * use. Requires a `PgClient` (`@effect/sql-pg`).
   */
  inspectJobs,
  /**
   * Reads the qffect migration ledger and validates it against this release.
   * Requires a `PgClient` (`@effect/sql-pg`).
   */
  inspectSchemaStatus,
  /**
   * Counts jobs that reached a terminal state within a trailing window, for
   * throughput readouts. Uses exact database counts served by the partial settle
   * timestamp indexes, then returns safe JavaScript integers. Requires a
   * `PgClient` (`@effect/sql-pg`).
   */
  inspectThroughput,
  /**
   * Replays one retained terminal job as a fresh queued row by cloning its
   * already-encoded payload and retry-policy snapshot. Requires a `PgClient`;
   * the ambient `QffectIdGenerator` reference supplies the job id unless
   * overridden.
   */
  replayTerminalJob,
  /**
   * Deletes one retained terminal row, leaving queued and running rows
   * untouched. Requires a `PgClient` (`@effect/sql-pg`).
   */
  deleteTerminalJob,
} as const
