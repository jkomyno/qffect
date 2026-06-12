# ADR-0014: Adapter config ownership and shared clients

- Date: 2026-06-12
- Status: Accepted
- Extends: [ADR-0010](./ADR-0010-productionize-storage-with-postgresql.md), [ADR-0013](./ADR-0013-schema-migration-ownership-and-validation.md)

## Context

`QffectPostgresConfig` hand-declared thirteen connection and pool fields —
`url`, `host`, `port`, `database`, credentials, TLS, timeouts, pool sizing,
`applicationName`, `spanAttributes` — and passed them through unchanged to
`@effect/sql-pg`'s `PgClient` pool configuration. Only one field in the
interface, `runMigrations`, was a qffect decision.

That shape had three costs:

1. **Drift by construction.** When `@effect/sql-pg` adds or changes a pool
   option, qffect users cannot reach it until the field is copied here.
   qffect curates someone else's configuration surface forever.
2. **False ownership.** The interface read as fourteen fields of qffect API
   when thirteen of them were upstream's, restated.
3. **It does not scale to more backends.** A future SQLite adapter would
   repeat the exercise against `@effect/sql-sqlite-*`'s entirely disjoint
   options (filename, WAL, busy timeout). Every backend would hand-copy its
   driver's config, and the adapters' config types would share nothing but
   `runMigrations`.

There was also no way to reuse a connection: an application already running
`@effect/sql-pg` had to let qffect open a second pool, even though
`QffectStoragePostgres.migrate` and `validateSchema` (ADR-0013) already
demonstrated the alternative — they require a `PgClient` from context rather
than building one.

## Decision

qffect's adapter configuration owns only qffect's decisions; the connection
belongs to the backend's own library.

- `QffectPostgresOptions` is the qffect-owned surface: `runMigrations` alone
  today.
- `QffectPostgresConfig` no longer re-declares connection fields. It extends
  `@effect/sql-pg`'s `PgPoolConfig` plus `QffectPostgresOptions`, so anything
  `PgClient` accepts — now or in a future release — is accepted unchanged.
- A new primary constructor, `QffectStoragePostgres.layer(options?)`, requires
  a `PgClient` from context. Applications already running `@effect/sql-pg`
  share one pool; qffect adds nothing to the connection story.
- `layerUrl` and `layerConfig` remain as the self-contained constructors for
  applications that want qffect to own the connection.

`runMigrations` defaults by connection ownership:

- `layerUrl` / `layerConfig` open their own connection → defaults to `true`.
  A self-contained adapter that owns its connection may own its schema.
- `layer` borrows the application's `PgClient` → defaults to `false`. Running
  DDL on a pool the application owns is a stronger action than running it on
  one qffect opened itself, so the shared-client layer validates the schema
  on startup (the ADR-0013 check) and runs no DDL unless asked to with an
  explicit `{ runMigrations: true }`.

Dependency packaging is unchanged and now documented as the contract:
`@effect/sql-pg` and `drizzle-orm` stay optional peer dependencies that only
`qffect/postgres` touches, and the `pg` driver arrives as a regular dependency
of `@effect/sql-pg`, so the two declared peers are the complete install story.

## Consequences

- Upstream pool options can no longer drift: `QffectPostgresConfig` tracks
  `PgPoolConfig` by extension, not by copy. The `ssl` field widens from
  `boolean` to upstream's `boolean | ConnectionOptions`, a compatible change.
- Future backends follow the same recipe — require the backend library's
  client from context, plus a small options bag of qffect-owned decisions —
  so adding SQLite means a new client requirement and the same
  `runMigrations` semantics, not a new hand-copied config type.
- A defaulted behavior now depends on which constructor built the layer.
  The asymmetry is deliberate and documented on every constructor, but a
  deployment that switches from `layerUrl` to `layer` without reading the
  docs will fail fast at startup with the ADR-0013 validation error naming
  the remediation — a loud failure, not silent divergence.
- Integration tests pin all three behaviors: the shared-client default
  validates and runs no DDL, serves storage once the schema is owned
  elsewhere, and migrates when explicitly asked.

## Links

- [ADR-0010: Productionize storage with PostgreSQL](./ADR-0010-productionize-storage-with-postgresql.md)
- [ADR-0013: Schema migration ownership and validation](./ADR-0013-schema-migration-ownership-and-validation.md)
