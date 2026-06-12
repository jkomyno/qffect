---
'qffect': minor
---

The PostgreSQL adapter now shares the application's `PgClient` and stops curating `@effect/sql-pg`'s configuration.

New primary constructor: `QffectStoragePostgres.layer(options?)` requires a `PgClient` from context, so applications already running `@effect/sql-pg` reuse one pool instead of qffect opening a second. Because the connection belongs to the application, `runMigrations` defaults to `false` there — the layer validates the schema on startup and runs no DDL unless asked with `{ runMigrations: true }`. The self-contained `layerUrl` and `layerConfig` constructors own their connection and keep defaulting to `true`.

`QffectPostgresConfig` no longer re-declares connection fields: it now extends `@effect/sql-pg`'s `PgPoolConfig` plus the new qffect-owned `QffectPostgresOptions` (`runMigrations`). Every option `PgClient` accepts — including ones added by future `@effect/sql-pg` releases — passes through unchanged; `ssl` widens from `boolean` to upstream's `boolean | ConnectionOptions`.

Installing `@effect/sql-pg` and `drizzle-orm` (qffect's optional peers) remains the complete setup for `qffect/postgres`; the `pg` driver ships with `@effect/sql-pg`.
