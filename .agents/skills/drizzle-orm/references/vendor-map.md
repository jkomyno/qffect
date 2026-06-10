# Vendor Map

Open this when an API detail is uncertain or examples may drift from the pinned versions.

## Pinned Versions

Pinned versions live in `pnpm-workspace.yaml`:

- `drizzle-orm@1.0.0-rc.4-5d5b77c`
- `effect@4.0.0-beta.78`

## Source Locations

- PostgreSQL Drizzle Effect driver: `vendor/drizzle-orm/drizzle-orm/src/effect-postgres/`
- Drizzle Effect query/error plumbing: `vendor/drizzle-orm/drizzle-orm/src/effect-core/`
- Drizzle PostgreSQL Effect builders: `vendor/drizzle-orm/drizzle-orm/src/pg-core/effect/`
- Drizzle Effect Postgres type tests: `vendor/drizzle-orm/drizzle-orm/type-tests/pg/effect.ts`
- Effect generic SQL API: `vendor/effect/packages/effect/src/unstable/sql/`
- Effect PostgreSQL client: `vendor/effect/packages/sql/pg/src/PgClient.ts`
- Effect SQLite clients: `vendor/effect/packages/sql/sqlite-node/src/SqliteClient.ts`, `vendor/effect/packages/sql/libsql/`, `vendor/effect/packages/sql/d1/`, `vendor/effect/packages/sql/pglite/`

## Search Commands

```bash
rg -n "export const makeWithDefaults|class EffectPgDatabase" vendor/drizzle-orm/drizzle-orm/src/effect-postgres vendor/drizzle-orm/drizzle-orm/src/pg-core/effect
rg -n "export const layer|export const layerConfig|withTransaction" vendor/effect/packages/sql vendor/effect/packages/effect/src/unstable/sql
rg -n "effect-sqlite|EffectSqlite|SqliteEffect" vendor/drizzle-orm/drizzle-orm/src vendor/drizzle-orm/drizzle-orm/type-tests
```

Vendor files are read-only reference material under the root `AGENTS.md` rules.
