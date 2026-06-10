---
name: drizzle-orm
description: qffect Drizzle ORM and Effect SQL guidance. Use when adding or reviewing SQL persistence adapters, Drizzle table schemas, migrations, query code, dependency wiring, or database tests for PostgreSQL or SQLite. Enforces that Drizzle runtime access stays behind qffect adapters and only uses Effect SQL-backed wrappers; direct Drizzle drivers and Drizzle row/query/migration types must not leak into domain modules.
---

# Drizzle ORM

## Core Decision

Follow root `AGENTS.md` for qffect-wide Effect, Schema, adapter, vendor, documentation, and verification rules. This skill only adds SQL persistence routing.

Use Drizzle only as infrastructure. Domain modules must depend on qffect ports and Schema-backed domain values, not Drizzle rows, query builders, database handles, or migration details.

## Runtime Routing

- For PostgreSQL runtime adapters, use `drizzle-orm/effect-postgres` with Effect SQL's PostgreSQL client. Read [postgres-effect-drizzle.md](references/postgres-effect-drizzle.md) before implementation or review.
- For SQLite runtime adapters, do not use direct Drizzle SQLite drivers. Use Effect SQL directly until an Effect-backed Drizzle SQLite driver exists. Read [sqlite-effect-sql.md](references/sqlite-effect-sql.md).
- For table declarations, row decoding, IDs, naming, and dependency placement, read [schema-and-rows.md](references/schema-and-rows.md).
- For builder usage, raw SQL, transactions, error mapping, and retry decisions, read [query-errors-transactions.md](references/query-errors-transactions.md).
- For pinned versions, vendored source locations, and API search commands, read [vendor-map.md](references/vendor-map.md).

## Adapter Boundaries

- Keep Drizzle imports inside SQL adapter, migration, or test-support modules.
- Decode rows at the adapter boundary with Effect Schema or adapter-local row decoders.
- Return domain types and qffect-owned typed adapter errors from ports.
- Do not export `typeof table.$inferSelect`, `typeof table.$inferInsert`, Drizzle table objects, database handles, query builders, migration details, or Drizzle errors from public or domain modules.
- Add database dependencies only to the narrow adapter package that needs them, using the pnpm catalog.

## Pairing

- Pair with `.agents/skills/effect-4` for code that imports `effect` or `@effect/*`.
- Pair with `.agents/skills/typescript` for exported API, typecheck, `isolatedDeclarations`, or unsafe-boundary changes.
- Pair with `.agents/skills/testing` for database tests, test layers, integration tests, or failing test triage.

## Verification

Inspect the package scripts and run the narrowest relevant command while iterating. Before handoff for code changes, follow the full verification set in root `AGENTS.md`.
