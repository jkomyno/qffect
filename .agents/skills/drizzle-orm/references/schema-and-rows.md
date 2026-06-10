# Schema And Rows

Open this when defining tables, decoding rows, choosing IDs, or deciding what a SQL adapter may export.

## Records

- Prefer application-owned string IDs for queue records.
- ADR-0007 calls for ULID job IDs, stable job names, queue names, UTC timestamps, typed payload encodings, failure records, and `(job_name, idempotency_key)` uniqueness.
- Keep table and column names `snake_case`.
- Keep TypeScript symbols readable and domain-oriented.

## Table Declarations

- Use `pgTable` for PostgreSQL table declarations in Drizzle-backed adapters.
- Do not add SQLite Drizzle table declarations for runtime code until an Effect-backed SQLite Drizzle adapter exists or a project decision explicitly scopes them to migration generation only.
- Keep table constants adapter-local unless another infrastructure module needs them.

## Row Boundaries

- Decode rows at the adapter boundary with Effect Schema or adapter-local row decoders.
- Return qffect-owned domain values, not raw database rows.
- Use `drizzle-orm/effect-schema` only at adapter boundaries. Domain models should still be explicit Effect Schema values owned by qffect.

## Do Not Export

Do not export these from public or domain modules:

- `typeof table.$inferSelect`
- `typeof table.$inferInsert`
- Drizzle table objects
- Drizzle query builder types
- Drizzle database handles
- migration details
- driver-specific row shapes
