# Queries, Errors, And Transactions

Open this when implementing adapter methods, mapping database failures, or reviewing SQL behavior.

## Query Rules

- Prefer explicit builder calls: `db.select()`, `db.insert()`, `db.update()`, `db.delete()`, joins, CTEs, and `groupBy`.
- Avoid `db.query.*` relational query APIs unless a local decision proves they are needed.
- Always add `.where(...)` to `update` and `delete` statements unless the method name, test, and local comment make an intentional full-table operation obvious.
- Use transactions for multi-step state changes such as claim, heartbeat, complete, fail, retry, and idempotency reservation.
- Avoid `Promise`, `async`/`await`, and thrown domain failures in adapter implementation. Return `Effect` values and typed errors.

## Raw SQL

Keep raw SQL rare. If a PostgreSQL feature is not expressible through Drizzle, keep schema references in interpolations and decode the row shape immediately.

If SQLite needs raw SQL, use Effect SQL tagged templates with bound parameters and `sql('identifier')` for dynamic identifiers.

## Error Mapping

Map infrastructure errors before they cross the adapter boundary.

- Drizzle PostgreSQL query failures: `EffectDrizzleQueryError`
- Effect SQL driver and transaction failures: `SqlError`
- Drizzle migration setup failures: `MigratorInitError`
- Schema row/request failures: `Schema.SchemaError`

Preserve the original cause and useful metadata, but return qffect-owned adapter errors from ports.

Branch on `SqlError` reasons for retry decisions. Retry transient connection, deadlock, lock timeout, serialization, and statement timeout failures only when the queue operation is idempotent.
