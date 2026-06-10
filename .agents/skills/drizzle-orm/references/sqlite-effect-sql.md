# SQLite With Effect SQL

Open this before writing or reviewing a SQLite runtime adapter.

## Decision

The pinned Drizzle source does not provide an Effect-backed SQLite Drizzle driver. It has direct SQLite drivers such as `drizzle-orm/node-sqlite`, `drizzle-orm/better-sqlite3`, `drizzle-orm/bun-sqlite`, and `drizzle-orm/durable-sqlite`; do not use those in qffect runtime code because they bypass Effect SQL.

For SQLite runtime work, use Effect SQL directly through the appropriate `@effect/sql-*` package, usually `@effect/sql-sqlite-node` for Node tests and local file databases. Keep the SQL adapter API identical to the PostgreSQL adapter's port.

## Runtime Imports

Allowed SQLite runtime imports:

```ts
import { SqliteClient } from '@effect/sql-sqlite-node'
import { Effect, Schema } from 'effect'
import { SqlClient, SqlSchema } from 'effect/unstable/sql'
```

## Example Shape

```ts
const FindDueJobsRequest = Schema.Struct({
  now: Schema.DateTimeUtcFromString,
})

const QueueJobRow = Schema.Struct({
  id: Schema.String,
  queue_name: Schema.String,
  visible_at: Schema.String,
})

const findDueJobs = SqlSchema.findAll({
  Request: FindDueJobsRequest,
  Result: QueueJobRow,
  execute: ({ now }) =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient

      return yield* sql`
        select id, queue_name, visible_at
        from queue_jobs
        where visible_at <= ${now}
      `
    }),
})

const runnable = findDueJobs({ now }).pipe(Effect.provide(SqliteClient.layer({ filename: ':memory:' })))
```

Use `sql.withTransaction(Effect.gen(...))` for SQLite transactions. Do not use `async` transaction callbacks.

## Dependencies

SQLite adapters need the runtime-specific Effect SQL package, such as `@effect/sql-sqlite-node`, `@effect/sql-libsql`, `@effect/sql-d1`, or `@effect/sql-pglite`. Add dependencies to the narrow adapter package that needs them.
