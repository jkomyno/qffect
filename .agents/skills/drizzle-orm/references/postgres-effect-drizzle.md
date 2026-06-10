# PostgreSQL Effect Drizzle

Open this before writing or reviewing a PostgreSQL persistence adapter.

## Decision

Use Drizzle through `drizzle-orm/effect-postgres` only. It builds an Effect-yieldable `EffectPgDatabase` from `@effect/sql-pg/PgClient`. Query failures are `EffectDrizzleQueryError`; transactions can also fail with `SqlError`.

## Runtime Imports

Allowed runtime imports for a PostgreSQL adapter:

```ts
import { PgClient } from '@effect/sql-pg'
import { eq } from 'drizzle-orm'
import * as PgDrizzle from 'drizzle-orm/effect-postgres'
import { pgTable, text, timestamp, uniqueIndex } from 'drizzle-orm/pg-core'
import { Effect, Redacted } from 'effect'
```

`drizzle-orm/effect-postgres` config does not accept the classic `schema` option in the pinned source. Import table constants directly for builder queries. Pass `relations` only if a later adapter deliberately uses relation config.

## Example Shape

```ts
const program = Effect.gen(function* () {
  const db = yield* PgDrizzle.makeWithDefaults()

  const rows = yield* db.select().from(queueJobs).where(eq(queueJobs.queueName, 'default'))

  return rows
})

const LivePg = PgClient.layer({
  url: Redacted.make(databaseUrl),
})

const runnable = program.pipe(Effect.provide(LivePg))
```

## Dependencies

PostgreSQL adapters need `@effect/sql-pg` at the same pinned Effect version before `drizzle-orm/effect-postgres` can run. Add the dependency to the adapter package, not to domain packages.
