import * as PgDrizzle from 'drizzle-orm/effect-postgres'
import { Effect } from 'effect'
import { toStorageError } from './errors'
import { migrations } from './schema'

export const migrate = Effect.fn('QffectStoragePostgres.migrate')(function* () {
  const db = yield* PgDrizzle.makeWithDefaults()
  for (const migration of migrations) {
    yield* db.execute(migration).pipe(Effect.mapError(toStorageError('migrate')))
  }
})
