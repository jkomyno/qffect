import * as SqlError from 'effect/unstable/sql/SqlError'
import { assert, describe, it } from '@effect/vitest'
import { Cause } from 'effect'
import { isRetryableStorageCause } from 'src/postgres/errors'

describe('QffectStoragePostgres error helpers', () => {
  it('detects retryable SQL failures directly and through Drizzle query causes', () => {
    const retryable = new SqlError.SqlError({
      reason: new SqlError.DeadlockError({ cause: new Error('deadlock') }),
    })
    const permanent = new SqlError.SqlError({
      reason: new SqlError.UniqueViolation({
        cause: new Error('duplicate'),
        constraint: 'qffect_jobs_pkey',
      }),
    })

    assert.isTrue(isRetryableStorageCause(retryable))
    assert.isTrue(isRetryableStorageCause({ cause: Cause.fail(retryable) }))
    assert.isFalse(isRetryableStorageCause(permanent))
    assert.isFalse(isRetryableStorageCause({ cause: Cause.fail(permanent) }))
  })
})
