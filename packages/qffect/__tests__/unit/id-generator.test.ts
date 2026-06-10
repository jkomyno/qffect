import { assert, describe, it } from '@effect/vitest'
import { DateTime, Effect } from 'effect'
import { TestClock } from 'effect/testing'
import { ulid } from 'uniku/ulid'
import { QffectIdGenerator } from 'src'

const fixedEpochMillis = Date.UTC(2024, 0, 2, 3, 4, 5, 6)

describe('QffectIdGenerator', () => {
  it.effect('defaults to a ULID that reads and encodes the Effect clock', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      const makeJobId = yield* QffectIdGenerator
      const id = yield* makeJobId()

      assert.isTrue(ulid.isValid(id))
      assert.strictEqual(ulid.timestamp(id), fixedEpochMillis)
    }).pipe(Effect.provide(QffectIdGenerator.layer)),
  )

  it.effect('can be overridden with a custom generator', () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(fixedEpochMillis)
      const makeJobId = yield* QffectIdGenerator
      const id = yield* makeJobId()

      assert.strictEqual(id, `id-${fixedEpochMillis}`)
    }).pipe(
      Effect.provideService(
        QffectIdGenerator,
        Effect.fn('TestQffectIdGenerator.make')(function* () {
          const now = yield* DateTime.now
          return `id-${DateTime.toEpochMillis(now)}`
        }),
      ),
    ),
  )
})
