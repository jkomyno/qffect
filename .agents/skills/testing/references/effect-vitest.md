# Effect Vitest

Open this when writing `@effect/vitest` tests, checking v4 test APIs, or asserting typed Effect failures.

If `@effect/vitest` is not already installed, add it at the same beta version as `effect` instead of using a floating `@beta` range. In qffect, keep shared dependency versions in the pnpm catalog.

Use the v4 surface from the pinned vendor source:

- `import { assert, describe, it, layer } from "@effect/vitest"`
- `import { TestClock, FastCheck } from "effect/testing"`
- `it.effect(...)` for Effects with test services and automatic scoping.
- `it.live(...)` only when the test intentionally uses live runtime services.
- `it.effect.each(...)`, `it.effect.skip(...)`, `it.effect.only(...)`, `it.effect.fails(...)`, `it.effect.prop(...)` for Effect tests.
- `layer(TestLayer)("name", (it) => { ... })` or `it.layer(...)` for shared test layers.

Do not teach stale APIs such as `it.scoped` or `it.scopedLive`; they are not exported by the pinned v4 beta package. When uncertain, check `vendor/effect/packages/vitest/src/index.ts` and `vendor/effect/packages/vitest/src/internal/internal.ts`.

```ts
import { assert, describe, it } from '@effect/vitest'
import { Effect, Exit, Schema } from 'effect'

class DivideByZero extends Schema.TaggedErrorClass<DivideByZero>()('DivideByZero', {
  divisor: Schema.Number,
}) {}

const divide = Effect.fn('divide')(function* (a: number, b: number) {
  if (b === 0) {
    return yield* new DivideByZero({ divisor: b })
  }
  return a / b
})

describe('divide', () => {
  it.effect('returns the quotient', () =>
    Effect.gen(function* () {
      const result = yield* divide(6, 3)
      assert.strictEqual(result, 2)
    }),
  )

  it.effect('exposes typed failures', () =>
    Effect.gen(function* () {
      const exit = yield* Effect.exit(divide(6, 0))
      assert.isTrue(Exit.isFailure(exit))

      const recovered = yield* divide(6, 0).pipe(
        Effect.catchTag('DivideByZero', (error) => Effect.succeed(error.divisor)),
      )
      assert.strictEqual(recovered, 0)
    }),
  )
})
```
