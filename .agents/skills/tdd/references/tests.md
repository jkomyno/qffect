# Tests

Use the local `testing` skill as the source of truth for Vitest and Effect v4 test APIs. This file only adds the TDD decision layer.

## Good Behavior Tests

Good tests exercise a public behavior through a public API or service port. They survive internal refactors because they assert outcomes, not call plumbing.

```ts
import { assert, describe, it } from '@effect/vitest'
import { assertTrue } from '@effect/vitest/utils'
import { Effect, Exit, Schema } from 'effect'

class EmptyName extends Schema.TaggedErrorClass<EmptyName>()('EmptyName', {
  input: Schema.String,
}) {}

const makeName = Effect.fn('Name.make')(function* (input: string) {
  const trimmed = input.trim()
  if (trimmed.length === 0) {
    return yield* new EmptyName({ input })
  }
  return trimmed
})

describe('Name.make', () => {
  it.effect('trims valid names', () =>
    Effect.gen(function* () {
      const name = yield* makeName(' ada ')
      assert.strictEqual(name, 'ada')
    }),
  )

  it.effect('rejects blank names as a typed failure', () =>
    Effect.gen(function* () {
      const exit = yield* Effect.exit(makeName('   '))
      // Assertion function, not assert.isTrue: the check narrows `exit`, so
      // scenario assertions never need a conditional around them.
      assertTrue(Exit.isFailure(exit))

      const input = yield* makeName('   ').pipe(Effect.catchTag('EmptyName', (error) => Effect.succeed(error.input)))
      assert.strictEqual(input, '   ')
    }),
  )
})
```

## Bad TDD Tests

Avoid tests that lock in implementation details:

- asserting that an internal helper was called
- mocking a module owned by the package under test
- checking private function names, call order, or transient data structures
- querying an adapter implementation directly when the behavior is retrievable through the public API
- writing tests for imagined future behavior before the current slice is green

## Red Step

The red step must prove the behavior is missing. Run the smallest command that exercises the new test. A red test that fails because of a syntax error, missing import, or wrong setup is not yet a useful red test. Fix the test until it fails because the behavior is not implemented.

## Green Step

Implement the smallest useful path:

- Add the domain model, Schema, tagged error, service method, or adapter method required by the test.
- Keep the implementation honest but narrow. Do not add knobs, branches, or exported helpers for future tests.
- Run the same narrow test until it passes.

## Broadening

After the final green/refactor cycle, broaden verification in this order when relevant:

```bash
pnpm --filter <package-name> test:unit -- path/to/file.test.ts
pnpm --filter <package-name> test:unit
pnpm lint:ci
pnpm typecheck
pnpm test
pnpm build
```

Use the package's actual scripts. If the package cannot accept a file path, use the nearest available package-level test script.
