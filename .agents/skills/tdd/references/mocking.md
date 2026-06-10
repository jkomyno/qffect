# Mocking

In Effect-first TDD, prefer dependency injection through services and layers over mocking modules.

## Use Test Layers For Boundaries

Use `Layer.succeed` or `Layer.effect` for fake services:

```ts
import { Context, Effect, Layer } from 'effect'

class Ids extends Context.Service<
  Ids,
  {
    readonly next: Effect.Effect<string>
  }
>()('qffect/test/Ids') {}

const FixedIds = Layer.succeed(
  Ids,
  Ids.of({
    next: Effect.succeed('job-1'),
  }),
)
```

This keeps the test focused on behavior while still controlling nondeterminism.

## What To Replace

Replace only system boundaries:

- remote APIs
- persistence adapters
- filesystem
- config and environment
- time and sleeps
- randomness and generated IDs
- process or worker execution

Use `TestClock` and `TestRandom` from `effect/testing` when the code uses Effect time or random services. Use a real temporary database for adapter integration tests when the adapter behavior matters; otherwise use a port-level test layer.

## What Not To Mock

Do not mock:

- package-internal modules just to assert calls
- private helpers
- domain constructors or schemas
- service ports owned by the same unit when a higher-level public behavior can exercise them
- Drizzle row/query types in domain tests

If a test needs a complicated mock with conditionals, the service interface is probably too generic. Split the port into domain-specific methods.

## When `vi` Is Acceptable

Use Vitest spies and stubs for non-Effect imperative seams or runtime globals that are already external to the unit under test. Prefer `vi.spyOn` over broad `vi.mock`. Keep `vi.mock` for cases where the dependency cannot be provided through an Effect service and the test still verifies public behavior.

Do not use call counts as the main assertion unless the observable behavior is the interaction itself, such as an adapter invoking a third-party SDK method with a documented payload.
