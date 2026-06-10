# Interface Design

Effect code is testable when dependencies are explicit services and implementations are supplied as layers.

## Design Rules

1. Depend on service ports, not concrete adapters.
2. Put expected failures in the `E` channel with `Schema.TaggedErrorClass`.
3. Keep service methods small and specific. Avoid generic `execute` or `fetch` methods that force conditional test doubles.
4. Keep method dependencies at `R = never`. A service method can use resources captured by its layer, but callers should not need to provide hidden dependencies per method call.
5. Return values or typed failures. Avoid mutating inputs or throwing for domain-level failures.

## Service Port Shape

Use Effect v4 services and explicit layers. The test supplies a fake implementation through `Layer.succeed` instead of mocking an internal module:

```ts
import { Context, Effect, Layer, Schema } from 'effect'
import { assert, it } from '@effect/vitest'

class JobNotFound extends Schema.TaggedErrorClass<JobNotFound>()('JobNotFound', {
  id: Schema.String,
}) {}

class JobStore extends Context.Service<
  JobStore,
  {
    readonly find: (id: string) => Effect.Effect<{ readonly id: string }, JobNotFound>
  }
>()('qffect/JobStore') {}

const getJob = Effect.fn('Jobs.get')(function* (id: string) {
  const store = yield* JobStore
  return yield* store.find(id)
})

const JobStoreTest = Layer.succeed(
  JobStore,
  JobStore.of({
    find: Effect.fn('JobStoreTest.find')(function* (id: string) {
      if (id === 'known') {
        return { id }
      }
      return yield* new JobNotFound({ id })
    }),
  }),
)

it.effect('retrieves an existing job through the store port', () =>
  Effect.gen(function* () {
    const job = yield* getJob('known').pipe(Effect.provide(JobStoreTest))
    assert.deepStrictEqual(job, { id: 'known' })
  }),
)
```

## Boundary Placement

Put ports at boundaries where behavior crosses into infrastructure:

- persistence
- clocks and timers
- random IDs
- config and environment
- network clients
- filesystem
- worker or runtime execution

Domain code should depend on these ports by yielding services. Adapter layers can depend on Drizzle, SQL clients, platform services, config, or live runtimes, but those details stay out of domain modules and domain tests.

## Public Interface Checklist

```text
[ ] The test can use the interface without private imports
[ ] The interface exposes domain vocabulary, not adapter vocabulary
[ ] Expected failures are named and typed
[ ] Dependencies are services, provided by layers
[ ] Test doubles are small layers, not module mocks
[ ] A future adapter swap would not rewrite domain tests
```
