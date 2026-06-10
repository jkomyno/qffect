# Refactoring

Refactor only while the current behavior tests are green.

## Effect-Specific Refactors

Look for these after a green step:

- Replace ad hoc effect-returning lambdas with named `Effect.fn` functions.
- Move expected failures into `Schema.TaggedErrorClass` types.
- Move adapter construction into `Layer.effect`.
- Replace hidden `Date.now`, `Math.random`, `process.env`, fetch, filesystem, or database access with service ports.
- Replace generic service methods with domain-specific methods that produce simpler test layers.
- Move Schema decode/encode to process boundaries.
- Map adapter errors into domain errors before they cross into domain modules.

## Preserve Behavior Tests

Keep tests on public behavior while internals move. If refactoring requires rewriting most tests without changing behavior, the tests were too coupled to implementation. Raise them to a public API, use-case, or port-level behavior.

## Step Size

Make one refactor at a time:

```text
green test suite
small refactor
narrow test
next refactor
narrow test
```

Run `pnpm typecheck` after refactors that touch Effect signatures, service layers, exported types, or Schema definitions.

## Stop Conditions

Stop refactoring when:

- the public interface is smaller and clearer
- dependencies are explicit
- typed failures are visible at the right boundary
- tests still read as behavior specifications
- more cleanup would expand beyond the user's requested scope
