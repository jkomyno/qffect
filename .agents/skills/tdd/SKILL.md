---
name: tdd
description: Effect-first test-driven development for TypeScript/qffect. Use when building features or fixing bugs test-first, when the user mentions TDD or red-green-refactor, when adding integration or behavior tests before implementation, or when designing Effect v4 services, layers, typed errors, and Schema-backed boundaries through tests.
---

# Test-Driven Development

## Core Rule

Drive one observable behavior at a time through the public interface. Keep tests about what the system does, not how internal collaborators are arranged.

For qffect and Effect code, observable behavior usually means:

- a returned success value
- a typed failure in the Effect error channel
- decoded or encoded Schema data at a boundary
- state retrievable through a public API or service port
- messages, rows, or side effects visible through an adapter boundary

Do not write a batch of speculative tests before implementation. Use a vertical loop:

```text
RED: write one failing behavior test
GREEN: implement the smallest Effect-first slice that passes
REFACTOR: improve names, boundaries, services, layers, and duplication while green
```

## Before The First Test

Read supporting skills only for the decision at hand:

- Read `../testing/SKILL.md` when choosing Vitest or `@effect/vitest` APIs, command shape, assertion style, time/random controls, property tests, mocks, or test layers.
- Read `../effect-4/SKILL.md` when adding or changing code that imports `effect` or `@effect/*`.
- Read `../effect-4/references/core-patterns.md` when designing services, layers, typed errors, resources, or entrypoints.

Inspect the package's scripts and existing tests first. Prefer the narrowest command that can prove the current red or green step, then broaden before handoff when the change touches shared behavior.

## Workflow

1. Choose the next behavior.
   - Name the behavior in domain language from the codebase.
   - Prefer public package exports, use cases, or service ports over private helpers.
   - If the interface is unclear, design the smallest public surface that can express the behavior.

2. Write exactly one failing test.
   - Use the repo's Effect-aware test runner for Effect-returning code; read `../testing/SKILL.md` for exact APIs.
   - Assert typed failures through public domain outcomes or Effect-aware assertion helpers.
   - Provide dependencies with test layers, not internal module mocks.
   - Run the narrow test and confirm it fails for the expected reason.

3. Make it pass.
   - Implement only the behavior under test.
   - Use Effect-first implementation patterns, Schema-backed domain models, typed errors, and service ports/layers.
   - Read `../effect-4/SKILL.md` for exact syntax.
   - Keep infrastructure behind adapters. Do not leak Drizzle, transport, clock, random, or config details into domain modules.
   - Run the narrow test and confirm it passes.

4. Refactor while green.
   - Remove duplication, improve names, deepen modules, and tighten service boundaries.
   - Keep tests on the public behavior unless the public behavior changes.
   - Run the narrow test after each meaningful refactor.

5. Repeat for the next behavior.
   - Add the next test only after the current behavior is green.
   - Broaden to package or repo checks before finishing the task.

## Reference Map

Open only the reference needed for the current decision:

| File                                                  | Open when                                                                                               |
| ----------------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| [tests.md](references/tests.md)                       | Choosing test shape, assertion style, and red-green examples for Effect code                            |
| [interface-design.md](references/interface-design.md) | Designing public APIs, service ports, and layers for testability                                        |
| [mocking.md](references/mocking.md)                   | Deciding whether to use test layers, `vi.spyOn`, fake adapters, clocks, random, or a real test database |
| [refactoring.md](references/refactoring.md)           | Refactoring after green without invalidating behavior tests                                             |
| [deep-modules.md](references/deep-modules.md)         | Keeping interfaces small while hiding Effect implementation depth                                       |

## Cycle Checklist

```text
[ ] One behavior, one test
[ ] Test uses the public interface or service port
[ ] Test would survive an internal refactor
[ ] Expected failures are typed errors, not thrown exceptions
[ ] Dependencies are provided through services/layers
[ ] No live time, random, env, network, or filesystem unless intentional
[ ] Implementation is minimal for the current test
[ ] Refactoring happens only after green
```
