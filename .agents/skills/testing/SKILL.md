---
name: testing
description: Vitest and Effect v4 testing guide for TypeScript repos. Use when writing or updating tests, fixing failing tests, improving coverage, setting up mocks, reviewing test quality, or testing Effect code with @effect/vitest, TestClock, TestRandom, layers, services, typed errors, or Schema-backed property tests.
---

# Testing

## Core Posture

Follow root `AGENTS.md` for repo-wide verification, Effect-first boundaries, vendor rules, and adapter separation. This skill adds test-shape and test-tool guidance.

Inspect the package's existing scripts and `vitest.config.ts` before inventing a command or layout. Prefer the narrowest command that exercises the changed behavior, then broaden before handoff when the change touches shared code.

```bash
pnpm --filter <package-name> test:unit
pnpm --filter <package-name> test:unit -- path/to/file.test.ts
```

Use the package's actual scripts. Do not run the full suite first when a focused test can reproduce the issue.

## Test Shape

Use the repo's current layout before adding a new one.

| Kind           | Typical location                     | Notes                                                           |
| -------------- | ------------------------------------ | --------------------------------------------------------------- |
| Unit           | `__tests__/unit/**/*.test.ts`        | Pure logic, simulated ports, no network or real clock           |
| Integration    | `__tests__/integration/**/*.test.ts` | Real adapters or external systems only when explicitly expected |
| Package config | `packages/*/vitest.config.ts`        | Package scripts should delegate to Vitest projects              |

New production files should usually ship with sibling or package-local tests in the same change. If behavior crosses a public boundary, test through the public API instead of private helper calls.

## Principles

1. Test externally observable behavior: returned values, typed failures, persisted rows, emitted messages, rendered output, or public API contracts.
2. Prefer integration-level assertions over white-box param-forwarding tests. Keep low-level tests only when they isolate tricky behavior not covered above.
3. Mock at boundaries: clocks, random, network, persistence, process env, browser globals, and external SDKs.
4. Avoid mocking internal modules just to assert call plumbing.
5. Keep unit tests deterministic. No live network, real timers, random data without a seeded generator, or process-wide state that leaks between tests.
6. Expected failures are data. For Effect code, model failures in the typed error channel and read [effect-vitest.md](references/effect-vitest.md) for exact assertion APIs.
7. Assert type-safely; never branch in a test body. An `if` wrapped around assertions silently skips them when its guard is false. When an assertion must also narrow a union or strip `undefined`, use the narrowing assertion functions from `@effect/vitest/utils` (`assertTrue`, `assertDefined`, `assertInstanceOf`, ...) and assert the scenario's fields unconditionally — see [effect-vitest.md](references/effect-vitest.md).
8. After one or two failed fix attempts, reassess whether the test reveals a product bug, a stale assertion, or low-value coupling.

## Reference Map

Open only the reference needed for the current task:

| File                                                                  | Open when                                                                                    |
| --------------------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| [vitest-basics.md](references/vitest-basics.md)                       | Writing plain Vitest tests, setup/teardown, spies, globals, or module isolation              |
| [effect-vitest.md](references/effect-vitest.md)                       | Writing `@effect/vitest` tests, asserting typed Effect failures, or checking v4 test APIs    |
| [layers-services.md](references/layers-services.md)                   | Providing Effect services with layers or building reusable test service fixtures             |
| [property-tests.md](references/property-tests.md)                     | Adding Schema-backed property tests or custom generators                                     |
| [time-and-troubleshooting.md](references/time-and-troubleshooting.md) | Handling `TestClock`, live runtimes, failing tests, pollution, hanging tests, or test review |

## Handoff

Run the relevant broader package or repo checks before finishing behavioral, public API, or adapter changes. Use the full handoff command set from root `AGENTS.md` when the change warrants it.
