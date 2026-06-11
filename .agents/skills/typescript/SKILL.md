---
name: typescript
description: Focused TypeScript type-safety guide for qffect. Use when fixing typecheck, isolatedDeclarations, isolatedModules, or verbatimModuleSyntax errors; designing or reviewing exported TypeScript APIs; choosing interface vs type for public or service shapes; handling unknown, any, assertions, type-only imports, Promise boundaries, or Schema-backed data boundaries. Do not use for routine TypeScript edits that only follow nearby code.
---

# TypeScript

## Scope

Follow root `AGENTS.md` for qffect-wide Effect, Schema, adapter, vendor, and verification rules. This skill only adds TypeScript-specific API and type-safety guidance.

Use this skill for typecheck failures, declaration emit constraints, exported API design, unsafe boundary cleanup, and Promise/Effect interop. For routine implementation edits, follow nearby code.

## First Checks

- Read the local `tsconfig*.json`, package scripts, and nearby code before changing TypeScript patterns.
- Treat qffect as strict TypeScript with `isolatedModules`, `isolatedDeclarations`, and `verbatimModuleSyntax`.
- Defer formatting and import ordering to `oxfmt` and `oxlint`; do not hand-align style beyond what the tools enforce.

## Types And Type Safety

- Avoid explicit type annotations when TypeScript can infer the type locally.
- Add explicit return types and exported value types when required by `isolatedDeclarations` or when they clarify a public API.
- Prefer `unknown` for untrusted values; narrow or decode before use.
- Prefer `Record<PropertyKey, unknown>` over `object` or `any` for generic records.
- Avoid `any`. If it is unavoidable, confine it to the smallest adapter or compatibility boundary and immediately narrow or decode it.
- Prefer `interface` for object shapes that model public inputs, service ports, and extension points.
- Prefer `type` for unions, intersections, mapped types, conditional types, and simple aliases.
- Use discriminated unions, tagged errors, branded types, or Schema classes instead of loose strings and parallel boolean flags.
- Prefer `as const satisfies SomeShape` over plain `as const` or broad assertions.
- Prefer `@ts-expect-error` over `@ts-ignore`, and include a short reason. Remove the directive when the underlying gap is gone.
- Avoid meaningless optional, `null`, or `undefined` parameters. Model variants with explicit option objects, discriminants, or separate functions.

## Schema-Backed Boundaries

- Decode data at process boundaries: JSON, config, database rows, queue payloads, HTTP inputs, and external SDK responses.
- Let domain modules receive parsed, branded, and validated values instead of raw transport shapes.
- Keep Drizzle row types, query builder types, and migration details inside persistence adapters.
- Do not make public APIs accept `unknown`, JSON blobs, or database rows when a Schema-backed domain type can express the contract.
- Domain errors that wrap infrastructure failures must preserve a live `cause` for OTel tracing (`Cause.pretty` reads it). For public Schema-encoded errors, omit or redact the encoded cause instead of trusting infrastructure error messages to be safe. Never pre-sanitize the cause value at construction time; make the schema's encoded shape safe.

## Effect-First Async

- Limit Promise-based APIs to the bare minimum: platform interop, third-party SDK calls, adapter internals, and explicit JavaScript-facing entrypoints.
- Do not expose raw `Promise` return types from domain use cases or core queue operations when an `Effect` can represent success, failure, requirements, and interruption.
- Wrap fallible Promise work through typed Effect interop and map rejections to typed adapter errors.
- Do not use non-fallible Promise interop for fallible operations; rejected promises become defects instead of typed failures.
- Use `async`/`await` rather than `.then()` chains only in the small non-Effect boundary code that genuinely returns a Promise.
- Use `Promise.all` or `Promise.race` only at Promise boundaries. Prefer Effect concurrency primitives in Effect code.
- Avoid silent `.catch(() => fallback)` handlers. Log or map the error deliberately, and never leak secrets in logs.

## Effect v4 Beta

- When code imports `effect` or `@effect/*`, also use `.agents/skills/effect-4`.
- The vendored Effect v4 beta reference is `vendor/effect/` (`@vendor/effect` in local shorthand). It is read-only ground truth for available APIs.
- Verify unfamiliar Effect APIs against the vendored source before writing examples or implementation.
- Use the `effect-4` skill for exact generator syntax, function helpers, Schema-backed tagged errors, services, layers, and v4 traps.

## Imports And Exports

- Use `import type { ... }` for type-only imports under `verbatimModuleSyntax`.
- Keep type imports and value imports easy to scan; follow the shape already used in the file.
- Do not reach across package internals when a public workspace entrypoint exists.
- Prefer named exports for library code. Reserve `export default` for config files or framework hooks that require it.
- Search for existing package-local helpers before adding small duplicate guards, parsers, normalizers, timing utilities, or JSON helpers.

## Code Structure

- Prefer object destructuring for option objects and service dependencies.
- Name constants for domain states, queue attributes, retry limits, and persistence field names instead of scattering magic strings or numbers.
- Keep functions small enough that typed inputs, typed failures, and required services remain obvious.
- Keep domain modules free of `Date.now()`, `new Date()`, `Math.random()`, and direct `process.env` reads. Use Effect services or adapter-provided values.
- Use public API tests for public behavior; use lower-level tests only for isolated edge cases. Pair this skill with `.agents/skills/testing` for test work.

## Verification

Run the narrowest relevant typecheck or package check while iterating. Before handoff for code changes, follow the full verification set in root `AGENTS.md`.
