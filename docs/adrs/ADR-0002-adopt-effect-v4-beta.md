# ADR-0002: Adopt Effect v4 beta

- Date: 2026-06-10
- Status: Accepted

## Context

`qffect` is intended to be Effect-first. Starting on the current Effect v4 beta keeps the project aligned with the API generation it expects to use for typed effects, Schema boundaries, services, and concurrency.

## Decision

Pin the workspace catalog to `effect@4.0.0-beta.78`.

New runtime and domain work should prefer Effect and Schema APIs over ad hoc Promise orchestration, untyped validation, or thrown domain exceptions.

## Consequences

The project accepts beta-version churn while the runtime is young. Upgrades should be intentional, lockfile-backed, and recorded with an ADR when they affect public APIs, runtime semantics, or architecture guidance.
