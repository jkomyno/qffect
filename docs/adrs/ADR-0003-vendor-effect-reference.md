# ADR-0003: Vendor Effect as a read-only reference

- Date: 2026-06-10
- Status: Accepted

## Context

Effect is central to `qffect`'s domain and runtime design. A pinned source reference makes it easier to review API behavior, examples, and migration impact without depending on changing remote state.

## Decision

Add `vendor/effect` as a git submodule from `https://github.com/Effect-TS/effect-smol.git`, pinned to commit `cd7ab658994104bd6fe8f841f1440bea32c387f5`, which corresponds to `effect@4.0.0-beta.83`.

The submodule is a read-only reference. Code must import Effect from installed package dependencies, not from `vendor/effect`.

## Consequences

Developers can inspect the exact source for the pinned Effect beta. Tooling must ignore `vendor/**`, and upgrades must update both the catalog pin and the submodule gitlink.
