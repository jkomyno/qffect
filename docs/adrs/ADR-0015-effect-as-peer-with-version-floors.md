# ADR-0015: Declare effect as a peer dependency with version floors

- Date: 2026-06-12
- Status: Accepted
- Extends: [ADR-0002](./ADR-0002-adopt-effect-v4-beta.md), [ADR-0014](./ADR-0014-adapter-config-ownership-and-shared-clients.md)

## Context

`effect` was a regular dependency, pinned exactly through the pnpm catalog.
That packaging permitted a failure mode no warning could reach: a consumer
who installed `effect` themselves — and the registry's `latest` tag points at
Effect v3, two majors behind the v4 beta qffect builds on — ended up with two
copies of Effect in one application. Two copies mean two sets of `Context`
tags and incompatible types; nothing fails at install time, everything fails
confusingly at compile or run time.

The optional peers `@effect/sql-pg` and `drizzle-orm` had the adjacent
problem in a milder form: their catalog-substituted peer ranges were exact
pins, so even a one-step-newer beta or release candidate of the same line was
rejected, and the README's bare `pnpm add` commands installed registry-latest
versions that could never satisfy them (`drizzle-orm/effect-postgres` only
exists in the Drizzle v1 release candidates).

qffect will not reach 1.0 before Effect v4 and Drizzle ORM v1 reach stable,
so its compatibility window is "the beta/rc line qffect is built against, or
anything newer within the same major" — not a single exact version.

## Decision

- `effect` moves from `dependencies` to a required entry in
  `peerDependencies`. The application owns the single copy of Effect; the
  package manager — not a runtime symptom — reports a version that cannot
  work. The workspace keeps `effect` in `devDependencies` (catalog-pinned)
  for its own build and tests.
- All three peer ranges are literal floors instead of catalog-substituted
  exact pins: `effect@^4.0.0-beta.78`, `@effect/sql-pg@^4.0.0-beta.78`,
  `drizzle-orm@^1.0.0-rc.4-5d5b77c`. Semver prerelease semantics give exactly
  the intended window: the floor version, any newer prerelease of the same
  release, and the eventual stable release, all within the same major.
- The README states the floors once, in the pre-1.0 callout, and the install
  commands use dist-tags instead of repeating the ranges: `effect@beta`,
  `@effect/sql-pg@beta`, and `drizzle-orm@rc4`, because the registry's
  `latest` dist-tags resolve to incompatible lines (Effect v3, pre-rc
  Drizzle). A dist-tag that drifts outside the peer window is caught by the
  package manager, which reports the expected range; `peerDependencies` is
  documented as the authoritative compatibility contract.
- The install commands differ by package manager, verified empirically
  against a packed tarball: `bun add qffect` suffices because bun hoists the
  auto-installed `effect` peer where application imports resolve it, while
  pnpm keeps auto-installed peers private to qffect, so the pnpm command adds
  `effect@beta` explicitly. Optional peers are auto-installed by neither, so
  the PostgreSQL extras always need their own install command.

## Consequences

- Installing qffect next to Effect v3, or next to an older v4 beta, now fails
  loudly at install time instead of producing a second Effect copy.
- The floors live as literals in `packages/qffect/package.json` while the
  workspace's own versions live in the pnpm catalog; a beta/rc bump must move
  both. They are one `pnpm-workspace.yaml` and one `package.json` apart, and
  the README floor versions move with them.
- Known semver edge: a hypothetical hashless `1.0.0-rc.5` would compare
  _below_ `1.0.0-rc.4-5d5b77c` (numeric identifiers rank under alphanumeric
  ones), so it would be rejected. Drizzle's release candidates ship with
  commit hashes today; if that changes, the floor needs a manual bump.
- Consumers no longer get `effect` transitively by installing `qffect` alone;
  the install documentation reflects that this was never supportable anyway,
  since application code imports from `effect` directly.

## Links

- [ADR-0002: Adopt Effect v4 beta](./ADR-0002-adopt-effect-v4-beta.md)
- [ADR-0014: Adapter config ownership and shared clients](./ADR-0014-adapter-config-ownership-and-shared-clients.md)
