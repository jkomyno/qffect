# Contributing to qffect

Thanks for your interest in qffect! This guide covers the local setup, the
checks every change must pass, and the conventions the codebase follows.

qffect is pre-1.0 and tracks beta dependencies (`effect@4.0.0-beta.78`,
`drizzle-orm@1.0.0-rc.4-5d5b77c`). The public API is small and deliberately
shaped; substantial design changes are worked out in an [ADR](#architecture-decision-records)
before code, so opening an issue first — especially for new features — saves
everyone a round trip.

## Prerequisites

- **mise** — the only supported tool-version manager for this repo.
- **Node.js 24.13.0** and **pnpm 11.3.0** — pinned in [`.mise.toml`](./.mise.toml).
- **Docker** — only for the PostgreSQL integration tests.

## Setup

```sh
mise trust .mise.toml
mise install
pnpm install
```

The `vendor/effect` and `vendor/drizzle-orm` submodules are read-only source
references for the pinned dependency versions. A plain clone skips them and
nothing builds against them; fetch them only if you want them for reference:

```sh
git submodule update --init vendor/effect vendor/drizzle-orm
```

See [`docs/vendoring.md`](./docs/vendoring.md) for what they are and how they
are refreshed.

## Running the checks

Run the relevant subset while you work, and the full set before opening a pull
request — these are exactly what CI runs:

```sh
pnpm lint:ci        # oxfmt --check + oxlint
pnpm check:lockstep # effect / drizzle-orm pins move together across catalog, peers, docs
pnpm typecheck
pnpm test
pnpm build
```

The default `pnpm test` run is hermetic and works offline: the example jobs
exercise the queue pipeline against an in-process HTTP fixture.

### Benchmarks

`pnpm bench` runs the local Vitest/Tinybench harness and writes
`bench-results/qffect.json`. Benchmarks are useful before performance work but
are not part of the default CI checks.

### Integration tests

The PostgreSQL suite runs against PostgreSQL 17, both locally and in CI:

```sh
docker compose up -d --wait postgres
pnpm --filter qffect test:integration
```

### Live smoke tests

`pnpm test:live` hits real external services (arxiv.org) and is **not** part of
the default run. CI executes it nightly to track upstream drift without blocking
pull requests, so you rarely need to run it locally.

## Conventions

These are enforced by review and, where possible, by lint and types. The
canonical, repo-wide rules live in [`AGENTS.md`](./AGENTS.md); the essentials:

- **Effect and Schema first.** Model domain types, validation, execution flow,
  concurrency, and dependency injection with Effect and Schema. Model expected
  failures as typed errors — don't throw for domain-level failures.
- **Ports and adapters.** Keep persistence, clocks, workers, and execution
  backends behind ports. Domain code stays independent of infrastructure
  details, and Drizzle row, query-builder, and migration types never leak into
  domain modules.
- **ESM only.** No CommonJS entrypoints, `require` exports, `.cjs` files, or
  `module.exports`. Do not use `tsx`, `ts-node`, `bun`, or `bunx` for repo
  tooling — prefer `pnpm`, `node`, and built ESM artifacts.
- **Never edit or import from anything under `vendor/`.** Use the installed dependencies instead.
- **Tests assert type-safely.** Don't branch inside a test case; when an
  assertion must also narrow, use the narrowing assertion functions from
  `@effect/vitest/utils` (`assertDefined`, `assertInstanceOf`, `assertSome`, …),
  then assert the scenario's fields unconditionally.

## Architecture Decision Records

Durable design decisions are recorded as ADRs under
[`docs/adrs`](./docs/adrs). If your change alters the public API, runtime
semantics, the storage port, or migration posture, add or amend an ADR in the
same pull request. The format and index conventions are described in
[`docs/adrs/README.md`](./docs/adrs/README.md).

## Changesets

User-facing changes to the published `qffect` package need a changeset so the
next release notes and version bump are generated correctly:

```sh
pnpm changeset
```

Pick the bump that matches the change (while pre-1.0, breaking changes are minor
bumps), and describe the change from a consumer's point of view. Pure internal
refactors, test-only changes, and repo tooling don't need a changeset.

## Commits and pull requests

- **Commit messages** follow [Conventional Commits](https://www.conventionalcommits.org/)
  with a scope, e.g. `feat(qffect): add batch enqueue` or
  `docs(comparison): reflect bounded priorities`.
- **Before you open a PR**, make sure `pnpm lint:ci`, `pnpm typecheck`,
  `pnpm test`, and `pnpm build` all pass.
- **Keep PRs focused.** One logical change per pull request is easier to review
  and to revert.

## Reporting bugs and requesting features

Use the issue templates: a bug report should include a minimal reproduction and
the versions of qffect, Effect, and Node you're on; a feature request should
start from the problem you're trying to solve. For anything that would change
the public API or runtime behavior, expect the discussion to land in an ADR.

## License

By contributing, you agree that your contributions are licensed under the
project's [MIT license](./LICENSE).
