# Examples Package Guidance

## Purpose

This subtree contains the private examples package: reusable example job
definitions, the queue demo, and tests that show how applications wire `qffect`.

## Ownership

This guidance owns `packages/examples/src/**`,
`packages/examples/__tests__/**`, package configs, `packages/examples/README.md`,
and runtime artifacts under `packages/examples/pdf/`.

## Local Contracts

- This package is demo-only and private. It has no exported API contract outside
  the workspace.
- Job definitions belong in `src/jobs/` so demos and tests exercise the same
  contracts without duplicating queue setup.
- Expected URL, download, and file-system failures stay in the Effect error
  channel as Schema-backed tagged errors.
- Demo telemetry wiring belongs here, not in the core `qffect` package.
- Default unit and integration tests must stay hermetic. Live tests may touch
  public network resources only through the package `test:live` script or
  scheduled live CI.
- Generated PDFs under `packages/examples/pdf/` are runtime artifacts and must
  not be committed.

## Work Guidance

- Read the package README, affected job definitions, and the matching tests
  before changing demo behavior.
- Keep the demo small and application-shaped. It should demonstrate qffect's
  public API, not introduce framework-specific abstractions into the core
  package.
- Prefer injectable Effect services and layers for external systems, including
  HTTP clients and file-system effects.

## Verification

- Unit examples: `pnpm --filter @qffect/examples test:unit`.
- Hermetic queue demo tests: `pnpm --filter @qffect/examples test:integration`.
- Live smoke tests: `pnpm --filter @qffect/examples test:live`.
- Demo entrypoint: `pnpm --filter @qffect/examples demo:queue`.
- Shared package changes also need the root handoff set:
  `pnpm lint:ci`, `pnpm typecheck`, `pnpm test`, and `pnpm build`.

## Child Guidance Index

No child guidance files are defined below this subtree today.
