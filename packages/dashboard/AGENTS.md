# Dashboard Package Guidance

## Purpose

This subtree contains the `@qffect/dashboard` workspace package: the qffect
observability control panel, its TanStack Start app, UI components, demo data
harness, dashboard-specific tests, package metadata, and generated Start route
tree when intentionally refreshed.

## Ownership

This guidance owns `packages/dashboard/src/**`,
`packages/dashboard/__tests__/**`, `packages/dashboard/package.json`, package
TypeScript and Vite configs, `packages/dashboard/README.md`,
`packages/dashboard/UI_FEATURES.md`, and generated dashboard build artifacts
when intentionally refreshed.

## Local Contracts

- Keep dashboard data contracts qffect-owned and serializable. The UI must not
  depend on Drizzle rows, query builders, migration internals, or private
  PostgreSQL table details.
- Keep client-side dashboard snapshots monotonic by `inspectedAt`. Snapshot
  writers must go through `applyDashboardSnapshot` / the dashboard snapshot
  store so older poll, loader, or control results cannot overwrite newer UI
  state.
- Treat queue pause as admission control, matching ADR-0028: pause and resume
  affect future claims only; running work continues to heartbeat and settle.
- Prefer read-only surfaces by default. Mutating controls must be explicit,
  reversible when the underlying qffect contract allows it, and visibly pending
  while the server confirms them.
- PostgreSQL source mode is unconditionally server-side read-only for v1.
  `QFFECT_DASHBOARD_READONLY` may only force demo mode read-only; client-bundle
  `VITE_` variables must never arm server-side writes.
- Do not infer PostgreSQL worker-process liveness from running jobs. PostgreSQL
  mode can observe jobs in flight, leases, and heartbeats for running jobs, but
  it has no idle-worker registry; omit unknown liveness fields instead of
  presenting guesses as facts.
- Scope mutating controls to the page that owns their target: pause/resume with
  the queues they affect, replay/delete on job detail, retention and the
  demo/stress harness on the Postgres Ops page. Keep overview, jobs list,
  failures, and workers read-only. Surface failed control actions rather than
  clearing pending state silently.
- Keep UI state URL-addressable where it affects navigation, filters, selected
  views, or drill-downs. Ephemeral visual state may stay client-local.
- Read environment variables only through `src/env.ts`. It defines every var as
  an Effect `Config` validated with `Schema`, reading against a fresh
  `ConfigProvider.fromEnv()` per call so server reads and stubbed-env tests stay
  live. `QFFECT_DASHBOARD_POSTGRES_URL` is validated as a redacted Postgres URL
  and flows into the pg client; do not reach into `process.env` from other
  modules.
- Use restrained product UI patterns: dense tables, clear state vocabulary,
  predictable navigation, accessible controls, and no decorative effects that
  compete with operational data.

## Work Guidance

- Before changing UI scope, update `UI_FEATURES.md` so implementation and
  verification stay tied to an explicit checklist.
- Use TanStack Start for the app shell, route loaders, server functions, and
  server routes. Client-side live dashboard state is one `DashboardSnapshot` in
  the plain snapshot store in `src/data/dashboard-store.tsx`; do not reintroduce
  a client database layer unless the UI gains live queries, joins, or optimistic
  mutations that materially need one.
- Use public qffect APIs and package-owned DTOs. If the dashboard needs a new
  qffect operation, add it through the qffect package instead of reaching into
  adapter internals from UI code.
- Keep the stress/demo harness deterministic enough for tests: seeded outcomes,
  bounded timers, and explicit scenario controls rather than ambient randomness.
- Commit `src/routeTree.gen.ts` when routes change. TanStack Start refreshes it
  during build, and dashboard typecheck depends on the generated route types.
  It is excluded from root formatter traversal because TanStack Router emits
  code with generated import placement that `oxfmt --write` cannot normalize.

## Verification

- Focused dashboard work: `pnpm --filter @qffect/dashboard typecheck` and
  `pnpm --filter @qffect/dashboard test`.
- UI build work: `pnpm --filter @qffect/dashboard build`.
- Cross-package qffect API changes also need the relevant qffect package checks
  from `packages/qffect/AGENTS.md`.
- Before handoff for public behavior changes, run the root set:
  `pnpm lint:ci`, `pnpm typecheck`, `pnpm test`, and `pnpm build`.

## Child Guidance Index

No child guidance files are defined below this subtree today.
