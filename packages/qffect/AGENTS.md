# qffect Package Guidance

## Purpose

This subtree contains the published `qffect` package: the public queue API,
runtime, storage port, built-in storage adapters, tests, benchmarks, package
metadata, and package-level documentation.

## Ownership

This guidance owns `packages/qffect/src/**`, `packages/qffect/__tests__/**`,
`packages/qffect/bench/**`, `packages/qffect/package.json`, package TypeScript
and build configs, `packages/qffect/README.md`, `packages/qffect/CHANGELOG.md`,
and generated package build artifacts when intentionally refreshed.

## Local Contracts

- Public API flows through `src/index.ts`, `src/memory.ts`, `src/postgres.ts`,
  and the package `exports` map. Keep source exports, built entrypoints, types,
  README tables, and package metadata aligned.
- `engines.node` stays at `>=24` because the only runtime dependency (`uniku`)
  declares `node >=24.13.0`; do not claim Node 22 support, and revisit if
  `uniku` relaxes upstream.
- Domain models, runtime execution, retry policy, queue inspection, metrics, and
  storage contracts stay Effect-first and Schema-backed. Model expected failures
  as typed errors.
- Persistence stays behind `QffectStorage`. PostgreSQL-specific Drizzle schemas,
  row codecs, migrations, and query details stay inside `src/postgres/**` and
  must not leak into domain modules.
- PostgreSQL migration steps run in one transaction under the advisory lock.
  Do not use `CREATE INDEX CONCURRENTLY`; index steps are blocking by policy.
- PostgreSQL advisory locks use distinct first-key families for migrations,
  claims, and pruning; keep the constants centralized in `src/postgres/schema.ts`.
- Storage adapters must preserve the same durable contract: payload validation,
  per-record retry and timeout behavior, idempotency, leases, heartbeats,
  progress, queue snapshots, retention, priority ordering, worker events, and
  queue pause state (admission, not execution: `claimBatch` admits nothing from
  a paused queue, while enqueue, settlement, and pruning are unaffected).
- Settlement fencing is token-only: `complete`, `retry`, `fail`, and `release`
  require the current owner triple and still apply after lease expiry until a
  reclaim rotates the token; `heartbeat` and `updateProgress` additionally
  require an active lease. Adapters compare runtime-supplied timestamps only,
  so lease duration must comfortably exceed maximum inter-worker clock skew.
- Progress is per run: every claim starts without progress, `retry` and
  `release` clear progress when making a record runnable again, and terminal
  settlement keeps the last progress payload for inspection.
- Duplicate job ids are caller bugs and must fail before idempotency
  resolution; a duplicate id cannot be reported as an idempotent success.
- Worker execution must only start handlers while the unit's claim-time lease
  is still unexpired; an expired pre-start claim releases and emits `job.lost`
  without running user code.
- Worker streams fail loud on any storage failure that survives the adapter's
  transient retries, including one unit's heartbeat write. The failure
  interrupts in-flight handlers, teardown release-sweeps held claims, and
  unreleased records are recovered by expired-lease claiming; callers
  supervise `runWorker` with `Effect.retry`.
- Reusable data structures live in `src/util/` with dedicated unit tests.
  Domain modules consume them instead of reimplementing heap or index logic.
- Adapter-parity behavior is asserted through shared contract modules
  (`__tests__/*-contract.ts`) registered against both the memory and
  PostgreSQL adapters. A new storage-port behavior gets a contract module,
  never near-identical per-adapter copies; adapter test files keep only
  genuinely adapter-specific extras (OS-process crash recovery, raw column
  checks, `inspectThroughput`).
- Benchmark thresholds (`bench/thresholds.ts`) are local smoke bounds with
  2-3x headroom, scaled in CI by `QFFECT_BENCH_THRESHOLD_SCALE`
  (`.github/workflows/bench.yaml` runs the benches weekly and on dispatch).
  Benches seed state in their `setup` hooks and threshold only the measured
  operation; iteration counts must stay within the seeded contexts and fail
  loudly past them. `vitest bench` exits 0 even when iterations throw, so
  `pnpm bench` gates on the JSON report via `bench/check-bench-results.mjs` —
  keep that gate wired when touching the bench script.

## Work Guidance

- Before changing behavior, read the package README, package manifest, affected
  source files, and the tests that describe the contract.
- Verify unfamiliar Effect APIs against `vendor/effect` or the local Effect
  skill before using them. Verify PostgreSQL/Drizzle changes against
  `vendor/drizzle-orm` and the local Drizzle skill.
- Test through public services and storage contracts when possible. Use private
  helper tests only for isolated algorithms or adapter internals that cannot be
  observed cleanly through the public API.
- Keep package docs and ADRs in sync with public behavior changes. Add a
  changeset when a release-visible API or behavior change needs one.

## Verification

- Focused unit work: `pnpm --filter qffect test:unit`.
- Type/API work: `pnpm --filter qffect typecheck` and
  `pnpm --filter qffect check:exports`.
- PostgreSQL adapter work: `docker compose up postgres -d --wait`, then
  `pnpm --filter qffect test:integration`.
- PostgreSQL worker load work: build the package first, keep Postgres isolated,
  then run `pnpm --filter qffect bench:postgres-load:node` and/or
  `pnpm --filter qffect bench:postgres-load:bun`.
- Package build work: `pnpm --filter qffect build`.
- Shared or public behavior changes need the root handoff set:
  `pnpm lint:ci`, `pnpm typecheck`, `pnpm test`, and `pnpm build`.

## Child Guidance Index

No child guidance files are defined below this subtree today.
