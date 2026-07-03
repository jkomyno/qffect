# Repository Guidance

`AGENTS.md` is the canonical repo-wide AI guidance file. `CLAUDE.md` is a symlink to this file so Claude Code reads the same instructions without duplicating them.

## Guidance Hierarchy

Agents must treat `AGENTS.md` files as binding contracts for their subtrees.
Before editing, identify the paths you expect to touch and read every
`AGENTS.md` from the repository root down to those paths. If a parent guidance
file lists a child whose scope contains the target path, read that child and
continue from there. The closest guidance file controls local details, but no
child may weaken the root rules.

After meaningful changes, do a guidance pass before handing off: update the
closest owning `AGENTS.md` when the change affects purpose, ownership, durable
structure, contracts, workflows, verification, constraints, or generated
artifacts. Update parent indexes when child guidance files are created, moved,
renamed, or removed. Small edits that do not change behavior or contracts may
leave guidance unchanged, but the pass still must happen.

Keep guidance concise, current, and operational. Document stable contracts, not
diary entries. Put broad rules in parent files and concrete local instructions
in child files. Remove stale or contradictory instructions instead of explaining
their history.

## Child Guidance Index

The root guidance owns everything not covered by a child file. Current child
guidance:

| Path                                                           | Scope                                                                            |
| -------------------------------------------------------------- | -------------------------------------------------------------------------------- |
| [`.agents/skills/AGENTS.md`](.agents/skills/AGENTS.md)         | Repository-local agent skills, references, scripts, and metadata                 |
| [`docs/adrs/AGENTS.md`](docs/adrs/AGENTS.md)                   | Architecture decision records and the ADR index                                  |
| [`packages/dashboard/AGENTS.md`](packages/dashboard/AGENTS.md) | `@qffect/dashboard` package, control panel UI, demo harness, and dashboard tests |
| [`packages/qffect/AGENTS.md`](packages/qffect/AGENTS.md)       | Published `qffect` package source, tests, benchmarks, and package docs           |
| [`packages/examples/AGENTS.md`](packages/examples/AGENTS.md)   | Private examples package, demos, example tests, and runtime artifacts            |

## Project Identity

`qffect` is an Effect-first durable queue utility for TypeScript. The project should make queue behavior explicit through typed Effects, Schema-backed boundaries, and small infrastructure adapters.

The current runtime stays intentionally small: a single-process worker runtime proves the public API, Schema-backed payload boundary, worker event stream, retry delays, idempotency, and storage port. Two storage adapters ship today: process-local memory and PostgreSQL (leases, heartbeats, versioned migrations). Further durable backends and runtime features remain future work.

## Core Rules

- Use Effect and Schema first for domain models, validation, execution flow, concurrency, and dependency injection.
- Model expected failures as typed errors. Avoid throwing for domain-level failures.
- Keep persistence, clocks, workers, and execution backends behind ports and adapters.
- Keep domain code independent from infrastructure details.
- SQL persistence should use Drizzle ORM behind adapters.
- Do not leak Drizzle row types, query builder types, or migration details into domain modules.

## Tooling Rules

- Tool versions are pinned in `.mise.toml`. Use mise as the only repo-level
  tool-version manager; do not add `.nvmrc`, `.node-version`, `.tool-versions`,
  or Corepack setup instructions as competing sources of truth. The root
  `packageManager` field exists only because Turbo requires it for workspace
  resolution; keep its pnpm version mirrored with `.mise.toml`.
- Use ESM only. Do not add CommonJS entrypoints, `require` exports, `.cjs` files, or `module.exports`.
- Do not use the `tsx` runner or package.
- Do not use `ts-node`.
- Do not use `bun` or `bunx` unless the user explicitly requests it.
- Prefer `pnpm`, `node`, and built ESM artifacts for local scripts and demos.
- Renovate (`renovate.json`) covers SHA-pinned GitHub Actions updates only.
  Do not widen it to npm or other managers: the Effect beta, Drizzle rc, and
  mise tool pins are bumped by hand, in lockstep, with `pnpm check:lockstep`
  as the guard.

## Testing Rules

- Assert type-safely; do not branch in test cases. An `if` wrapped around assertions silently skips them when its guard is false, and a guard that repeats a preceding assertion only exists because the assertion did not narrow.
- When an assertion must also narrow (a discriminated union member, an `undefined`, an error class), use the narrowing assertion functions from `@effect/vitest/utils` — `assertTrue(x?.type === '...')`, `assertDefined`, `assertInstanceOf`, `assertSome`, and friends — then assert the scenario's fields unconditionally.

## Vendored References

- `vendor/effect` is a read-only source reference for the pinned Effect version.
- `vendor/drizzle-orm` is a read-only source reference for the pinned Drizzle ORM version.
- Never edit files under `vendor/**`.
- Never import from `vendor/**`.
- Use package imports from installed dependencies instead.

## Public Documentation

- Do not name external inspiration repositories as inspiration or provenance in public docs, ADRs, comments, examples, issues, or release notes.
- It is fine to name direct dependencies and vendored references when documenting provenance or dependency decisions.
- It is fine to name other queue libraries in factual feature comparisons; `COMPARISON.md` is the home for those, and its claims must stay verifiable against the named versions.
- Keep public docs focused on `qffect`'s product decisions, constraints, and user-facing tradeoffs.

## Verification

Run the relevant subset while working and the full set before handing off changes:

```bash
pnpm lint:ci
pnpm typecheck
pnpm test
pnpm build
```

Documentation-only PR paths skipped by the main build workflow are covered by
`.github/workflows/docs.yaml`, which runs `pnpm lint:ci`.

Version pins that must move together are covered by `pnpm check:lockstep`,
which runs in both the main CI and docs workflows.

## Releases

Releases are changeset-driven: pushing changesets to `main` makes
`.github/workflows/release.yaml` open or update a "chore: version packages"
PR, and merging that PR publishes `qffect` to npm through trusted publishing
(OIDC) — there is no `NPM_TOKEN` secret. The publisher identity is this
repository plus the `release.yaml` workflow filename; the one-time bootstrap
for a brand-new package (npm cannot first-publish through OIDC) is documented
in the root README under "Publishing (OIDC)". `@qffect/dashboard` and
`@qffect/examples` are private and ignored by changesets; only `qffect`
is published.

## Decision Principles

### How to decide what to do

Judge every piece of work by whether it **should** be done — is it correct, is the current state wrong or inconsistent, does it serve the goal — and **never by ROI, cost, effort, or "is it worth it."** Do not label a known-wrong thing "low-value," "marginal," "an edge case," or "not worth it" to justify leaving it unfixed; reasoning by ROI is exactly what keeps work mediocre. ("The reference / competitor also gets it wrong" is a _gap_ argument, not a correctness one — it never makes a wrong thing acceptable.)

The only valid reason to stop short of doing the right thing is that it **provably cannot** be done — a demonstrated limit of the model or tools, not an assumed or cost-based one. "Hard," "heavy," "expensive," or "a lot of work" is never a reason to stop; "proven impossible / blocked" is. When unsure which it is, find out — try it, measure it, prove it — before deciding, and never declare a limit you have not proven.

Present choices by correctness and feasibility (real impossibilities, real _capability_ tradeoffs like portability or expressiveness), not by ROI.

### Fixing bugs

Assume a correct architecture has no bugs — so every bug is evidence that the architecture _permits_ it to exist, not merely that one code path is wrong. **Before fixing any bug, first diagnose the root cause: ask why the architecture allowed this bug to exist at all,** and whether it is one instance of a whole _class_ of bugs the same structure would keep producing.

Prefer fixes that remove the structural condition that let the bug exist — so this bug and others like it can no longer occur — over patches at the symptom layer (a guard, a special case, or a workaround that leaves the enabling structure in place). Reach for a symptom-layer patch only when the root-cause fix is **provably** infeasible or genuinely belongs in a separate change, never merely because it is larger or harder; when you do, say so and name the root cause you are deferring.

This is a thinking-first rule, not a mandate to refactor on every fix: the root-cause analysis is **always** required; reshaping the architecture to act on it is frequent but conditional on its being the right and feasible move.

### Choosing data structures

Before writing any algorithmic code, stop and name the access pattern the task actually needs — ordered eviction, priority selection, keyed lookup, range scan, FIFO — and pick the data structure whose native operations express it. Hand-rolled imperative passes (nested loops, mutable counters, re-filtering or re-sorting derived state on every call) are a smell that the data is in the wrong shape, not a reason to add more branches.

- Prefer a named, tested structure (heap, ordered index, map keyed by the lookup actually performed) driven by an explicit `Order` over inline comparison logic.
- Reusable structures live in `packages/qffect/src/util/` with their own unit tests; domain modules consume them, they do not reimplement them.
- Mirror the storage adapters' shapes: when PostgreSQL needs an index to make an operation efficient, the in-memory adapter usually wants the in-memory analogue of that index (a partial B-tree index ↔ an ordered heap).
- Maintain derived structures at a single write path so no caller can forget to update them; an index that can drift from the source of truth is a bug class, not a convenience.
