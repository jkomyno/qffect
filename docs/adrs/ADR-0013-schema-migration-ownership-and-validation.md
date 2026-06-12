# ADR-0013: Schema migration ownership and validation

- Date: 2026-06-12
- Status: Accepted
- Extends: [ADR-0010](./ADR-0010-productionize-storage-with-postgresql.md)

## Context

The PostgreSQL adapter owns its schema today. `QffectStoragePostgres.layerConfig`
and `layerUrl` run built-in versioned migrations when the layer is built:
a single transaction takes `pg_advisory_xact_lock(746339, 0)`, replays any
pending steps from `migrationSteps` (`postgres/schema.ts`), records applied
versions in `qffect_schema_migrations`, and finishes with drift checks. One
migration step exists so far (version 1: the `qffect_jobs` table and its three
indexes), and the drift checks probe a single sentinel column
(`lease_expires_at` as `timestamp with time zone`), not the full shape.

`runMigrations: false` exists for deployments that manage the schema out of
band, and many real deployments must: DDL often runs through dedicated
migration tooling, gated by review, under a role with DDL rights that the
application role does not have. The flag served those deployments poorly in
three ways:

1. **No validation.** With `runMigrations: false` the layer built the storage
   service directly; the drift checks lived inside the migration transaction
   and never ran. The adapter trusted the schema blindly, and a mismatch
   surfaced later as an arbitrary `QffectStorageError` mid-operation rather
   than a clear failure at startup. ADR-0010 had promised drift checks in both
   modes; the first implementation delivered them in only one.
2. **No supported way to replay the steps.** `migrationSteps` and the
   migration runner were internal. An operator who opted out had to read
   `postgres/schema.ts` and hand-copy the DDL, with no contract that the copy
   stays current when version 2 lands.
3. **A weak contract even when migrations ran.** The single sentinel drift
   check validated one column; a schema that diverged anywhere else passed.

The constraints from earlier decisions still hold: Drizzle types must not
cross the port boundary (ADR-0010), and layer-build failures must surface as
`QffectStorageError` in the layer's error channel.

## Decision

Adopt all three directions this ADR originally listed, unified by one
mechanism: a **checksummed migration ledger** that every mode writes and every
mode verifies.

### Canonical steps and checksums

Migration steps are authored as canonical SQL text in `postgres/schema.ts`,
and each step's checksum is the SHA-256 of that text. Shipped steps are
immutable: their checksum is recorded in the database and re-verified on every
startup, so changing an applied step's statements would fail validation in
every existing deployment. A unit test pins the published checksums; schema
changes get a new version. Step DDL stays idempotent (`if not exists`)
wherever PostgreSQL allows, so re-applying an artifact converges instead of
failing, and operators can build large indexes concurrently out of band
before replaying the official step as a no-op.

The pinned Drizzle tree ships its own Effect-aware migrator
(`drizzle-orm/effect-postgres/migrator`), and reusing it was considered. It
reads migration folders from the filesystem at runtime, tracks applied
migrations by file name rather than by content, and defaults to the same
`__drizzle_migrations` table a host application's own Drizzle migrations use.
qffect instead keeps its own runner and `qffect_schema_migrations` ledger —
no filesystem coupling in library code, no shared-table collision with the
host app, content-addressed verification — while staying consistent with
Drizzle's design where it is right: SHA-256 over the artifact text, a ledger
that upgrades itself, and DDL plus ledger write coupled in one transaction.

### The ledger

`qffect_schema_migrations` gains two columns:

```sql
create table if not exists qffect_schema_migrations (
  version integer primary key,
  checksum text,
  description text,
  applied_at timestamp with time zone not null default now()
)
```

The ledger upgrades itself: a bootstrap block (`create table if not exists`
plus `alter table … add column if not exists`) runs before the versioned
steps, both in the runner and at the top of every exported SQL artifact, so
ledgers created by earlier qffect releases gain the new columns in place.
`checksum` stays nullable because rows written by qffect 0.1.x predate it;
`migrate` backfills those rows, trusting that the only writer of a version-1
ledger row was the 0.1.x runner that had just executed exactly those
statements.

### Validation when `runMigrations: false`

The layer no longer trusts the schema blindly. With `runMigrations: false` it
runs a read-only validation before serving `QffectStorage`, and fails the
layer with a `QffectStorageError` whose message names the divergence and the
remediation:

1. the ledger table exists (`to_regclass`), else "schema is not initialized";
2. the ledger has a `checksum` column, else the schema predates checksum
   tracking and `migrate` must run once;
3. every known step is recorded, with a checksum, matching this release's
   checksum — catching pending migrations, hand-copied stale DDL, and
   schemas applied by a different qffect release;
4. the ledger records no versions this release does not define, else the
   schema is ahead of the deployment and qffect must be upgraded;
5. every required relation exists (`to_regclass` probes for `qffect_jobs` and
   its three indexes). The ledger cannot see a later `drop index`, and the
   idempotent-enqueue path depends on the partial unique index for its
   `on conflict` target, so relation loss must fail at startup, not
   mid-enqueue.

The same checks (minus the bootstrap-sensitive ones) run inside the migration
transaction when `runMigrations: true`, replacing the single sentinel drift
check. Layer plumbing preserves these errors as-is instead of re-wrapping
them into a generic layer-construction failure.

Validation is also exported as `QffectStoragePostgres.validateSchema` for
deploy-time preflight gates.

What this deliberately does not do: probe the full column/type shape of every
relation via `information_schema`. The checksum already witnesses what DDL was
executed, under the invariant that a ledger row is only ever written after its
statements (the runner couples them in one transaction; artifacts order the
upsert last). Shape probing would duplicate every step's content in a second
representation that must be kept in sync forever, to catch only the case of
an operator altering tables out of band while leaving the ledger and all
relations intact — a case no validation short of full introspection can close.

### The migration program is public

`QffectStoragePostgres.migrate` exposes the exact program the layer runs:
pending steps applied in one advisory-lock-guarded transaction, checksums
verified and backfilled, relations probed. It requires only a `PgClient`, so
a deploy step with a DDL-capable role can run it while the application layer
keeps `runMigrations: false`. Out of band now means "same steps, different
moment and credentials" instead of "hand-copied SQL".

### Plain SQL artifacts

`QffectStoragePostgres.migrations` exports each version as a self-contained
SQL artifact: ledger bootstrap first, the step's DDL, and a closing upsert
that records the version with its checksum (and backfills checksum-less rows
on re-runs). External migration tooling applies the artifacts in ascending
version order and keeps its own history; the embedded upsert keeps qffect's
ledger correct regardless, because it only executes after every preceding
statement succeeded.

This settles the open sub-question about ledger ownership: both ledgers
coexist. The external tool's table is authoritative for that tool's workflow;
`qffect_schema_migrations` is authoritative for the adapter, rides inside the
artifacts, and is what validation checks in every mode.

Every relation name — in the artifacts, the runner, the probes, and the
adapter's runtime queries — is unqualified and resolves through PostgreSQL's
`search_path`. That keeps all parts consistent with each other under any one
`search_path`, but it makes the `search_path` itself part of the contract:
artifacts must be applied under the same `search_path` the application role
uses, and the artifact header and README say so, because external migration
tools routinely run with their own default schema. A configurable, qualified
schema would remove this footgun and is left to a future decision.

## Resolved questions

- **How far should validation go?** Ledger versions and checksums plus
  relation-existence probes. Full shape introspection is rejected above.
- **Ledger or `information_schema`?** Both, each for what it is good at: the
  ledger for cheap content-addressed verification of what was applied,
  `to_regclass` probes for the existence of relations the adapter cannot
  operate without.
- **What happens to `runMigrations: false` deployments when version 2
  ships?** They fail fast at startup: validation names the pending version
  and points at `migrate` and the artifacts. The strict converse also holds —
  a ledger recording versions this release does not define fails startup, so
  an old worker cannot run against a future schema. If a future migration is
  provably compatible with older workers, a follow-up may add a
  graded compatibility marker on steps; with a single step shipped, strict
  rejection is the safe floor.
- **Who owns the ledger under external tooling?** qffect owns
  `qffect_schema_migrations`; the artifacts maintain it as their final
  statement, so external tools never need to know it exists.

## Consequences

`runMigrations: false` is now a first-class deployment mode: the operator
chooses who runs DDL, and the adapter verifies the outcome at startup either
way. The published documentation describes the two supported out-of-band
paths (deploy-step `migrate`, exported artifacts) instead of advising manual
DDL copying.

Shipped migration steps are immutable, and the checksum's canonical text
(the step statements joined by newlines) is part of the public contract from
this release on. Step statements must also stay safe to re-run: `migrate`
replays them to heal relations lost out of band (a dropped index fails
read-only validation but converges under `migrate`, exactly as re-applying
an artifact does). Backfilled checksums for 0.1.x-era ledgers assume the
0.1.x runner was the only writer; a database whose version-1 row was
inserted by hand without running the statements fails `validateSchema`'s
relation probes, while `migrate` converges it by replaying the steps.

## Links

- [ADR-0010](./ADR-0010-productionize-storage-with-postgresql.md): introduced
  the built-in migrations, the advisory-lock runner, and the original
  both-modes drift-check requirement this ADR fulfills.
- `packages/qffect/src/postgres/migrations.ts`, `packages/qffect/src/postgres/schema.ts`:
  the runner, validation, artifacts, canonical steps, and ledger bootstrap.
- `packages/qffect/README.md`, section "Storage adapters / PostgreSQL": the
  user-facing contract this ADR improves.
