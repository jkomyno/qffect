# ADR-0013: Schema migration ownership and validation

- Date: 2026-06-12
- Status: Proposed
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
application role does not have. The flag currently serves those deployments
poorly in three ways:

1. **No validation.** With `runMigrations: false` the layer builds the storage
   service directly; the drift checks live inside the migration transaction
   and never run. The adapter trusts the schema blindly, and a mismatch
   surfaces later as an arbitrary `QffectStorageError` mid-operation rather
   than a clear failure at startup.
2. **No supported way to replay the steps.** `migrationSteps` and the
   migration runner are internal. An operator who opts out has to read
   `postgres/schema.ts` and hand-copy the DDL, with no contract that the copy
   stays current when version 2 lands.
3. **A weak contract even when migrations run.** The single sentinel drift
   check validates one column; a schema that diverged anywhere else passes.

The constraints from earlier decisions still hold: Drizzle types must not
cross the port boundary (ADR-0010), and layer-build failures must surface as
`QffectStorageError` in the layer's error channel.

## Decision

Open. This ADR records the problem and the directions under consideration;
a follow-up will select one (or a combination) and amend this record.

1. **Validate at startup when `runMigrations: false`.** Run the drift checks
   (expanded beyond the single sentinel) outside the migration transaction and
   fail the layer with a `QffectStorageError` that names the divergence. The
   smallest honest step: it tells the operator the schema is wrong, but does
   not help them make it right.
2. **Export the migration program.** Make the runner public (for instance
   `QffectStoragePostgres.migrate`), so a deploy step with a DDL-capable role
   can run exactly the steps the adapter would, and the application layer can
   keep `runMigrations: false`. Out of band then means "same steps, different
   moment and credentials" instead of "hand-copied SQL".
3. **Export plain SQL artifacts.** Ship the steps as SQL text (generated or
   exported), so external migration tooling can own execution and history.
   This raises a sub-question with no obvious answer yet: who owns the
   applied-version ledger, `qffect_schema_migrations` or the external tool's
   own table, and what does the adapter check against in that case.

These directions compose: 1 is compatible with both 2 and 3, and is likely
the floor regardless of what else is chosen.

## Open questions

- How far should validation go: sentinel columns, full column/type shape,
  indexes and check constraints, or the version table itself?
- Should validation gate on `qffect_schema_migrations` (cheap, but trusts the
  ledger) or on `information_schema` probing (thorough, but more SQL surface
  to keep in sync with the steps)?
- When version 2 ships, what happens to deployments frozen on
  `runMigrations: false` with a hand-managed version-1 schema? A clear
  upgrade story has to exist before a second migration step does.
- Does the ledger stay qffect-owned when external tooling replays the steps,
  or does the adapter learn to validate shape without consulting the ledger?

## Consequences

Until this is decided, the published documentation describes the honest
current behavior: `runMigrations: false` means the adapter assumes the schema
is in place and performs no validation of its own. Operators who choose it
must replay `migrationSteps` manually and re-check on every qffect upgrade.

## Links

- [ADR-0010](./ADR-0010-productionize-storage-with-postgresql.md): introduced
  the built-in migrations and the advisory-lock runner.
- `packages/qffect/src/postgres/migrations.ts`, `packages/qffect/src/postgres/schema.ts`:
  the current runner, steps, and drift checks.
- `packages/qffect/README.md`, section "Storage adapters / PostgreSQL": the
  user-facing contract this ADR wants to improve.
