---
'qffect': minor
---

PostgreSQL schema ownership is now explicit and verified in every mode.

The migration ledger records a SHA-256 checksum and description for every applied step, and upgrades itself in place on databases initialized by earlier releases. `runMigrations: false` no longer trusts the schema blindly: the layer validates at startup — ledger present, every step applied with a matching checksum, no versions from a newer qffect, required relations in place — and fails with a `QffectStorageError` naming the divergence and the fix.

New public API on `qffect/postgres`:

- `QffectStoragePostgres.migrate()` — the exact migration program the layer runs, for deploy steps with a DDL-capable role.
- `QffectStoragePostgres.validateSchema()` — the startup validation, for deploy-time preflight gates.
- `QffectStoragePostgres.migrations` — each schema version as a self-contained, idempotent SQL artifact (typed `QffectPostgresMigration`) that records itself in qffect's ledger, for external migration tooling.
