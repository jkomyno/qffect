# ADR-0010: Productionize storage with PostgreSQL

- Date: 2026-06-11
- Status: Accepted, amended by [ADR-0018](./ADR-0018-bound-terminal-record-retention.md) (bounded terminal record retention), [ADR-0019](./ADR-0019-use-data-shaped-retry-backoff-strategies.md) (persisted retry policy snapshots), [ADR-0020](./ADR-0020-add-durable-batch-handlers.md) (batch claim port), and [ADR-0029](./ADR-0029-add-postgres-admin-inspection-effects.md) (PostgreSQL admin inspection effects)
- Amends: [ADR-0006](./ADR-0006-initial-durable-queue-architecture.md), [ADR-0007](./ADR-0007-define-high-level-effect-api.md), [ADR-0008](./ADR-0008-design-minimal-in-memory-queue.md)

## Context

ADR-0008 deliberately kept the first runtime single-process and in-memory. That
adapter proved the public API, Schema-backed payload boundary, retry delays,
idempotency, worker event stream, and `QffectStorage` port, but it cannot
coordinate work across processes or recover claims after a process exits.

The next adapter is the first durable production storage decision. A SQLite
adapter was considered, including `node:sqlite`, but the pinned Drizzle ORM
tree only provides Effect-backed Drizzle query plumbing for PostgreSQL
(`drizzle-orm/effect-postgres`). Its SQLite drivers are direct driver adapters.
Using them for runtime storage would bypass the repository rule that SQL
persistence stays behind Effect-aware adapters.

PostgreSQL also matches the queue behavior qffect needs next: transactional
claims, row-level locking, `SKIP LOCKED`, partial unique indexes, JSONB payload
storage, and concurrency control across many worker processes.

## Decision

Build the first durable production queue adapter for PostgreSQL, not SQLite.
SQLite stays deferred until a separate decision proves how to keep it
Effect-first without leaking direct driver APIs into runtime storage.

Expose the adapter as `qffect/postgres` with a `QffectStoragePostgres` service
layer. The adapter depends on `QffectStorage`'s domain-owned port and returns
qffect-owned records and errors. Public and domain modules must not export
Drizzle table objects, Drizzle row types, query builders, database handles,
migration details, PostgreSQL driver types, or Drizzle errors.

Use the pinned Drizzle v1 beta PostgreSQL Effect runtime:

- `drizzle-orm/effect-postgres` for query builders and transactions.
- `@effect/sql-pg/PgClient` for the Effect SQL PostgreSQL client layer.
- `drizzle-orm/pg-core` for PostgreSQL table declarations.
- adapter-local Effect Schema decoders for rows, JSONB payloads, and persisted
  failure records before values cross back into `qffect` types.

The adapter package or subpath owns the PostgreSQL schema and migrations. Table
and column names use `snake_case`. The first durable schema centers on a
`qffect_jobs` table with:

- `job_id` as the application-owned string primary key.
- `job_name` and `queue_name` as stable names from job and queue definitions.
- `input` as the Schema-encoded job payload, stored as JSONB.
- `state` as `queued`, `running`, `completed`, or `failed`.
- `attempt` and `max_attempts`.
- `enqueued_at`, `run_at`, and completion/failure timestamps as UTC timestamps.
- nullable `idempotency_key`.
- nullable serialized `failure`.
- durable claim metadata: worker identity, lease token, lease expiry, and last
  heartbeat time.

The schema must enforce `idempotency_key` uniqueness per `job_name` with a
partial unique index for non-null keys. Claim and recovery queries must be
indexed by queue, state, due time, and lease expiry.

Migrations are versioned in `qffect_schema_migrations` and guarded by a
PostgreSQL advisory lock. The public layer runs migrations by default, while
production callers that apply migrations in their own release process may
disable that startup step with `{ runMigrations: false }`. In both modes, the
adapter checks for schema drift before returning `QffectStorage`.

Claiming must be transactional. A worker may claim only due records for queues
that still have free durable capacity. PostgreSQL row locks and `SKIP LOCKED`
should be used so competing workers do not block each other or claim the same
record. Running records whose lease expired are claimable again; qffect remains
an at-least-once queue, so handlers must be idempotent at their application
side-effect boundary.

Settling a claim must be conditional on the lease token that was returned by
the claim operation. A stale worker must not complete, retry, fail, or release a
record after another worker has reclaimed it. If the current `QffectStorage`
port cannot express this safely, the port must be amended before shipping the
PostgreSQL adapter as production-ready.

Lease, heartbeat, and due-time comparisons use timestamps supplied by the
runtime's Effect clock. Workers sharing one PostgreSQL database must run with
reasonably synchronized clocks; skew larger than the configured lease and
heartbeat budget can make claims recover too early or too late.

Adapter methods map infrastructure failures to qffect-owned typed storage
errors before crossing the port boundary:

- Drizzle query failures from `EffectDrizzleQueryError`.
- Effect SQL connection or transaction failures from `SqlError`.
- migration setup failures from Drizzle's migration errors.
- row or JSON payload decode failures from Effect Schema errors.

## Consequences

PostgreSQL becomes the productionization target for durable qffect storage.
The in-memory adapter remains useful for tests, demos, and local development,
but it is no longer the reference for cross-process coordination.

The first durable implementation must update the storage contract where needed
instead of forcing lease and heartbeat behavior through the current minimal
in-memory port. In particular, lease identity and stale-settlement protection
are required for production correctness.

SQLite is intentionally excluded from this production slice. A later SQLite ADR
may revisit it, but it must explain how the runtime stays Effect-first and how
its concurrency, lease, and migration behavior differ from PostgreSQL.

The PostgreSQL adapter may use raw SQL only when Drizzle cannot express the
required queue operation. Any raw SQL must stay adapter-local, use bound
parameters, and decode rows immediately before returning domain values.
