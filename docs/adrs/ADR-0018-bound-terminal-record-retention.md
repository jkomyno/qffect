# ADR-0018: Bound terminal record retention

- Date: 2026-06-12
- Status: Accepted, amended by [ADR-0029](./ADR-0029-add-postgres-admin-inspection-effects.md) (PostgreSQL admin inspection effects)
- Amends: [ADR-0007](./ADR-0007-define-high-level-effect-api.md), [ADR-0010](./ADR-0010-productionize-storage-with-postgresql.md)
- Extends: [ADR-0012](./ADR-0012-configure-runtime-policies-through-effect-config.md), [ADR-0013](./ADR-0013-schema-migration-ownership-and-validation.md)

## Context

`COMPARISON.md` currently says completed and failed records are kept forever
because qffect has no cleanup policy. That statement is accurate, but it is
not an acceptable production posture for the PostgreSQL adapter.

Terminal records are no longer claimable work. They are useful for
idempotency, failure inspection, and short-term operational debugging, but
keeping every completed or failed row forever makes `qffect_jobs` and its
indexes grow without bound. A real deployment that processes jobs steadily
will pay for that growth in table bloat, index size, vacuum work, backups,
query planning, and slower schema changes.

The root cause is architectural: the storage contract models enqueue, claim,
heartbeat, and settlement, but it does not model the terminal lifecycle after
settlement. ADR-0010 made PostgreSQL the production storage target, yet its
schema only has the version-1 table and claim/idempotency indexes. There is
no port method that can prune terminal records consistently across adapters,
and there are no Postgres indexes shaped for efficient deletion by terminal
timestamp.

This also intersects with idempotency. Today, the PostgreSQL adapter enforces
idempotency through the live `qffect_jobs` row: `(job_name, idempotency_key)`
is unique while that row exists. Deleting a terminal row necessarily releases
that key unless qffect adds a separate idempotency ledger, which would itself
need a retention policy.

ADR-0013 established the checksummed migration ledger, exported artifacts,
and `runMigrations: false` validation path. It currently validates only one
versioned schema step. Terminal retention is the first schema change that
should exercise that multi-version path.

## Decision

Treat bounded terminal retention as a correctness requirement for production
PostgreSQL usage. qffect should not invite users to run the PostgreSQL adapter
for real while completed and failed records grow forever.

Add a qffect-owned terminal retention policy with separate settings for
completed and failed records. The built-in production defaults must be
bounded by both age and count; exact default values belong in the
implementation and README, but `forever` is not the default. Users may widen,
shorten, or explicitly disable retention, but disabling it is an explicit
operator choice, not the library's production posture.

The two bounds play different roles, and their scope is part of the contract:

- The **age bound** is the operative, documented knob. It applies uniformly
  per record, so the user-facing contract — how long a failure stays
  inspectable, how long an idempotency key stays deduplicating — is a
  duration an operator can reason about per job.
- The **count bound** is a global hard backstop per terminal state, not a
  per-job fairness tool, and its default is deliberately large. When it
  triggers, eviction is oldest-first across all job names. Scoping counts per
  job name was considered and rejected: a per-name cap cannot bound total
  storage when job-name cardinality is unbounded, which forfeits the hard
  bound this ADR exists to provide. The documented consequence is that
  sustained overflow past the backstop shortens the effective age window —
  under storage pressure, bounding the table wins over fairness between job
  names.

Retention settings and the maintenance cadence are runtime policies in the
ADR-0012 sense: `Context.Reference`s with defaults, resolved from
`QFFECT_RETENTION_*` environment variables by `QffectRuntimePolicies`, and
overridable with ordinary layers. Exact variable names belong to the
implementation and README.

The runtime computes retention cutoffs from Effect's clock and those policy
references. Adapters do not read configuration and do not call database-local
time functions to decide eligibility. The storage port gains a maintenance
operation, tentatively named `pruneTerminalRecords`, that receives:

- cutoff timestamps for completed and failed records;
- maximum retained counts for completed and failed records;
- a batch limit, so one cleanup pass never monopolizes the database;
- the current `DateTime.Utc`, for deterministic tests and consistent event
  timing.

The operation returns the number of deleted records by state and fails through
`QffectStorageError`. It must never delete `queued` or `running` records.
Pruning is idempotent: concurrent workers or repeated maintenance runs may do
less work than requested, but they must not corrupt live claims or settleable
records.

The worker runtime invokes pruning on the configured maintenance cadence, and
each pass surfaces on the worker event stream with the deleted counts per
state — the stream stays the one observability surface for everything a
worker does; the exact event shape belongs to the implementation. Because
enforcement is periodic, the operational bound between passes is the
configured count plus one cadence interval of throughput; the cadence default
must keep that slack small relative to the backstop. A deployment may also
run the same port operation from an external scheduler if it wants cleanup
independent of worker lifetimes. Either path uses the same storage contract;
operators should not be told to run ad hoc SQL against qffect-owned tables.

PostgreSQL implements the policy with migration version 2. The migration adds
partial retention indexes over terminal timestamps, at least:

- `qffect_jobs_completed_retention_idx` on `completed_at` and `job_id` for
  rows where `state = 'completed'`;
- `qffect_jobs_failed_retention_idx` on `failed_at` and `job_id` for rows
  where `state = 'failed'`.

The version-2 step is part of `migrationSteps`, appears in
`QffectStoragePostgres.migrations`, and is validated by
`QffectStoragePostgres.validateSchema`. With `runMigrations: false`, a
database missing version 2 must fail at startup with the ADR-0013 "schema is
behind this release" failure instead of running cleanup against an
unindexed table.

Retention also bounds qffect's current idempotency guarantee for terminal
records. A duplicate enqueue with the same `(job_name, idempotency_key)` is
deduplicated only while the original job row remains retained. After pruning,
the key may be used again. A future ADR may introduce a separate idempotency
ledger or richer idempotency TTLs, but permanent idempotency through
permanent terminal rows is rejected because it recreates the unbounded-growth
bug.

## Alternatives considered

**Leave cleanup to operators.** Rejected. External SQL cannot know qffect's
idempotency contract, future schema shape, or adapter invariants. It also
keeps the storage port incomplete: custom adapters would still have no
contract to implement.

**Keep terminal records forever and call them an audit log.** Rejected.
ADR-0007 makes jobs fire-and-forget and leaves durable application artifacts
to application-owned storage. qffect's queue table is operational state, not
a permanent audit store. Users that need audit history should persist worker
events or domain records outside qffect.

**Use only age-based cleanup.** Rejected. A high-throughput queue can create
an unbounded number of terminal records inside any age window. Age is useful
for operator expectations, but count is the hard storage bound.

**Use only count-based cleanup.** Rejected. Count bounds storage, but it gives
operators no temporal expectation for how long recent failures remain
inspectable. qffect needs both dimensions.

**Scope the count bound per job name.** Rejected as the primary bound. A
per-name cap reads as fairer — one chatty job cannot evict another job's
recent failures or idempotency keys — but it cannot bound the table when
job-name cardinality is unbounded, it triples the retention index footprint
(ranked deletion needs name-leading indexes alongside the timestamp-leading
ones the age scan needs), and the fairness it buys only matters in the
overflow regime where bounding storage is the point. The age bound carries
the per-job contract instead; the global backstop stays an emergency bound.

**Move completed and failed records to an archive table.** Deferred. An
archive table without a retention policy is still unbounded. A separate table
may become useful if qffect later grows job querying, result retention, or
audit exports, but it is not necessary to fix the production storage bug.

## Consequences

Terminal records become bounded operational state. Completed and failed rows
remain available for recent inspection and idempotency within the configured
window, then qffect deletes them.

The storage port grows a maintenance capability that all adapters must
implement. The in-memory adapter can implement it with the same deterministic
cutoff and count semantics, keeping unit tests adapter-agnostic.

The PostgreSQL adapter gains its first schema migration after version 1. This
proves ADR-0013's multi-version ledger, SQL artifacts, checksum validation,
and `runMigrations: false` startup checks.

Documentation and comparisons must stop presenting idempotency as permanent
once this ships. The accurate contract is "deduplicated while the original
record is retained" unless a later idempotency ledger changes that.

## Links

- [ADR-0007: Define the high-level Effect API](./ADR-0007-define-high-level-effect-api.md)
- [ADR-0010: Productionize storage with PostgreSQL](./ADR-0010-productionize-storage-with-postgresql.md)
- [ADR-0013: Schema migration ownership and validation](./ADR-0013-schema-migration-ownership-and-validation.md)
- [`COMPARISON.md`](../../COMPARISON.md), row "Completed/failed retention"
