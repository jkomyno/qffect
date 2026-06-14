# ADR-0029: Add PostgreSQL admin inspection effects

- Date: 2026-06-15
- Status: Accepted
- Amends: [ADR-0010](./ADR-0010-productionize-storage-with-postgresql.md), [ADR-0018](./ADR-0018-bound-terminal-record-retention.md)

## Context

`inspectQueues` intentionally returns an operational queue snapshot: grouped
counts, running job progress, paused queues, and lease health. That is enough
for workers and lightweight health checks, but it is not enough for an
observability dashboard or control panel that must inspect retained terminal
rows, group failure causes, show migration state, replay a terminal job, or
delete one retained terminal row.

Letting dashboards query `qffect_jobs` directly would leak Drizzle tables,
PostgreSQL row details, and migration assumptions into UI code. Putting this
surface on the generic `QffectStorage` port would also be the wrong contract:
admin inspection is PostgreSQL-specific today, and replaying a retained row
uses the already-encoded payload and persisted retry snapshot rather than the
application's current job codecs.

## Decision

Expose a small PostgreSQL-specific admin surface from `qffect/postgres` on
`QffectStoragePostgres`:

- `inspectJobs(options?)` reads retained job rows into qffect-owned DTOs with
  encoded payloads, state, queue and job names, timestamps, attempts, priority,
  optional retry-policy snapshot, failure payload, progress, and lease
  metadata. It accepts selectors for queues, job names, states, and a bounded
  limit.
- `inspectSchemaStatus()` reads the real qffect migration ledger, reports the
  applied/latest known versions, and validates the schema against the current
  release.
- `replayTerminalJob(options)` clones one retained `completed` or `failed` row
  into a fresh `queued` row with a new job id, preserving the encoded input,
  queue/job names, priority, and retry-policy snapshot. It never mutates the
  terminal source row and does not copy the idempotency key. A legacy terminal
  row without a retry-policy snapshot returns a `missing-retry-policy` outcome
  instead of guessing retry semantics.
- `deleteTerminalJob(options)` deletes one retained `completed` or `failed`
  row and refuses queued or running rows.

These effects require `PgClient`; replay also requires `QffectIdGenerator`.
Expected operator outcomes such as `not-found`, `not-terminal`, and
`missing-retry-policy` are returned as data. Database, transaction, and row
decode failures still cross the boundary as `QffectStorageError`.

Queue pause and resume remain runtime operations on `Qffect.pauseQueue` and
`Qffect.resumeQueue`, because ADR-0028 requires registry validation before
mutating durable paused state.

## Consequences

Dashboards and admin tools can inspect and control retained PostgreSQL records
without importing Drizzle, private schema tables, or migration internals. The
same qffect-owned API can back both a web dashboard and non-UI operational
scripts.

The PostgreSQL subpath grows a public, adapter-specific admin surface. It must
stay documented, tested through the real adapter, and aligned with migrations.
Other storage adapters do not gain this surface by default; if a future adapter
needs equivalent admin controls, it should make its own adapter-specific
decision or a later generic admin-port decision.

Replay is intentionally limited. It can requeue retained records whose encoded
payload and retry-policy snapshot are still present, but it does not prove that
the application linked today can decode or execute that job. The worker remains
the enforcement point for current job-codec compatibility.

## Links

- [ADR-0010: Productionize storage with PostgreSQL](./ADR-0010-productionize-storage-with-postgresql.md)
- [ADR-0018: Bound terminal record retention](./ADR-0018-bound-terminal-record-retention.md)
- [ADR-0028: Pause and resume queues](./ADR-0028-pause-and-resume-queues.md)
