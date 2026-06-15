# ADR-0030: Expose handler execution identity

- Date: 2026-06-15
- Status: Accepted
- Amends: [ADR-0016](./ADR-0016-split-job-contracts-from-handlers.md)

## Context

qffect already fences its own queue state. A worker claims records with a
runtime-generated lease token, heartbeats that token while the handler runs, and
settles only when the current stored claim still matches. That keeps stale
workers from completing, retrying, failing, releasing, or updating progress for
records they no longer own.

Handlers often perform their own external writes before qffect settlement:
database updates, search-index writes, provider calls, child enqueueing, or
status rows in an application table. qffect cannot enforce those systems'
consistency rules, but it should give handler code a first-class identity for
the currently claimed execution so users do not invent their own ad hoc tokens
or reach into qffect's storage lease fields.

`ctx.jobId` is not enough for that role. It is the stable durable record
identity and intentionally does not change across retries or expired-lease
recovery. `ctx.attempt` changes for retrying executions, but it is not unique
across workers and does not identify the current claim. Exposing raw
`workerId`/`leaseToken` fields would leak storage mechanics into the public
handler API.

## Decision

Add an opaque `ExecutionId` string type and `executionId` field to
`JobContext`.

The runtime derives the execution id from the claimed record it already holds.
It does not add a storage-port method, a persisted column, or a PostgreSQL
migration. The value has these public semantics:

- it is stable for the duration of one individual handler call or one batch item
  context;
- it changes when the same job record is claimed again under a fresh claim, such
  as after a retry or expired-lease recovery;
- different records in the same claim batch have different execution ids;
- it is opaque, and users must not parse it or depend on its string format.

Individual and batch handlers both receive the value through the existing
`JobContext`; batch handlers inherit it on each `BatchJobItem.ctx`. Worker events
do not grow an execution-id field, because events describe durable job lifecycle
state, not a user-facing fencing token for external stores.

Application code may store `ctx.executionId` alongside external writes and use
that store's own conditional-write semantics to reject stale updates. qffect
only enforces this ownership rule for qffect storage transitions.

## Consequences

The handler context gains one public field, so package docs, changelog, tests,
and generated declarations must stay aligned.

No storage schema changes are required. Existing records, custom storage
adapters, and migration artifacts keep working because the runtime computes the
value after claim.

The format remains deliberately private. A future durable step journal or
external-fence helper may reuse the concept, but it must preserve only the
semantics above, not today's string representation.

## Links

- [ADR-0016: Split job contracts from handlers so handlers can require services](./ADR-0016-split-job-contracts-from-handlers.md)
