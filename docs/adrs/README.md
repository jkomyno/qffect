# Architecture Decision Records

This directory stores architecture decision records for `qffect`.

The format is a trimmed MADR style:

- Title: `ADR-NNNN: Short decision title`.
- Status: `Proposed`, `Accepted`, `Rejected`, or `Superseded`.
- Context: the problem and constraints.
- Decision: the chosen direction.
- Consequences: tradeoffs and follow-up obligations.

Use sequential numbers. Keep each ADR focused on one durable decision.

An ADR is never deleted: it records why the system is the way it is, including
decisions later reversed. When a newer ADR changes part of an earlier one, the
newer ADR declares `Amends:` and the earlier one's Status line gains an
"amended by" pointer; the "Amended by" column below mirrors those pointers, so
an ADR with an empty cell is current as written. A proposal that was explored
and declined is marked `Rejected` and kept for its rationale (ADR-0026); a
decision replaced wholesale would be marked `Superseded` instead — none is
today.

## Index

| ADR                                                                        | Status   | Title                                                              | Amended by                               |
| -------------------------------------------------------------------------- | -------- | ------------------------------------------------------------------ | ---------------------------------------- |
| [ADR-0001](./ADR-0001-record-architecture-decisions.md)                    | Accepted | Record architecture decisions                                      |                                          |
| [ADR-0002](./ADR-0002-adopt-effect-v4-beta.md)                             | Accepted | Adopt Effect v4 beta                                               |                                          |
| [ADR-0003](./ADR-0003-vendor-effect-reference.md)                          | Accepted | Vendor Effect as a read-only reference                             |                                          |
| [ADR-0004](./ADR-0004-vendor-drizzle-orm-reference.md)                     | Accepted | Vendor Drizzle ORM as a read-only reference                        |                                          |
| [ADR-0005](./ADR-0005-link-claude-guidance-to-agents.md)                   | Accepted | Link Claude guidance to agent guidance                             |                                          |
| [ADR-0006](./ADR-0006-initial-durable-queue-architecture.md)               | Accepted | Set the initial durable queue architecture posture                 | 0010                                     |
| [ADR-0007](./ADR-0007-define-high-level-effect-api.md)                     | Accepted | Define the high-level Effect API                                   | 0009, 0010, 0016, 0018, 0019, 0020       |
| [ADR-0008](./ADR-0008-design-minimal-in-memory-queue.md)                   | Accepted | Design the minimal in-memory queue                                 | 0009, 0010, 0016, 0019, 0020, 0021, 0022 |
| [ADR-0009](./ADR-0009-configure-runtime-via-context-references.md)         | Accepted | Configure the queue runtime through injectable services            | 0012                                     |
| [ADR-0010](./ADR-0010-productionize-storage-with-postgresql.md)            | Accepted | Productionize storage with PostgreSQL                              | 0018, 0019, 0020, 0029                   |
| [ADR-0011](./ADR-0011-storage-adapter-error-classification-and-retry.md)   | Accepted | Storage adapter error classification and retry discipline          | 0012, 0017                               |
| [ADR-0012](./ADR-0012-configure-runtime-policies-through-effect-config.md) | Accepted | Configure runtime policies through Effect Config                   | 0019                                     |
| [ADR-0013](./ADR-0013-schema-migration-ownership-and-validation.md)        | Accepted | Schema migration ownership and validation                          |                                          |
| [ADR-0014](./ADR-0014-adapter-config-ownership-and-shared-clients.md)      | Accepted | Adapter config ownership and shared clients                        |                                          |
| [ADR-0015](./ADR-0015-effect-as-peer-with-version-floors.md)               | Accepted | Declare effect as a peer dependency with version floors            |                                          |
| [ADR-0016](./ADR-0016-split-job-contracts-from-handlers.md)                | Accepted | Split job contracts from handlers so handlers can require services | 0020, 0030                               |
| [ADR-0017](./ADR-0017-mark-permanent-failures-on-error-values.md)          | Accepted | Mark permanent failures on error values                            |                                          |
| [ADR-0018](./ADR-0018-bound-terminal-record-retention.md)                  | Accepted | Bound terminal record retention                                    | 0029                                     |
| [ADR-0019](./ADR-0019-use-data-shaped-retry-backoff-strategies.md)         | Accepted | Use data-shaped retry backoff strategies                           |                                          |
| [ADR-0020](./ADR-0020-add-durable-batch-handlers.md)                       | Accepted | Add durable batch handlers                                         | 0021, 0022                               |
| [ADR-0021](./ADR-0021-own-worker-settlement-fibers.md)                     | Accepted | Own worker settlement fibers so interruption drains them           | 0022                                     |
| [ADR-0022](./ADR-0022-claim-continuously-per-slot.md)                      | Accepted | Claim continuously per worker slot                                 |                                          |
| [ADR-0023](./ADR-0023-add-job-priorities.md)                               | Accepted | Add job priorities                                                 |                                          |
| [ADR-0024](./ADR-0024-add-batch-enqueue.md)                                | Accepted | Add batch enqueue                                                  |                                          |
| [ADR-0025](./ADR-0025-add-per-job-execution-timeouts.md)                   | Accepted | Add per-job execution timeouts                                     |                                          |
| [ADR-0026](./ADR-0026-add-recurring-schedules.md)                          | Rejected | Recurring schedules stay in userland                               |                                          |
| [ADR-0027](./ADR-0027-bound-priority-starvation.md)                        | Accepted | Bound priority starvation with a max-wait override                 |                                          |
| [ADR-0028](./ADR-0028-pause-and-resume-queues.md)                          | Accepted | Pause and resume queues                                            | 0031                                     |
| [ADR-0029](./ADR-0029-add-postgres-admin-inspection-effects.md)            | Accepted | Add PostgreSQL admin inspection effects                            |                                          |
| [ADR-0030](./ADR-0030-expose-handler-execution-identity.md)                | Accepted | Expose handler execution identity                                  |                                          |
| [ADR-0031](./ADR-0031-name-addressed-operator-surface.md)                  | Accepted | Name-addressed operator surface                                    |                                          |
