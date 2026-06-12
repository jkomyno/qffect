# ADR-0006: Set the initial durable queue architecture posture

- Date: 2026-06-10
- Status: Accepted, amended by [ADR-0010](./ADR-0010-productionize-storage-with-postgresql.md) (PostgreSQL durable storage)

## Context

A durable queue utility needs to coordinate job definitions, enqueueing, attempts, retries, leases, scheduling, worker execution, and observability. These concerns should remain testable without binding the domain to one database, worker runtime, or deployment platform.

## Decision

Start from an Effect-first ports-and-adapters architecture:

- Domain types, queue definitions, job payloads, retry policy, and expected failures use Effect and Schema.
- Persistence is expressed through interfaces owned by `qffect`.
- SQL persistence adapters use Drizzle ORM internally.
- Execution backends, clocks, and worker coordination are adapters rather than domain dependencies.
- Public APIs expose `qffect` concepts, not infrastructure row or query types.

This ADR records the initial posture only. The first in-memory runtime slice is covered by [ADR-0008](./ADR-0008-design-minimal-in-memory-queue.md); database tables, migrations, and durable worker coordination remain future decisions.

## Consequences

Implementation work should introduce domain contracts before concrete adapters. SQL and runtime packages can evolve independently as long as they preserve the port boundaries.
