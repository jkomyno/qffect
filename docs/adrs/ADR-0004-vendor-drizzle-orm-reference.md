# ADR-0004: Vendor Drizzle ORM as a read-only reference

- Date: 2026-06-10
- Status: Accepted

## Context

`qffect` needs a SQL persistence posture for durable queue state, leases, attempts, and scheduling. Drizzle ORM provides typed SQL construction while still allowing the domain to remain independent from database-specific details.

## Decision

Pin the workspace catalog to `drizzle-orm@1.0.0-rc.3`.

Add `vendor/drizzle-orm` as a git submodule from `https://github.com/drizzle-team/drizzle-orm.git`, pinned to commit `771c61eb2317337b86827d8c2220b11731958268`.

Drizzle usage belongs behind SQL persistence adapters. Domain modules must not expose Drizzle row types, query builder types, or migration details.

## Consequences

SQL adapter work can inspect the exact Drizzle ORM source for the pinned version. The project still needs SQL adapter layers and queue table design before any durable runtime persistence code is added.
