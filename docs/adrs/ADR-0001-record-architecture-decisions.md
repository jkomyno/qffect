# ADR-0001: Record architecture decisions

- Date: 2026-06-10
- Status: Accepted

## Context

`qffect` will accumulate decisions across domain modeling, durable persistence, worker execution, retry behavior, scheduling, and public API shape. These decisions need a durable record so later changes can explain why the current design exists.

## Decision

Use `docs/adrs/` for architecture decision records. Records use sequential numbers and a trimmed MADR structure: context, decision, and consequences.

## Consequences

New durable architecture choices should add an ADR or update a superseding ADR. Small implementation details can stay in code review or inline comments when they do not change product or architecture direction.
