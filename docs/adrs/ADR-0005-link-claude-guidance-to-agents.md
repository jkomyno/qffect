# ADR-0005: Link Claude guidance to agent guidance

- Date: 2026-06-10
- Status: Accepted

## Context

Different coding agents look for different repository guidance filenames. Duplicating guidance would create drift between instructions.

## Decision

Use `AGENTS.md` as the source of truth and make `CLAUDE.md` a symlink to it.

## Consequences

Agent guidance stays in one file. Any update to repository rules should edit `AGENTS.md` only.
