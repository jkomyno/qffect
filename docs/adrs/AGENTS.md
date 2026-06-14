# ADR Guidance

## Purpose

This subtree records durable architecture decisions for `qffect`.

## Ownership

This guidance owns `docs/adrs/README.md`, `docs/adrs/ADR-0000-template.md`, and
all `docs/adrs/ADR-*.md` records. It does not own implementation files, package
READMEs, or release notes, though ADR changes often require those files to be
checked for consistency.

## Local Contracts

- Use the trimmed MADR shape in `ADR-0000-template.md`: Context, Decision,
  Consequences, and optional Links.
- Number ADRs sequentially as `ADR-NNNN-short-title.md`; keep the title line in
  the form `ADR-NNNN: Short decision title`.
- Valid statuses are `Proposed`, `Accepted`, `Rejected`, and `Superseded`.
- ADRs are not deleted. Rejected proposals stay for their rationale, and
  superseded or amended decisions keep their history.
- When a new ADR amends an earlier one, add the new ADR's `Amends:` pointer,
  update the earlier ADR's Status line with the amended-by pointer, and mirror
  that relationship in `docs/adrs/README.md`.
- Keep claims verifiable against current code, tests, package docs, and existing
  ADRs. Do not preserve stale behavior descriptions.

## Work Guidance

- Read `docs/adrs/README.md`, the template, and any ADRs that the change amends
  or depends on before editing.
- For implementation-driven decisions, inspect the relevant source and tests
  before writing the ADR so the record describes the real system.
- Keep one durable decision per ADR. Use Consequences for follow-up obligations,
  tradeoffs, and verification expectations.
- Public ADR prose must follow the repository-wide public documentation rules.

## Verification

- ADR-only changes: `pnpm lint:ci`.
- ADRs tied to implementation or public behavior also need the relevant package
  checks and the root handoff set: `pnpm lint:ci`, `pnpm typecheck`,
  `pnpm test`, and `pnpm build`.

## Child Guidance Index

No child guidance files are defined below this subtree today.
