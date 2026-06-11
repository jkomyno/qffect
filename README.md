# qffect

`qffect` is an Effect-first durable queue utility for TypeScript.

The project is intended to model queue definitions, jobs, retries, scheduling, persistence, and workers with typed Effects, Schema-backed data boundaries, and explicit adapters for infrastructure.

## Status

This repository contains the project conventions, architecture records, vendored source references, baseline TypeScript monorepo tooling, the single-process in-memory runtime slice, and the first PostgreSQL-backed durable storage adapter.

## Architecture Posture

- Use Effect and Schema for domain modeling, validation, execution flow, and concurrency.
- Represent expected failures with typed errors.
- Keep persistence and execution backends behind ports and adapters.
- Use Drizzle ORM for SQL persistence adapters without leaking Drizzle row or query types into domain code.
- Treat `vendor/effect` and `vendor/drizzle-orm` as read-only references.

## Development

This repo is pinned to `pnpm@11.3.0`.

```bash
corepack enable
corepack prepare pnpm@11.3.0 --activate
pnpm install
```

Common checks:

```bash
pnpm lint:ci
pnpm typecheck
pnpm test
pnpm build
```

## Repository Layout

- `docs/adrs/`: architecture decision records.
- `docs/vendoring.md`: vendored reference provenance and refresh process.
- `packages/qffect`: queue definitions, runtime service, in-memory storage adapter, and PostgreSQL storage adapter.
- `packages/examples`: reusable example job definitions, runnable demos, and integration tests.
- `vendor/effect`: pinned Effect source reference.
- `vendor/drizzle-orm`: pinned Drizzle ORM source reference.

## License

MIT
