# @qffect/dashboard

`@qffect/dashboard` is a private workspace package for the self-hosted qffect observability control panel. It is run from this repository, not installed from npm. The dashboard uses TanStack Start for the app shell, route loaders, and server functions; React 19 for the UI; and Effect for server-side configuration and qffect integration.

## What It Is

The dashboard shows qffect queue state through an operational control panel: overview metrics, queues with pause/resume state, a retained jobs list, job detail pages, failure groups, workers inferred from running jobs, and a Postgres Ops page for schema, migration, retention, and throughput status. [UI_FEATURES.md](./UI_FEATURES.md) is the detailed implementation checklist.

- Overview, queues, jobs, job detail, failures, workers, and Postgres Ops routes.
- Queue controls in demo mode, with Postgres mode read-only in v1.
- Source status and read-only status shown in the app shell.

## Source Modes

The dashboard has two source modes.

**Demo mode** is the default and needs no configuration. It uses a deterministic in-memory data harness with mutating controls for pause/resume, replay, delete, prune, enqueue bursts, injected failures, long-running jobs, worker start/stop, and reset. Nothing touches a real system.

**Postgres mode** is selected by `QFFECT_DASHBOARD_POSTGRES_URL` or by `QFFECT_DASHBOARD_SOURCE=postgres`. It reads a real qffect PostgreSQL storage schema through qffect's public storage and admin APIs: queue snapshots, the newest 5,000 retained job rows, throughput, and schema/migration status. It is read-only in v1.

## Security Posture

Postgres mode is read-only by design in v1. Every mutating control is rejected server-side; no environment variable can enable writes. The server ignores attempts to arm writes, including any `VITE_`-prefixed variable, because those variables are client-bundle configuration and must never control server behavior.

The dashboard ships no authentication or authorization. Anyone who can reach it can read everything it shows, including job payload previews, which may contain sensitive data. Deploy it behind your own access control, such as a VPN, oauth2-proxy, or reverse-proxy basic auth. Do not expose it to the public internet.

The Postgres connection string is validated and kept redacted in logs and errors, but the process still needs read access to the qffect schema. Use a least-privilege read-only database role when you can.

## Environment Variables

| Variable                        | Effect                                                                                                                                                               |
| ------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `QFFECT_DASHBOARD_SOURCE`       | Explicit source selector: `demo` or `postgres`. Wins over URL presence.                                                                                              |
| `QFFECT_DASHBOARD_POSTGRES_URL` | Postgres connection string (`postgres://` or `postgresql://`). Its presence selects Postgres mode when `QFFECT_DASHBOARD_SOURCE` is unset. Validated; kept redacted. |
| `QFFECT_DASHBOARD_READONLY`     | `true` forces demo mode read-only. Postgres mode is always read-only regardless of this flag.                                                                        |

## Running

Run the dashboard from the repository root:

```bash
pnpm install
pnpm --filter @qffect/dashboard dev
QFFECT_DASHBOARD_POSTGRES_URL=postgres://... pnpm --filter @qffect/dashboard dev
pnpm --filter @qffect/dashboard build
pnpm --filter @qffect/dashboard test
pnpm --filter @qffect/dashboard typecheck
```

The dev server listens on `http://localhost:3010`. With no configuration it starts in demo mode.
