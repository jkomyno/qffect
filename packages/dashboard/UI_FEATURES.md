# @qffect/dashboard UI Feature Checklist

## Foundation

- [ ] TanStack Start app under `packages/dashboard` with typed routes, loaders,
      server functions, and package scripts.
- [ ] TanStack DB collections for live dashboard state seeded from loaders and
      refreshed from compact snapshots.
- [ ] Restrained product UI shell with sidebar navigation, top status bar,
      responsive desktop/mobile layout, keyboard-reachable controls, and clear
      loading/empty/error states.
- [ ] Dashboard DTOs that stay independent from Drizzle, PostgreSQL row shapes,
      and private qffect adapter internals.

## Read-Only Observability

- [ ] Overview page with queue health totals: backlog, due, delayed, running,
      expired leases, completed, failed, paused queues, terminal count, and
      recent throughput/failure indicators.
- [ ] Queues page grouped by queue and job name with paused state, next run
      time, oldest queued time, running jobs, active/expired lease split, and
      queue pressure.
- [ ] Jobs page with searchable/filterable/paginated rows for job id, queue,
      job name, state, priority, attempt, run time, idempotency key, worker,
      progress, and failure summary.
- [ ] Job detail page with payload view, retry policy snapshot, attempt history
      summary, priority, progress, lease/heartbeat metadata, failure details,
      and related queue context.
- [ ] Failures page grouped by job name, failure kind, message, first/last seen,
      count, and latest affected jobs.
- [ ] Workers page inferred from running jobs, showing worker ids, active jobs,
      expired claims, heartbeat age, and progress.
- [ ] Postgres/Ops page with schema status, qffect migration versions, retention
      status, and last prune result.

## Controls

- [ ] Queue pause/resume controls using qffect semantics: pause stops new claims
      only, running jobs continue to settle.
- [ ] Replay-as-new-job flow for terminal jobs, never mutating terminal records
      in place.
- [ ] Delete terminal-record controls guarded by confirmation and state checks.
- [ ] Run-retention-prune-now control with returned deleted counts.
- [ ] Read-only mode that hides or disables all mutating controls.

## Demo And Stress Harness

- [ ] Built-in demo scenario with thousands of synthetic jobs and a 90/10
      success/failure mix.
- [ ] Long-running Effect-first demo job that updates progress over roughly
      ten seconds, so pause/resume and worker views have visible running state.
- [ ] Scenario controls for enqueue burst, start/stop worker, pause/resume
      queues, inject failures, prune terminal records, and reset demo data.
- [ ] Deterministic tests for pause/resume observability, failure grouping,
      large job lists, and pending control states.

## Review And Polish

- [ ] Adversarial subagent review of architecture, UI behavior, tests, and
      qffect contract adherence.
- [ ] shadcn/improve-style UI review against current shadcn dashboard, sidebar,
      table, and chart guidance, with resulting fixes applied.
- [ ] Final responsive/a11y pass over dashboard pages and controls.
