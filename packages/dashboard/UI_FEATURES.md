# @qffect/dashboard UI Feature Checklist

## Foundation

- [x] TanStack Start app under `packages/dashboard` with typed routes, loaders,
      server functions, and package scripts.
- [x] TanStack DB collections for live dashboard state seeded from loaders and
      refreshed from compact snapshots.
- [x] Restrained product UI shell with sidebar navigation, top status bar,
      responsive desktop/mobile layout, keyboard-reachable controls, and clear
      loading/empty/error states.
- [x] Dashboard DTOs that stay independent from Drizzle, PostgreSQL row shapes,
      and private qffect adapter internals.
- [x] Source boundary that can run against deterministic demo data or qffect
      PostgreSQL snapshots/admin effects without reaching into adapter
      internals.

## Read-Only Observability

- [x] Overview page with queue health totals: backlog, due, delayed, running,
      expired leases, completed, failed, paused queues, terminal count, and a
      throughput readout (completed/s and failed/s over a trailing window).
- [x] Sidebar source indicator showing whether the server reads the built-in
      demo data or a Postgres source, plus a read-only badge.
- [x] Throughput is an exact Postgres aggregate returned as safe JavaScript
      counts (`QffectStoragePostgres.inspectThroughput`); the demo source
      derives it from its own simulated settlements.
- [x] Queues page grouped by queue and job name with paused state, next run
      time, oldest queued time, running jobs, active/expired lease split, and
      queue pressure.
- [x] Jobs page with searchable/filterable/paginated rows for job id, queue,
      job name, state, priority, attempt, run time, idempotency key, worker,
      progress, and failure summary, with URL-addressable search/filter/sort
      state.
- [x] Job detail page with payload view, retry policy snapshot, attempt history
      summary, priority, progress, lease/heartbeat metadata, failure details,
      and related queue context.
- [x] Failures page grouped by job name, failure kind, message, first/last seen,
      count, and latest affected jobs.
- [x] Workers page inferred from running jobs, showing worker ids, active jobs,
      expired claims, heartbeat age, and progress.
- [x] Postgres/Ops page with schema status, qffect migration versions, retention
      status, jobs-in-flight count when worker liveness is not observable, and
      last prune result.

## Controls

- [x] Queue pause/resume controls using qffect semantics: pause stops new claims
      only, running jobs continue to settle, and PostgreSQL mode goes through
      the runtime queue-control path.
- [x] Replay-as-new-job flow for terminal jobs, never mutating terminal records
      in place; PostgreSQL mode uses qffect-owned admin effects over retained
      encoded payloads.
- [x] Delete terminal-record controls guarded by an inline two-step confirm and
      state checks.
- [x] Run-retention-prune-now control with returned deleted counts; PostgreSQL
      mode runs qffect retention pruning so configured policy is honored.
- [x] Demo mode is mutable by default, while PostgreSQL mode defaults to
      read-only unless the server explicitly opts into mutating controls.
- [x] Server-side read-only guard so mutating server functions cannot bypass the
      browser UI state.
- [x] Controls scoped to the page that owns their target: pause/resume on the
      Queues cards, replay/delete on Job detail, retention plus the demo/stress
      harness on Postgres Ops. Overview, Jobs list, Failures, and Workers stay
      read-only.
- [x] Failed control actions surface the error in the panel message instead of
      clearing the pending state silently.

## Demo And Stress Harness

- [x] Built-in demo scenario with thousands of synthetic jobs and a 90/10
      success/failure mix.
- [x] Long-running Effect-first demo job that updates progress over roughly
      ten seconds, so pause/resume and worker views have visible running state.
- [x] Live simulation: when workers run, each poll advances a bounded, clock-gated
      tick that progresses, settles, and refills jobs, so progress and throughput
      move without a database. Gated on elapsed wall clock so sub-millisecond test
      calls stay deterministic.
- [x] Scenario controls for enqueue burst, start/stop worker, pause/resume
      queues, inject failures, prune terminal records, and reset demo data.
- [x] Deterministic tests for pause/resume observability, failure grouping,
      large job lists, URL search state, Postgres admin inspection/replay/delete,
      dashboard Postgres snapshot/status mapping and control wiring, drained
      paused queues, and pending control states.

## Concept Guidance

- [x] Accessible concept info tooltips (queues, workers, jobs, failures, and the
      ambiguous queue-health metrics, leases, heartbeats, idempotency, retry
      policy) that reveal on hover and keyboard focus and stay wired to their
      trigger through `aria-describedby`.

## Layout Constraints

- [x] Card grids (queue-health metrics, queue summaries, worker cards, ops
      status) capped at three per row, dropping to two then one as the row
      narrows.
- [x] Labeled chip groups for worker queues and running jobs, plus shared chip
      styling for failure job links, with an overflow indicator when a worker
      runs more jobs than are shown.

## Review And Polish

- [x] Adversarial subagent review of architecture, UI behavior, tests, and
      qffect contract adherence.
- [x] shadcn/improve-style UI review against current shadcn dashboard, sidebar,
      table, and chart guidance, with resulting fixes applied.
- [x] Final responsive/a11y pass over dashboard pages and controls.
