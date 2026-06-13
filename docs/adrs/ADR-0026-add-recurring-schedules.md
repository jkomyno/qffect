# ADR-0026: Recurring schedules stay in userland

- Date: 2026-06-13
- Status: Rejected

## Context

ADR-0007 deferred recurring schedules over "schedule identity, time zones,
missed-run behavior, backfill, overlap, and scheduler ownership". A cron-driven
recurrence — "enqueue this job every night at 02:00 UTC" — is a real need for
some deployments, and the pinned Effect version even ships a `Cron` module that
parses expressions and computes adjacent occurrences in an explicit zone, so the
expression handling would need no new dependency.

An earlier draft of this ADR proposed building recurrence into the runtime: a
durable `StoredScheduleRecord` table under the migration regime, three new
storage-port operations (`upsertSchedules`, `listDueSchedules`,
`advanceSchedule`) on both adapters, a reconciliation step at worker start, a
second duty in the maintenance path that ticks due schedules, a derived
per-occurrence idempotency key for exactly-once enqueueing across racing workers
without leader election, DST-aware occurrence math, and a new
`schedule.ticked` worker event plus a `defineSchedule` declaration surface and a
`schedules` slot on `QffectOptions`.

## Decision

**Rejected. Recurrence is not the queue's job; it stays in userland.**

qffect's stated reason to exist is a small, Effect-first durable queue for RAG
ingestion with far fewer moving parts than Kafka or BullMQ. A built-in scheduler
works against exactly that: it is the single largest surface on the roadmap —
a new durable table and migration version, three storage-port methods times two
adapters, a second responsibility welded onto the maintenance path, calendar and
daylight-saving math the rest of the runtime never needs, and a new public
declaration and event vocabulary — bought to solve a problem that is one line of
caller code away.

Recurrence is a _time source_ deciding **when** to enqueue. qffect already owns
everything **downstream** of an enqueue — validation, idempotency, retry
snapshots, leases, events, retention. Keeping the time source outside the
library draws the boundary where it belongs: the queue does durable execution,
the caller (or the platform's own scheduler) decides cadence. Anything that can
call `enqueue` on a timer composes with qffect already, and the per-occurrence
idempotency key — the one genuinely queue-aware piece — is a property the caller
supplies, not machinery the runtime must grow a table to maintain:

```ts
// A platform cron (systemd timer, k8s CronJob, Effect `Schedule.cron` in a
// dedicated fiber, a one-line GitHub Action) calls this on the cadence it owns,
// passing its own occurrence stamp. The occurrence-keyed idempotency makes a
// double-fire across overlapping triggers a no-op, exactly as a built-in
// scheduler would have — without a durable schedule table, a tick loop, or DST
// math inside the queue.
const fireOccurrence = (occurrence: string) =>
  qffect.enqueue(NightlyReindex, input, {
    idempotency: { key: `nightly-reindex:${occurrence}` },
  })
```

This keeps "what recurs in this system" in the platform layer that already
answers "what runs on a timer", and keeps qffect's durable core focused on the
queue semantics that are hard to get right — claims, leases, retries,
idempotency, retention — rather than re-implementing a scheduler that every host
environment already provides.

If a future deployment proves it genuinely needs scheduling coupled to the
durable record (e.g. catch-up semantics the platform scheduler cannot express),
it can be revisited as a fresh ADR; the explored design is preserved in this
file's git history. It is not part of the pre-1.0 surface.

## Consequences

- No `defineSchedule`, no `schedules` registry slot, no `StoredScheduleRecord`
  table, no schedule storage-port operations, no `schedule.ticked` event. The
  public surface and the storage port stay as ADR-0024/0025 left them.
- The recurrence recipe (a platform timer plus an occurrence-stamped idempotency
  key) belongs in the package documentation as a usage pattern, not as an API.
- The COMPARISON.md "scheduled/recurring jobs" row stays a deliberate gap with a
  documented userland answer, not a missing feature to engineer around.

## Links

- [ADR-0007: Define the high-level Effect API](./ADR-0007-define-high-level-effect-api.md)
- [ADR-0018: Bound terminal record retention](./ADR-0018-bound-terminal-record-retention.md)
- [ADR-0024: Add batch enqueue](./ADR-0024-add-batch-enqueue.md)
