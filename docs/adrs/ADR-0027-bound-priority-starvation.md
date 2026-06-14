# ADR-0027: Bound priority starvation with a max-wait override

- Date: 2026-06-13
- Status: Accepted

## Context

ADR-0023 made claim order strict `(priority, runAt, enqueuedAt, jobId)` and
declared starvation the meaning of the value, not a defect: "a steady stream of
high-priority records starves lower priorities for as long as it lasts."
Fairness was left to distinct queues, and aging was deferred to "a separate ADR
that must solve the index shape".

Strict priority with no floor is a liveness hole. A producer that keeps a queue
fed with priority-0 work makes every priority-1 record wait without bound — not
"longer", but forever while the flood lasts. For the workloads qffect targets
this is a real failure: a RAG ingestion deployment that shares one embedding-API
rate budget across an urgent path (priority `-1`) and a backfill path
(priority `1`) wants the urgent work first **and** wants the backfill to make
progress, not to halt for the duration of an urgent burst.

The repository's other durability defaults are bounded, not unbounded:
ADR-0018 bounds terminal retention by default precisely because an
unbounded-by-default table is a latent production problem an operator should opt
_out_ of, not _into_. Unbounded starvation is the same shape of latent problem,
and deserves the same treatment: a sane finite default, with an explicit opt-out
for deployments that genuinely want strict order.

## Decision

Add a **max-wait override** on top of ADR-0023's strict priority order. A
claimable record whose wait has exceeded the _priority starvation threshold_ is
"aged" and claims before any not-yet-aged record; aged records claim oldest-first
by `(runAt, enqueuedAt, jobId)`, and the remaining records keep the strict
`(priority, runAt, enqueuedAt, jobId)` order ADR-0023 defined.

A record's wait is measured from `runAt` — the instant it became (or becomes)
claimable — so a delayed or retried record does not "age" during its delay, and
both claimable populations (due `queued`, expired-lease `running`) are measured
on the same column ADR-0023 already orders them by. With threshold `T` and a
claim at `now`, the cutoff is `now - T`: a record is aged iff `runAt <= now - T`.
Because `T` is positive, an aged record is necessarily due, so aging never makes
a record claimable earlier — it only reorders records already claimable.

This is a **hard wait bound**, not continuous aging: once a record crosses the
cutoff it jumps ahead of all non-aged work, so no claimable record waits longer
than `T` plus the time to drain the aged set ahead of it, regardless of how hard
higher priorities flood. When nothing is aged — the common case between bursts —
behavior is exactly ADR-0023's strict priority.

### Policy

A new shared runtime policy, `QffectPriorityStarvationThreshold`, a
`Duration | 'unbounded'`, read from `QFFECT_PRIORITY_STARVATION_THRESHOLD` like
the other `QFFECT_*` references (ADR-0012):

- The default is **finite** — `5 minutes` — so the gap is closed out of the box,
  matching ADR-0018's bounded-by-default posture. Five minutes is long enough
  that priority still decides ordering through ordinary bursts and short enough
  that a starved record's worst-case wait is an operational SLA, not "until the
  flood stops". It is one knob; deployments tune it to their own latency budget.
- `'unbounded'` disables the override and restores ADR-0023's pure strict
  priority — the explicit opt-out, spelled the same way the retention bounds
  spell theirs.

The runtime resolves the threshold against the claiming fiber and passes the
already-computed cutoff to the storage port, never the policy itself — adapters
stay free of configuration and clock reads, exactly as they are for retention
cutoffs (ADR-0018). The storage request gains one optional field:

```ts
export interface ClaimBatchStorageRequest {
  // ...existing fields...
  /**
   * Starvation cutoff (ADR-0027): a claimable record whose `runAt` is at or
   * before this instant is claimed before any not-yet-aged record,
   * oldest-`(runAt, enqueuedAt, jobId)`-first; the rest keep strict
   * `(priority, runAt, enqueuedAt, jobId)` order. Absent (an `'unbounded'`
   * threshold) means no override — pure ADR-0023 priority order.
   */
  readonly agedBefore?: DateTime.Utc
}
```

### PostgreSQL

The claim already drains each queue under its advisory lock by selecting
candidates under the queue's free capacity. With a cutoff present, each refill
runs two index-served selects in sequence instead of one, sharing the same free
capacity:

1. **Aged**, ordered `(run_at, enqueued_at, job_id)`, filtered `run_at <= cutoff`;
2. **The rest**, ordered `(priority, run_at, enqueued_at, job_id)`, filtered
   `run_at > cutoff`.

The two filters partition the claimable set on `run_at`, so the queries never
overlap and their concatenation is the effective order. Without a cutoff, the
single priority select is exactly ADR-0023's.

The aged select orders by `run_at` first, which the priority claim index
(`queue_name, state, priority, run_at, ...`) cannot serve without a sort, and
the aged population is the _whole_ queued backlog (not the small expired-lease
set), so a sort per claim would not do. A new ledger version adds the index that
serves it — originally `(queue_name, state, run_at, enqueued_at)`, the same
shape ADR-0023's migration dropped — under the ADR-0013 regime (new version at
ship time, checksummed, immutable, added to the required-relations probe). A
later migration extends the current physical shape to
`(queue_name, state, run_at, enqueued_at, job_id)` so the index matches the
oldest-first tie-break completely. The expired-lease branch keeps its bounded
sort, the small-population reasoning of ADR-0023 unchanged.

### In-memory

Per the data-structure doctrine, the adapter gets the analogue of the new query
rather than a second scan, and it reuses the existing per-queue claim index (the
priority buckets, each a min `BinaryHeap` over `(runAt, enqueuedAt, jobId)`)
rather than growing a parallel structure that could drift. Each bucket's root is
its own earliest-`runAt` record, so the globally oldest aged record is the
order-minimum of the accepted bucket roots — an O(buckets) walk. `BucketedMinHeap`
gains `peekMin` / `popMin`, the cross-bucket order-minimum among roots passing a
downward-closed predicate, beside the existing bucket-key-ordered
`peekFirst` / `popFirst`.

Claiming a queue then drains in two phases sharing the queue's capacity:

1. **Aged**: `popMin` with the "aged" predicate (`runAt <= cutoff`), merged with
   the aged expired-lease candidates, oldest-first;
2. **The rest**: the existing `popFirst` priority walk merged with the remaining
   expired candidates.

The aged predicate is downward-closed in the in-bucket `runAt` order (a bucket
whose root is not aged holds nothing aged), so the phase-1 walk skips whole
buckets exactly as the due-gating walk does. Without a cutoff, only phase two
runs — byte-for-byte ADR-0023's claim. No new structure, no new write path: the
override is two read strategies over the one claim index.

## Alternatives considered

**Leave it strict (ADR-0023 as-is).** Rejected. "Distinct queues for fairness"
does not answer the shared-capacity case — two queues partition the durable
concurrency budget, so they cannot express "urgent first, otherwise share one
budget", which is the exact case priorities exist for (ADR-0023's own argument
against dedicated queues). Strict-only leaves that case with an unbounded wait.

**Continuous aging (effective priority decays with wait).** Rejected, as
ADR-0023 anticipated. Decaying the effective priority by elapsed wait makes the
order between a long-waiting low priority and a fresh high priority depend on
`now`, which is no longer monotone with the due predicate the claim index relies
on: the index could no longer answer "oldest acceptable" by inspecting bucket
roots, and Postgres could no longer serve the order from an index. It smooths the
inversion the hard bound creates, but only by breaking the structure both
adapters claim through. The hard bound keeps both partitions `runAt`-ordered, so
due-gating stays monotone and both adapters keep serving claims from an index.

**Materialize an aged priority (periodically rewrite stored priority).**
Rejected for the same reason ADR-0023 rejected it: it turns the queue into a
write-amplification machine and makes the durable priority a moving value rather
than the inspectable contract enqueue resolved.

**Default the threshold to `'unbounded'` (opt-in).** Rejected. It would ship the
same liveness hole and merely make it configurable. ADR-0018's precedent is that
the safe bound is the default and the unbounded posture is the deliberate
opt-out; a finite default is what actually closes the gap.

## Consequences

A new shared policy reference and `QFFECT_*` variable, one optional field on the
claim request, two `BucketedMinHeap` methods, a two-phase claim in both adapters,
and one new PostgreSQL ledger version and claim index (with the write
amplification a second index implies on enqueue, claim, retry, and release —
accepted because the aged phase scans the full queued backlog and must be
index-served). ADR-0023's "ordering is strict, and documented as strict" section
is superseded by this one: ordering is strict _up to_ the starvation threshold.

The hard bound can cause a burst of priority inversion when many records cross
the cutoff at once and are then served ahead of fresh high-priority work; this is
the bounded-wait guarantee doing its job, and it is the deliberate trade against
continuous aging's smoothness. Operators who want strict order back set the
threshold to `'unbounded'`.

Tests must cover the override in both adapters:

- with a finite cutoff, an aged low-priority record claims ahead of a fresh
  high-priority record, and aged records claim oldest-first among themselves;
- with no cutoff (`'unbounded'`), claim order is exactly ADR-0023's strict
  priority — the existing claim-order contract, unchanged;
- the cutoff is measured from `runAt`, so a not-yet-due record never counts as
  aged, and a delayed/retried record ages only from its new `runAt`;
- aged and non-aged expired-lease records interleave with the queued populations
  in the right phase;
- the policy resolves `QFFECT_PRIORITY_STARVATION_THRESHOLD` (duration or
  `'unbounded'`) and defaults to five minutes;
- `BucketedMinHeap.peekMin` / `popMin` return the cross-bucket order-minimum
  among accepted roots and skip rejected and emptied buckets.

## Links

- [ADR-0012: Configure runtime policies through Effect Config](./ADR-0012-configure-runtime-policies-through-effect-config.md)
- [ADR-0013: Schema migration ownership and validation](./ADR-0013-schema-migration-ownership-and-validation.md)
- [ADR-0018: Bound terminal record retention](./ADR-0018-bound-terminal-record-retention.md)
- [ADR-0023: Add job priorities](./ADR-0023-add-job-priorities.md)
