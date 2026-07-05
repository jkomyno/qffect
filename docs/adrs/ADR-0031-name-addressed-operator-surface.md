# ADR-0031: Name-addressed operator surface

- Date: 2026-07-05
- Status: Accepted
- Amends: [ADR-0028](./ADR-0028-pause-and-resume-queues.md)

## Context

ADR-0028 made pause and resume durable queue controls, but exposed them through
the registry-scoped `Qffect` service. That is the right shape for application
code that already has `QueueDefinition`s and workers, but it is awkward for
operator tooling. A dashboard, CLI, deploy script, or support tool often has a
storage layer and a queue name, not the application's queue modules or runtime
registry.

The existing workaround is to fabricate queue definitions and construct a
throwaway `Qffect` layer only to call the two control methods. That repeats
validation logic outside the library and makes queue operation look coupled to
worker execution even though the storage port already owns the durable control
state.

Inspection has a second gap: storage persists the timestamp at which a queue was
paused, but `QueueSnapshot.pausedQueues` exposes only names. Operators can see
that a queue is paused, not when the pause took effect.

## Decision

Export standalone operator effects from the main `qffect` entrypoint:

- `pauseQueue(queueName, options?)`
- `resumeQueue(queueName, options?)`
- a name-shaped queue snapshot read over `inspectQueues`

These functions read `QffectStorage` from the Effect requirement channel and do
not require a `Qffect` runtime, registry, worker, or `QueueDefinition`. The
existing `QffectService.pauseQueue` and `QffectService.resumeQueue` methods stay
unchanged for registry-scoped application code.

Name-addressed pause and resume validate queue names against storage before
writing control state. A queue is known when `inspectQueues({ queueNames:
[name] })` returns a job group for the name or reports the name in
`pausedQueues`. Unknown names fail with a new typed `UnknownQueueNameError`.
Each call may explicitly allow unknown names so operators can pre-pause a queue
before it has any stored records. Empty or whitespace-only names fail even when
that override is present.

`QueueSnapshot.pausedQueues` changes from `readonly string[]` to sorted entries
of `{ queueName, pausedAt }`, sourced from the same control state that claim
enforcement reads. `makeQueueSnapshot` changes with the public type so adapter
implementations cannot discard `pausedAt`. Re-pausing an already-paused queue is
a no-op that preserves the original `pausedAt`; resume followed by pause records
a fresh timestamp.

The standalone snapshot read is a raw storage inspection operation. It does not
perform registry zero-group enrichment and does not update runtime inspection
metrics, because operator tooling should not be forced through worker-runtime
observability paths.

PostgreSQL-only job administration remains under `qffect/postgres`. The generic
operator surface is adapter-agnostic and sits on the existing storage port.

## Consequences

External tools can pause, resume, and inspect queues with only a storage layer.
Custom storage adapters do not need a new required method because validation is
composed from `inspectQueues` and `setQueuePaused`.

`QueueSnapshot.pausedQueues` is a public shape change and must be called out in
the release notes. Tests must pin the shared memory/PostgreSQL contract for
`pausedAt`, repeated pause no-op semantics, unknown-name validation, and the
explicit unknown-name override.

Queue-name validation is advisory, not a lock. A queue whose final stored record
is pruned becomes unknown again unless it is still paused, and operators use the
override when they deliberately want to write control state for a traceless
queue.

## Links

- [ADR-0028: Pause and resume queues](./ADR-0028-pause-and-resume-queues.md)
