# ADR-0017: Mark permanent failures on error values

- Date: 2026-06-12
- Status: Accepted
- Amends: [ADR-0011](./ADR-0011-storage-adapter-error-classification-and-retry.md)

## Context

ADR-0011 classifies job outcomes by Effect doctrine: expected (typed) errors
retry, defects fail immediately, interruptions release the claim. The
classification has a gap: some expected errors describe outcomes that retrying
can never change — an invalid recipient, an HTTP 404, a rejected card. They
are legitimate business outcomes, so they belong in the typed error channel,
yet the runtime retried them up to `attempts` like any other expected error.

The only way to stop early was `Effect.die`, which is semantically wrong
twice over: it records an expected business outcome as a `defect` in the
persisted `JobFailure` (an operator reading the record sees "bug"), and it
erases the typed error from the handler's error channel, so callers
composing with the job's effect lose the type.

Established queue libraries treat the signal as a property of the error: a
worker that catches a designated "unrecoverable" error class moves the job to
failed regardless of remaining attempts. The qffect equivalent must stay
typed and must not force a dedicated error class, because handlers already
have domain error types.

## Decision

Permanence is a property of the error value, declared by the error itself and
read by the runtime when it records a failure.

`model.ts` exports a marker in Effect v4 type-id style:

```ts
export const PermanentFailureTypeId = '~qffect/PermanentFailure'

export interface PermanentFailure {
  readonly [PermanentFailureTypeId]: boolean
}

export declare const isPermanentFailure: (value: unknown) => value is PermanentFailure
```

An error class declares the field statically
(`readonly [PermanentFailureTypeId] = true`) when retrying can never help, or
computes it per instance with a getter (e.g. permanent for HTTP 4xx,
retryable for 5xx). Only the value `true` opts out; the key is a plain string,
so the marker survives JSON serialization into the persisted failure.

`recordFailure` consults the marker after the expected/defect/interruption
classification: an expected error that is a permanent failure settles the job
terminally, exactly like exhausting attempts, and is recorded with
`kind: 'expected'`. When a cause holds several concurrent expected errors, a
permanent one wins the collapse into `JobFailure`, because it alone decided
the settlement; defects still win over expected errors, unchanged.

No event or storage shape changes: the outcome surfaces as the existing
`job.failed` event, and `isPermanentFailure(failure.error)` distinguishes it
from attempts exhaustion. The decision is made where the knowledge lives —
the failure site — so it is indifferent to ADR-0016's proposed
contract/handler split: the marker travels on the error value through the
error channel, not on the definition.

## Alternatives considered

**A `retryable` predicate on the job definition** (Effect's
`Schedule.recurWhile` shape). Typed against the job's error union, but it
puts handling policy on the durable contract — the exact fusion ADR-0016 is
unwinding ("errors are a property of handling, not of the contract") — and it
separates the knowledge from the failure site: a helper deep inside the
handler knows a 404 is permanent; the definition does not.

**A qffect-provided wrapper error class** (`UnrecoverableError` transliterated).
Wrapping pollutes the handler's error union with a qffect type, every fail
site must remember to wrap, and unwrapping at the boundary loses the original
type. Rejected; the marker lets domain errors stay themselves.

**A `permanent` field on `JobFailure`.** Redundant: `JobFailure` describes why
the attempt failed, while the retry decision is already explicit in which
event settles the job (`job.retrying` vs `job.failed`), and the marker is
readable on the recorded error itself — including after the JSON round-trip,
since the key is a string.

## Consequences

- Additive public API: `PermanentFailureTypeId`, `PermanentFailure`, and
  `isPermanentFailure` from the `qffect` entrypoint. No breaking change.
- A permanently failed record shows `attempt < maxAttempts` with
  `state: 'failed'`; the recorded expected error carries the marker, which is
  how readers tell deliberate settlement from attempts exhaustion.
- The cause collapse now prefers a permanent expected error over its
  concurrent siblings; covered by unit tests alongside the immediate-failure
  and per-occurrence-permanence paths.

## Links

- [ADR-0011: Storage adapter error classification and retry discipline](./ADR-0011-storage-adapter-error-classification-and-retry.md)
- [ADR-0016: Split job contracts from handlers](./ADR-0016-split-job-contracts-from-handlers.md)
