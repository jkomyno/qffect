---
'qffect': minor
---

Expected errors can now opt out of retries. An error that declares the new `PermanentFailureTypeId` field as `true` — statically on the class, or per instance through a getter (e.g. permanent for HTTP 4xx, retryable for 5xx) — settles the job terminally on the attempt that raised it, without consuming the remaining retry attempts. Previously the only way to stop retrying early was `Effect.die`, which misrecorded an expected business outcome as a `defect`.

The error stays in the typed error channel and is recorded as an `expected` failure; the new `isPermanentFailure` guard distinguishes a deliberate settlement from attempts exhaustion on a `job.failed` event. When concurrent expected failures disagree, the permanent one is recorded, since it alone decided the settlement. The decision is recorded in [ADR-0017](https://github.com/jkomyno/qffect/blob/main/docs/adrs/ADR-0017-mark-permanent-failures-on-error-values.md).
