---
'qffect': minor
---

**Breaking:** job contracts are split from handlers, so handlers can require services from the Effect environment. The decision is recorded in [ADR-0016](https://github.com/jkomyno/qffect/blob/main/docs/adrs/ADR-0016-split-job-contracts-from-handlers.md).

`defineJob` now declares only the durable contract — name, queue, input codec, retry policy — and loses `run` together with the `Error` type parameter. The new `defineHandler(job, run)` binds a contract to the code workers execute; `run`'s typed error channel drives retries exactly as before, and its inferred service requirements flow out through `processJobs`/`runWorker` as the worker stream's `R`, where the application provides them as ordinary layers. Handler effects run in the fiber that consumes the worker stream, so services — including `Context.Reference` overrides — resolve at call time.

Migration:

- Move each `run` out of `defineJob` into `defineHandler(Job, run)`. Dependencies a job previously received through definition-site factories or closed-over layers can now come from the environment.
- Pass the handlers to the worker: `processJobs` and `runWorker` take a required `handlers` option. When `queues` is omitted, the worker polls the distinct queues of the handlers' jobs instead of every registered queue.
- `Qffect.layer({ jobs, queues })` keeps its signature and registers contracts only, so enqueue-only processes stop linking handler code entirely.

Worker startup now validates, before the first poll, that every handler binds a registered contract and that every job on a polled queue has a handler — claiming is queue-scoped, so a worker that could claim a job it cannot run refuses to start with an `InvalidDefinitionError` (now part of `QffectWorkerError`) instead of dropping, spuriously failing, or release-looping claims. Deployment skew is unchanged: records whose job name is outside the runtime's registry are still released for a wider worker and surface as `job.lost`/`unknown-job`.
