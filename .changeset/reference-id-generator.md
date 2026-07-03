---
'qffect': minor
---

Convert `QffectIdGenerator` from a `Context.Service` with an explicit default layer to a `Context.Reference` with an ambient default. Enqueue and PostgreSQL replay effects no longer require generator provisioning for the default, while `Layer.succeed(QffectIdGenerator, fn)` and `Effect.provideService(QffectIdGenerator, fn)` overrides keep the same shape.
