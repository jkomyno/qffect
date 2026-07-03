---
'qffect': patch
---

Enforce definition identity in registry lookups: `Qffect.layer` rejects a job whose `queue` is a same-name object that is not the registered queue definition, and `enqueue`, `enqueueAll`, `pauseQueue`, and `resumeQueue` reject a same-name job or queue object that is not the registered contract. `QffectEnqueueError` and `QffectQueueControlError` now include `InvalidDefinitionError`.
