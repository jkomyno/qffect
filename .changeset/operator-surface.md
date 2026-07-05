---
'qffect': minor
---

Add name-addressed queue operation effects on the main entrypoint: `pauseQueue`, `resumeQueue`, and `inspectQueues` now let operator tools control and inspect queues with only a storage layer. This also changes the public `QueueSnapshot.pausedQueues` and `makeQueueSnapshot` shape from `string[]` to `{ queueName, pausedAt }[]`, exports `UnknownQueueNameError` / `QffectQueueOperationError`, and preserves the original `pausedAt` when an already-paused queue is paused again.
