---
'qffect': patch
---

Prevent concurrent PostgreSQL claimers from exceeding a queue's durable concurrency cap by taking the per-queue advisory lock before each claim statement counts running jobs.
