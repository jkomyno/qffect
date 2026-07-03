---
'qffect': patch
---

Make PostgreSQL queue inspection read counts, running jobs, and paused queues from one read-only repeatable-read snapshot. Snapshot groups, running-job lists, paused-queue lists, and claim queue visit order now use deterministic code-unit string ordering across the memory and PostgreSQL adapters.
