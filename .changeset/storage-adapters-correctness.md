---
'qffect': patch
---

Separate PostgreSQL advisory-lock families for claims, pruning, and migrations; clear per-run progress whenever retry, release, or claim starts a new run; and reject duplicate job ids before idempotency deduplication in the PostgreSQL storage adapter.
