---
'qffect': patch
---

Collapse the pre-release PostgreSQL schema ledger to a single baseline migration version 1. The baseline pins `COLLATE "C"` on ordering columns, adds the admin inspection index, and does not provide an upgrade path from the interim multi-version ledger because no released deployment has applied it.
