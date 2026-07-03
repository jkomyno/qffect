---
'qffect': patch
---

Keep worker streams alive when an individual or batch handler interrupts only its own execution unit. The released record is reclaimed without consuming an attempt instead of interrupting the whole worker.
