---
'qffect': patch
---

Index running records per queue in the memory storage adapter, mirroring the PostgreSQL claim lease index. `claimBatch` no longer scans the whole record map to count active leases and collect expired-lease candidates; it reads only the requested queues' running records (claiming 64 of 1k queued records drops from ~0.21ms to ~0.11ms at a 10k-record store).
