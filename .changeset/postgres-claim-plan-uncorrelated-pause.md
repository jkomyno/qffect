---
'qffect': patch
---

Speed up PostgreSQL `claimBatch` by making the in-statement paused-queue check uncorrelated. The correlated anti-join collapsed the planner's row estimate and forced a full backlog scan plus sort per claim; the uncorrelated form restores the early-stopping ordered index scan (claiming 64 of 10k queued records drops from ~25ms to ~10ms, the candidate scan itself from ~18ms to ~1ms).
