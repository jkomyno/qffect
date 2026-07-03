---
'qffect': patch
---

Decode PostgreSQL claimed rows after the claim transaction commits and fail corrupted claimed rows terminally so one poison row cannot roll back or livelock an otherwise healthy batch.
