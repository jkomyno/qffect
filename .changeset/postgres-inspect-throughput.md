---
'qffect': minor
---

Add `QffectStoragePostgres.inspectThroughput`, an admin effect that counts jobs which completed and failed within a trailing window. The aggregate is exact at any volume and served by the existing partial settle-timestamp indexes, so dashboards can report jobs-per-second without a table scan.
