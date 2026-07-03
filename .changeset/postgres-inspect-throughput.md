---
'qffect': minor
---

Add `QffectStoragePostgres.inspectThroughput`, an admin effect that counts jobs which completed and failed within a trailing window. The aggregate uses exact database counts served by the existing partial settle-timestamp indexes, clamps the requested window to 1-86,400 seconds, and returns safe JavaScript integers so dashboards can report jobs-per-second without a table scan.
