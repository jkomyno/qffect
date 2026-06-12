---
'qffect': minor
---

`effect` is now a required peer dependency instead of a regular dependency, so the application owns the single copy of Effect and the package manager reports incompatible versions at install time — previously, installing `effect@latest` (the v3 line) next to qffect silently produced two Effect copies with incompatible `Context` tags and types.

All peer ranges are now version floors rather than exact pins: `effect@^4.0.0-beta.78`, `@effect/sql-pg@^4.0.0-beta.78`, and `drizzle-orm@^1.0.0-rc.4-5d5b77c` accept the version qffect is built against and anything newer within the same major, including the eventual stable releases.

When upgrading, ensure `effect` is listed in your application's dependencies (it no longer arrives transitively through qffect) at `4.0.0-beta.78` or newer. The README install commands now install compatible versions through dist-tags (`effect@beta`, `@effect/sql-pg@beta`, `drizzle-orm@rc4`), since the registry's `latest` dist-tags for all three point at lines qffect does not support.
