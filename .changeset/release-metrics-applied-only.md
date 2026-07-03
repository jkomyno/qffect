---
'qffect': patch
---

Decrement the running-jobs gauge exactly once per claimed record: release metrics are now conditional on the release applying, so an interrupted in-flight record is no longer decremented twice by the unit release and the worker teardown sweep.
