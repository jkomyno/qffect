---
'qffect': patch
---

Reject invalid queue snapshot stream intervals with `InvalidInspectionOptionsError` instead of letting malformed `Duration.Input` values defect or spin.
